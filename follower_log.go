package t4

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/t4db/t4/internal/peer"
	istore "github.com/t4db/t4/internal/store"
	"github.com/t4db/t4/internal/testhook"
	"github.com/t4db/t4/internal/wal"
)

// followerLog is a follower's view of its log beyond what it applied (#442):
// entries written to its WAL and acknowledged, but not yet declared
// committed by the leader, which a follower must not expose to readers.
// Only followLoop's goroutine uses it (and Open, before followLoop starts).
type followerLog struct {
	pending []wal.Entry     // in the WAL, not applied, in sequence order
	tail    istore.Position // the last entry in the WAL, or applied if later
	walLast istore.Position // the last entry in the local WAL at Open
	visible int64           // the highest sequence declared committed
	markAt  time.Time       // when the visible mark was last written
	trimAt  time.Time       // when local WAL segments were last trimmed
}

// visibleMarkFile holds the highest sequence a follower applied, which it
// may apply again from its WAL on restart. Written lazily: lagging is safe,
// it only leaves more of the WAL tail to wait for the leader's declaration.
const visibleMarkFile = "visible"

// visibleMarkInterval bounds how often the visible mark is written.
const visibleMarkInterval = 100 * time.Millisecond

func readVisibleMark(dataDir string) int64 {
	b, err := os.ReadFile(filepath.Join(dataDir, visibleMarkFile))
	if err != nil {
		return 0
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// writeVisibleMark replaces the mark atomically: a torn file reads as zero,
// which is safe but replays nothing.
func writeVisibleMark(dataDir string, seq int64) error {
	path := filepath.Join(dataDir, visibleMarkFile)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatInt(seq, 10)), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// startFollowerLog sets the follower's tail from what Open left pending, and
// raises its leader-known position to the last entry of its local WAL:
// those came from a leader's stream (or were written by this node as
// leader), and the takeover fence must judge the node on them, though the
// position's last write may have been lost in a crash. Entries replayed
// from object storage or a checkpoint do not count: a node behind the fence
// may not use them to pass it.
func (n *Node) startFollowerLog(bgCtx context.Context) error {
	if walLast := n.flog.walLast; walLast.Seq > 0 {
		if err := n.db.Load().AdvanceLeaderKnownPosition(walLast); err != nil {
			n.log.Warnf("t4: raise leader-known position to the WAL tail: %v", err)
		}
	}
	n.flog.tail, n.flog.walLast = n.flog.walLast, istore.Position{}
	if err := n.settlePending(bgCtx); err != nil {
		return err
	}
	if last := n.db.Load().LastPosition(); n.flog.tail.Less(last) {
		n.flog.tail = last
	}
	return nil
}

// settlePending drops the pending entries an object-storage replay applied
// meanwhile. Their WAL copies must be what was applied: if the pending entry
// at the store's last sequence has the store's term there, the two logs
// match up to it. Otherwise the WAL may hold entries of a deposed leader that
// the winner never had, which a later replay up to the visible mark would
// apply, so it is replaced; object storage holds everything up to what the
// replay applied.
func (n *Node) settlePending(bgCtx context.Context) error {
	last := n.db.Load().LastPosition()
	if len(n.flog.pending) == 0 || n.flog.pending[0].Sequence() > last.Seq {
		return nil
	}
	for _, e := range n.flog.pending {
		if e.Sequence() == last.Seq && e.Term == last.Term {
			n.flog.pending = dropApplied(n.flog.pending, last.Seq)
			return nil
		}
	}
	n.log.Warnf("t4: object storage replay passed this node's unapplied WAL tail (from seq %d) and cannot vouch for it — replacing the local WAL", n.flog.pending[0].Sequence())
	return n.replaceFollowerWAL(bgCtx)
}

// resetFollowerLog forgets a pending tail its WAL no longer holds, after the
// WAL was replaced with an empty one.
func (n *Node) resetFollowerLog() {
	n.flog.pending = nil
	n.flog.tail = n.db.Load().LastPosition()
	if err := writeVisibleMark(n.cfg.DataDir, n.flog.tail.Seq); err != nil {
		n.log.Warnf("t4: write visible mark: %v", err)
	}
}

// followFrom returns the sequence the follower asks the leader for next:
// after its WAL tail, so nothing is written twice.
func (n *Node) followFrom() int64 {
	if last := n.db.Load().LastPosition(); n.flog.tail.Less(last) {
		n.flog.tail = last
	}
	return n.flog.tail.Seq + 1
}

func dropApplied(pending []wal.Entry, applied int64) []wal.Entry {
	i := 0
	for i < len(pending) && pending[i].Sequence() <= applied {
		i++
	}
	return pending[i:]
}

// writeFollowerBatch is the follower's walFn: it writes a batch from the
// leader's stream to the WAL, which the follower then acknowledges, and
// queues it to be applied once declared committed.
func (n *Node) writeFollowerBatch(entries []wal.Entry) error {
	// The stream must continue the WAL: a skip (or rewind) forces a resync
	// rather than a hole.
	for i, e := range entries {
		if e.Sequence() != n.flog.tail.Seq+1+int64(i) {
			return peer.ErrResyncRequired
		}
	}
	ptrs := make([]*wal.Entry, len(entries))
	for i := range entries {
		ptrs[i] = &entries[i]
	}
	if err := n.wal.AppendBatch(n.bgCtx, ptrs); err != nil {
		return err
	}
	last := entries[len(entries)-1]
	n.flog.tail = istore.Position{Term: last.Term, Seq: last.Sequence()}
	if err := n.db.Load().AdvanceLeaderKnownPosition(n.flog.tail); err != nil {
		return err
	}
	// Track the leader's term so attemptPromotion uses the correct floorTerm
	// when calling TakeOver. Without this, n.term stays at its Open() value
	// and TakeOver backs off because it sees the current lock term as
	// "already taken over at a higher term".
	n.observeTerm(last.Term)
	n.flog.pending = append(n.flog.pending, entries...)
	// A declaration can arrive before the entries it covers, from a
	// follower that lags the others.
	return n.applyFollowerThrough(n.flog.visible)
}

// onVisible records the leader's declaration that entries up to seq are
// committed, and applies them.
func (n *Node) onVisible(seq int64) error {
	n.flog.visible = max(n.flog.visible, seq)
	return n.applyFollowerThrough(n.flog.visible)
}

// applyFollowerThrough applies the pending entries up to seq.
func (n *Node) applyFollowerThrough(seq int64) error {
	k := 0
	for k < len(n.flog.pending) && n.flog.pending[k].Sequence() <= seq {
		k++
	}
	if k == 0 {
		return nil
	}
	batch := n.flog.pending[:k]
	if hook := testhook.BeforeFollowerApply.Load(); hook != nil {
		(*hook)(batch)
	}
	if err := n.db.Load().Apply(batch); err != nil {
		return err
	}
	n.maybeRecordRevisionSample(batch)
	applied := batch[k-1].Sequence()
	n.flog.pending = n.flog.pending[k:]
	if time.Since(n.flog.markAt) >= visibleMarkInterval {
		n.flog.markAt = time.Now()
		if err := writeVisibleMark(n.cfg.DataDir, applied); err != nil {
			n.log.Warnf("t4: write visible mark: %v", err)
		}
	}
	if time.Since(n.flog.trimAt) >= followerWALTrimInterval {
		n.flog.trimAt = time.Now()
		if cli := n.leaderCli.Load(); cli != nil {
			n.trimLocalWAL(min(cli.UploadedSeq(), applied))
		}
	}
	return nil
}
