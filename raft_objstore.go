package t4

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/t4db/t4/internal/checkpoint"
	"github.com/t4db/t4/internal/metrics"
	"github.com/t4db/t4/internal/raftnode"
	"github.com/t4db/t4/internal/wal"
	"github.com/t4db/t4/pkg/object"
)

// Object storage in Raft mode (docs/design/raft-mode.md, specs/tla/raftobject).
// Commits never wait for it. The leader:
//
//   - uploads the WAL from the Raft log as segments named by sequence range,
//     rwal/<first>-<last>, starting where object storage ends when it is
//     elected. Overlapping segments from overlapping leaders hold the same
//     entries, so replay takes their union;
//   - writes checkpoints, with manifest/latest ordered by sequence alone
//     (checkpoint.SetSequenceOrder) and the Raft index they cover;
//   - after a manifest write, deletes segments ending at or below it.
//
// Every node compacts its Raft log up to the manifest's Raft index. A node
// the leader cannot catch up from its log gets a snapshot of what the
// leader applied, naming only its sequence: the node restores
// manifest/latest if behind it, then replays the WAL segments up to that
// sequence (raftRestore). Nothing here relies on a deposed leader
// stopping: the model lets one run these jobs forever.

const raftWALPrefix = "rwal/"

func raftWALKey(first, last int64) string {
	return fmt.Sprintf("%s%020d-%020d", raftWALPrefix, first, last)
}

func parseRaftWALKey(key string) (first, last int64, ok bool) {
	name, found := strings.CutPrefix(key, raftWALPrefix)
	if !found {
		return 0, 0, false
	}
	if _, err := fmt.Sscanf(name, "%020d-%020d", &first, &last); err != nil || first > last {
		return 0, 0, false
	}
	return first, last, true
}

// raftSnapshotData is what a Raft snapshot carries for T4: the sequence of
// the last entry applied at its index. Object storage holds the state at
// it, now or once the leader uploads that far.
type raftSnapshotData struct {
	Sequence int64 `json:"sequence"`
}

// raftSnapshotData is raftnode's SnapshotData.
func (n *Node) raftSnapshotData() []byte {
	b, _ := json.Marshal(raftSnapshotData{Sequence: n.db.Load().LastSequence()})
	return b
}

func decodeRaftSnapshot(b []byte) (raftSnapshotData, error) {
	var d raftSnapshotData
	if len(b) == 0 {
		return d, nil
	}
	return d, json.Unmarshal(b, &d)
}

// raftWALSegments lists the WAL segments in store by first sequence.
func raftWALSegments(ctx context.Context, store object.Store) ([][2]int64, map[[2]int64]string, error) {
	keys, err := store.List(ctx, raftWALPrefix)
	if err != nil {
		return nil, nil, err
	}
	var segs [][2]int64
	byRange := map[[2]int64]string{}
	for _, k := range keys {
		if f, l, ok := parseRaftWALKey(k); ok {
			segs = append(segs, [2]int64{f, l})
			byRange[[2]int64{f, l}] = k
		}
	}
	slices.SortFunc(segs, func(a, b [2]int64) int { return cmp.Compare(a[0], b[0]) })
	return segs, byRange, nil
}

// raftCovered returns the sequence object storage holds every entry
// through: the manifest's, extended by the segments that continue it.
func (n *Node) raftCovered(ctx context.Context) (int64, error) {
	m, err := n.cp.ReadManifest(ctx, n.cfg.ObjectStore)
	if err != nil {
		return 0, err
	}
	var covered int64
	if m != nil {
		covered = m.LastSequence
	}
	segs, _, err := raftWALSegments(ctx, n.cfg.ObjectStore)
	if err != nil {
		return 0, err
	}
	for _, s := range segs {
		if s[0] > covered+1 {
			break
		}
		covered = max(covered, s[1])
	}
	return covered, nil
}

// raftUploader is the leader's WAL upload state.
type raftUploader struct {
	next    uint64 // next Raft index to read
	seq     int64  // sequence of the last entry before next
	covered int64  // object storage holds every entry through this
	buf     []wal.Entry
	bytes   int
	since   time.Time // when buf got its first entry
}

// raftUploadLoop runs on every node and uploads the WAL while it leads.
func (n *Node) raftUploadLoop(ctx context.Context) {
	tick := min(time.Second, n.cfg.SegmentMaxAge)
	t := time.NewTicker(tick)
	defer t.Stop()
	var u *raftUploader
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n.loadRole() != roleLeader {
			u = nil
			continue
		}
		if u == nil {
			covered, err := n.raftCovered(ctx)
			if err != nil {
				n.log.Warnf("t4: raft WAL upload: find what object storage holds: %v", err)
				continue
			}
			u = &raftUploader{covered: covered}
		}
		if err := n.raftUploadStep(ctx, u); err != nil && ctx.Err() == nil {
			n.log.Warnf("t4: raft WAL upload: %v", err)
		}
	}
}

// raftUploadStep reads the applied part of the Raft log not read yet into
// u's segment, and uploads it once it is big or old enough.
// Sequences come from the same rule raftApply uses: an entry follows the
// last one applied only if its base is that sequence.
func (n *Node) raftUploadStep(ctx context.Context, u *raftUploader) error {
	rn := n.raft.node
	snapIdx, snapData, err := rn.Snapshot()
	if err != nil {
		return err
	}
	if u.next <= snapIdx {
		// The log was compacted past where this leader would read: the
		// checkpoint behind the snapshot holds those entries.
		sd, err := decodeRaftSnapshot(snapData)
		if err != nil {
			return err
		}
		u.next, u.seq = snapIdx+1, sd.Sequence
		u.covered = max(u.covered, sd.Sequence)
		u.buf, u.bytes = slices.DeleteFunc(u.buf, func(e wal.Entry) bool { return e.ID <= sd.Sequence }), 0
		for i := range u.buf {
			u.bytes += u.buf[i].MemSize()
		}
	}
	if applied := rn.Applied(); u.next <= applied {
		ents, err := rn.Entries(u.next, applied+1)
		if err != nil {
			return err
		}
		for _, re := range ents {
			if re.GetType() != pb.EntryType_EntryNormal || len(re.GetData()) == 0 {
				continue
			}
			_, _, base, entries, err := decodeRaftBatch(re.GetData())
			if err != nil {
				return fmt.Errorf("raft entry %d: %w", re.GetIndex(), err)
			}
			if base != u.seq {
				continue // skipped at apply
			}
			for i := range entries {
				entries[i].ID = base + int64(i) + 1
				entries[i].Term = re.GetTerm()
				if entries[i].ID <= u.covered {
					continue
				}
				if len(u.buf) == 0 {
					u.since = time.Now()
				}
				u.buf = append(u.buf, entries[i])
				u.bytes += entries[i].MemSize()
			}
			u.seq = base + int64(len(entries))
		}
		u.next = applied + 1
	}
	if len(u.buf) == 0 || (int64(u.bytes) < n.cfg.SegmentMaxSize && time.Since(u.since) < n.cfg.SegmentMaxAge) {
		return nil
	}
	var b bytes.Buffer
	for i := range u.buf {
		if err := wal.AppendEntry(&b, &u.buf[i]); err != nil {
			return err
		}
	}
	first, last := u.buf[0].ID, u.buf[len(u.buf)-1].ID
	if err := n.cfg.ObjectStore.Put(ctx, raftWALKey(first, last), &b); err != nil {
		return fmt.Errorf("upload %s: %w", raftWALKey(first, last), err)
	}
	u.covered, u.buf, u.bytes = last, nil, 0
	return nil
}

// raftCheckpointLoop runs on every node: while it leads, it checkpoints
// and collects garbage in object storage; every node compacts its Raft log
// to the latest checkpoint.
func (n *Node) raftCheckpointLoop(ctx context.Context) {
	t := time.NewTicker(n.cfg.CheckpointInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n.loadRole() == roleLeader {
			n.raftCheckpoint(ctx)
		}
		n.raftCompact(ctx)
	}
}

// raftCheckpoint writes a checkpoint of what this node applied, then
// deletes what it makes unneeded.
func (n *Node) raftCheckpoint(ctx context.Context) {
	r := n.raft
	tmpDir, err := os.MkdirTemp("", "t4-checkpoint-*")
	if err != nil {
		n.log.Errorf("t4: checkpoint mktemp: %v", err)
		return
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	cpDir := filepath.Join(tmpDir, "cp")

	// Most of the memtable is flushed before apply is held, so commits wait
	// only for what arrives meanwhile. readMu keeps a restore from closing
	// the store under the flush.
	n.readMu.RLock()
	if db := n.db.Load(); db.LastSequence() != r.checkpointed {
		_ = db.Flush() // the flush below reports errors
	}
	n.readMu.RUnlock()
	// Apply waits while the copy is pinned, so the revision, sequence and
	// Raft index describe it exactly.
	r.applyMu.Lock()
	db := n.db.Load()
	rev, seq := db.CurrentRevision(), db.LastSequence()
	index, err := db.RaftApplied()
	if err == nil && (rev == 0 || seq == r.checkpointed) {
		r.applyMu.Unlock()
		return
	}
	if err == nil {
		err = db.Flush()
	}
	if err == nil {
		err = db.Pebble().Checkpoint(cpDir)
	}
	r.applyMu.Unlock()
	if err != nil {
		n.log.Errorf("t4: checkpoint copy: %v", err)
		return
	}
	format, err := n.checkpointFormat()
	if err != nil {
		n.log.Errorf("t4: checkpoint format: %v", err)
		return
	}
	term := r.node.Status().GetTerm()
	err = n.cp.WriteDirAtRaftIndex(ctx, cpDir, n.cfg.ObjectStore, term, rev, seq, index, n.cfg.AncestorStore, format)
	if errors.Is(err, checkpoint.ErrStaleManifest) {
		// A checkpoint further along is already there.
		r.checkpointed = seq
		return
	}
	if err != nil {
		n.log.Errorf("t4: write checkpoint rev=%d: %v", rev, err)
		return
	}
	r.checkpointed = seq
	metrics.CheckpointsTotal.Inc()
	n.log.Infof("t4: checkpoint written (rev=%d seq=%d raft index=%d)", rev, seq, index)

	// Deleting is safe for a deposed leader too (specs/tla/raftobject);
	// checking it still leads only saves the requests.
	if err := n.raftConfirm(ctx); err != nil {
		return
	}
	n.raftGC(ctx, seq)
}

// raftGC deletes the WAL segments a checkpoint at seq, now in the
// manifest, covers, and the checkpoints and SSTs no longer needed.
func (n *Node) raftGC(ctx context.Context, seq int64) {
	segs, byRange, err := raftWALSegments(ctx, n.cfg.ObjectStore)
	if err != nil {
		n.log.Warnf("t4: raft WAL gc: %v", err)
		return
	}
	var dead []string
	for _, s := range segs {
		if s[1] <= seq {
			dead = append(dead, byRange[s])
		}
	}
	if len(dead) > 0 {
		if err := n.cfg.ObjectStore.DeleteMany(ctx, dead); err != nil {
			n.log.Warnf("t4: raft WAL gc: %v", err)
		} else {
			metrics.WALGCTotal.Add(float64(len(dead)))
		}
	}
	cpDeleted, orphans, err := n.cp.GCCheckpoints(ctx, n.cfg.ObjectStore, 2)
	if err != nil {
		n.log.Warnf("t4: checkpoint gc: %v", err)
		return
	}
	if cpDeleted > 0 && len(orphans) > 0 {
		if _, err := n.cp.GCOrphanSSTs(ctx, n.cfg.ObjectStore, orphans); err != nil {
			n.log.Warnf("t4: sst gc: %v", err)
		}
	}
}

// raftCompact compacts this node's Raft log up to the latest checkpoint's
// Raft index.
func (n *Node) raftCompact(ctx context.Context) {
	m, err := n.cp.ReadManifest(ctx, n.cfg.ObjectStore)
	if err != nil || m == nil || m.RaftIndex == 0 {
		return
	}
	data, err := json.Marshal(raftSnapshotData{Sequence: m.LastSequence})
	if err != nil {
		return
	}
	if ok, err := n.raft.node.Compact(m.RaftIndex, data); err != nil {
		n.log.Warnf("t4: compact raft log to %d: %v", m.RaftIndex, err)
	} else if ok {
		n.log.Infof("t4: raft log compacted to %d (checkpoint seq=%d)", m.RaftIndex, m.LastSequence)
	}
}

// raftStartFromCheckpoint gives a node with a fresh Raft log the state of
// manifest/latest, or none. Whatever its data directory held, the log
// will not continue it: lock mode data may end in a tail its cluster never
// committed, and a Raft mode node that lost its log is a new member.
func (n *Node) raftStartFromCheckpoint() error {
	ctx, cancel := context.WithTimeout(n.bgCtx, 10*time.Minute)
	defer cancel()
	m, err := n.cp.ReadManifest(ctx, n.cfg.ObjectStore)
	if err != nil {
		return err
	}
	db := n.db.Load()
	if m == nil {
		if db.LastSequence() > 0 {
			return fmt.Errorf("t4: %s holds data and no Raft log, and object storage no checkpoint to replace it; remove the directory", n.cfg.DataDir)
		}
		return nil
	}
	n.log.Infof("t4: new Raft member: starting from checkpoint %s (seq=%d raft index=%d)", m.CheckpointKey, m.LastSequence, m.RaftIndex)
	_, err = n.restoreManifest(ctx, m, true)
	return err
}

// raftCompactBase compacts the Raft log at its first entry, the founding
// membership change, when the log starts on a state with entries in it
// (seq): a lock mode cluster converted to Raft mode (t4 convert-to-raft).
// The WAL uploader and a lagging node's restore read the sequence a log
// starts from in its snapshot; without one it would be 0.
func (n *Node) raftCompactBase(rn *raftnode.Node, seq int64) error {
	data, err := json.Marshal(raftSnapshotData{Sequence: seq})
	if err != nil {
		return err
	}
	for rn.Applied() < 1 {
		select {
		case <-rn.Done():
			return rn.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	_, err = rn.Compact(1, data)
	return err
}

// raftRestore is raftnode's Restore: it brings this node to raft index
// index, at sequence data names. A checkpoint ahead of this node is
// restored first; it may even be past index, and raftApply then skips the
// entries it covers.
func (n *Node) raftRestore(data []byte, index uint64) error {
	sd, err := decodeRaftSnapshot(data)
	if err != nil {
		return err
	}
	// A checkpoint flushing and copying the database (raftCheckpoint) must
	// not meet it closed and replaced.
	n.raft.applyMu.Lock()
	defer n.raft.applyMu.Unlock()
	applied, err := n.db.Load().RaftApplied()
	if err != nil || applied >= index {
		return err
	}
	ctx, cancel := context.WithTimeout(n.bgCtx, 10*time.Minute)
	defer cancel()
	m, err := n.cp.ReadManifest(ctx, n.cfg.ObjectStore)
	if err != nil {
		return err
	}
	if m != nil && m.LastSequence > n.db.Load().LastSequence() {
		n.log.Infof("t4: behind the Raft log; restoring checkpoint %s (seq=%d raft index=%d)", m.CheckpointKey, m.LastSequence, m.RaftIndex)
		if _, err := n.restoreManifest(ctx, m, false); err != nil {
			return err
		}
	}
	db := n.db.Load()
	if seq := db.LastSequence(); seq < sd.Sequence {
		got, err := replayRaftWAL(ctx, n.cfg.ObjectStore, db, seq, sd.Sequence)
		if err != nil {
			return err
		}
		if got < sd.Sequence {
			return fmt.Errorf("t4: object storage holds the WAL through seq %d, the snapshot at raft index %d needs %d", got, index, sd.Sequence)
		}
	}
	if applied, err = db.RaftApplied(); err != nil {
		return err
	}
	if applied < index {
		if err := db.SetRaftApplied(index); err != nil {
			return err
		}
		applied = index
	}
	n.raft.applied = applied
	return nil
}

// replayRaftWAL replays onto db, which holds every entry through sequence
// from (a checkpoint's), the WAL segments that continue it, through to or
// the last entry they hold contiguously, and returns the sequence it
// reached. With a checkpoint, it rebuilds a Raft mode cluster's state from
// object storage alone.
func replayRaftWAL(ctx context.Context, store object.Store, db wal.RecoveryStore, from, to int64) (int64, error) {
	segs, byRange, err := raftWALSegments(ctx, store)
	if err != nil {
		return from, err
	}
	seq := from
	for _, s := range segs {
		if seq >= to || s[0] > seq+1 {
			break
		}
		if s[1] <= seq {
			continue
		}
		rc, err := store.Get(ctx, byRange[s])
		if err != nil {
			return seq, err
		}
		var batch []wal.Entry
		for {
			e, err := wal.ReadEntry(rc)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = rc.Close()
				return seq, err
			}
			if e.ID > seq && e.ID <= to {
				batch = append(batch, *e)
			}
		}
		_ = rc.Close()
		last := min(s[1], to)
		if len(batch) == 0 || batch[0].ID != seq+1 || batch[len(batch)-1].ID != last {
			return seq, fmt.Errorf("t4: segment %s holds %d entries not continuing %d", byRange[s], len(batch), seq)
		}
		if err := db.Recover(batch); err != nil {
			return seq, err
		}
		seq = last
	}
	return seq, nil
}
