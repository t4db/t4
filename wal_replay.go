package t4

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/t4db/t4/internal/checkpoint"
	istore "github.com/t4db/t4/internal/store"
	"github.com/t4db/t4/internal/wal"
	"github.com/t4db/t4/pkg/object"
)

// replayPinned replays the specific WAL segments listed in rp, applying
// entries with Sequence > afterSeq. Used during RestorePoint bootstrap.
// afterSeq is the highest WAL/peer-stream sequence already applied to db
// (typically db.LastSequence()); filtering by Sequence rather than Revision
// is required after the seq/rev split because Compact entries carry the
// same Revision as the preceding data write but a distinct Sequence.
//
// The pinned segments may include a deposed leader's segment that overlaps
// the term that replaced it; they are merged like replayRemote's.
func replayPinned(ctx context.Context, db *istore.Store, rp *RestorePoint, afterSeq int64, log Logger) error {
	keys := make([]string, len(rp.WALSegments))
	for i, seg := range rp.WALSegments {
		keys[i] = seg.Key
	}
	open := func(i int) (io.ReadCloser, error) {
		seg := rp.WALSegments[i]
		return rp.Store.GetVersioned(ctx, seg.Key, seg.VersionID)
	}
	return mergeWALSegments(keys, open, afterSeq, nil, "replayPinned", log, db.Recover)
}

// restoreDBIfBehindCheckpoint checks whether the node's Pebble database is
// behind the latest S3 checkpoint. If so, it performs an in-place restore:
//
//  1. (No lock) Download checkpoint SSTs to a temp directory, retrying if the
//     checkpoint was GC'd between the manifest read and the download.
//  2. (fenceMu.Lock) Close the old Pebble, atomic-rename the temp dir to the
//     canonical db/ path, open the new Pebble. fenceMu blocks all concurrent
//     read/write handlers for the brief swap window.
//
// On success n.db and n.term are updated and the function returns true.
// Returns (false, nil) when no restore was needed (already at or above
// the latest checkpoint WAL sequence).
func (n *Node) restoreDBIfBehindCheckpoint(ctx context.Context) (covered int64, restored bool, err error) {
	return n.restoreDBFromCheckpoint(ctx, 0, false)
}

// errCheckpointTooOld means no checkpoint of the required term exists yet.
var errCheckpointTooOld = errors.New("no checkpoint of the required term yet")

// restoreDBFromCheckpoint is restoreDBIfBehindCheckpoint, or with force a
// restore of the latest checkpoint even if it is behind this node: a node
// whose log diverged (#441) discards it. A forced restore needs a checkpoint
// of term minTerm or later (errCheckpointTooOld otherwise), since an older
// one may hold the very history being discarded, and it does not keep this
// node's leader-known position: that may count the discarded entries, and
// would let this node pass a takeover fence it should not.
//
// covered is the sequence of the checkpoint it read, for replayRemote.
func (n *Node) restoreDBFromCheckpoint(ctx context.Context, minTerm uint64, force bool) (covered int64, restored bool, err error) {
	manifest, err := n.cp.ReadManifest(ctx, n.cfg.ObjectStore)
	if err != nil {
		return 0, false, fmt.Errorf("read manifest: %w", err)
	}
	if manifest != nil {
		covered = manifest.LastSequence
	}
	switch {
	case force && (manifest == nil || manifest.Term < minTerm):
		return covered, false, errCheckpointTooOld
	case !force && (manifest == nil || manifest.LastSequence <= n.db.Load().LastSequence()):
		return covered, false, nil // already at or above checkpoint
	}
	restored, err = n.restoreManifest(ctx, manifest, force)
	return manifest.LastSequence, restored, err
}

// restoreManifest restores the checkpoint manifest names (see
// restoreDBFromCheckpoint).
func (n *Node) restoreManifest(ctx context.Context, manifest *checkpoint.Manifest, force bool) (bool, error) {
	var err error
	// A forced restore discards this node's log (#441), so it may well be
	// ahead of the checkpoint: say which way round it is.
	rel := "is behind"
	if n.db.Load().LastSequence() > manifest.LastSequence {
		rel = "is ahead of"
	}
	n.log.Infof("t4: node at rev=%d seq=%d %s checkpoint rev=%d seq=%d — restoring in place",
		n.db.Load().CurrentRevision(), n.db.Load().LastSequence(), rel, manifest.Revision, manifest.LastSequence)

	pebbleDir := filepath.Join(n.cfg.DataDir, "db")
	tmpDir := pebbleDir + ".resync"

	// ── Phase 1: restore checkpoint SSTs to a temp dir (no lock held) ───────
	var newTerm uint64
	for attempt := 0; ; attempt++ {
		_ = os.RemoveAll(tmpDir)
		t, _, rerr := n.cp.Restore(ctx, n.cfg.ObjectStore, manifest.CheckpointKey, tmpDir)
		if rerr == nil {
			newTerm = t
			break
		}
		if !errors.Is(rerr, object.ErrNotFound) || attempt >= 4 {
			_ = os.RemoveAll(tmpDir)
			return false, fmt.Errorf("restore checkpoint: %w", rerr)
		}
		// Checkpoint was GC'd between manifest read and restore — re-read
		// the manifest so we target whatever the leader most recently wrote.
		n.log.Warnf("t4: checkpoint %q not found during restore, re-reading manifest (attempt %d/5)",
			manifest.CheckpointKey, attempt+1)
		time.Sleep(500 * time.Millisecond)
		manifest, err = n.cp.ReadManifest(ctx, n.cfg.ObjectStore)
		if err != nil {
			_ = os.RemoveAll(tmpDir)
			return false, fmt.Errorf("re-read manifest: %w", err)
		}
		if manifest == nil {
			_ = os.RemoveAll(tmpDir)
			return false, fmt.Errorf("manifest disappeared during restore")
		}
	}

	// ── Phase 2: swap Pebble directories under fenceMu.Lock + readMu.Lock ───
	// fenceMu.Lock drains in-flight writes (which hold fenceMu.RLock).
	//
	// We first signal-close the old store before acquiring readMu.Lock.
	// SignalClose unblocks any goroutine blocked in WaitForRevision
	// (those goroutines hold readMu.RLock while waiting). If we acquired
	// readMu.Lock first, WaitForRevision callers would never release their
	// RLocks → deadlock.
	//
	// After SignalClose, readMu.Lock drains the remaining in-flight reads
	// (Get/List and any WaitForRevision callers that were unblocked by
	// SignalClose). We then close the old store while still holding readMu,
	// so no new read can load the old *Store after Pebble has been closed.
	// We keep readMu until n.db.Store(newDB) so no read can observe the
	// closed store pointer during the on-disk swap.
	//
	// Lock order: fenceMu → readMu (no other code path acquires them in the
	// reverse order, so no deadlock is possible here).
	n.fenceMu.Lock()
	oldDB := n.db.Load()
	// The checkpoint carries the writer's leader-known position, not this
	// node's: keep this node's own across the swap, unless discarding it.
	var known istore.Position
	if !force {
		known = oldDB.LeaderKnownPosition()
	}
	oldDB.SignalClose() // unblocks WaitForRevision waiters before we take readMu.Lock
	n.readMu.Lock()
	if rerr := oldDB.Close(); rerr != nil {
		n.readMu.Unlock()
		n.fenceMu.Unlock()
		_ = os.RemoveAll(tmpDir)
		return false, fmt.Errorf("close old pebble before restore swap: %w", rerr)
	}
	if rerr := os.RemoveAll(pebbleDir); rerr != nil {
		n.readMu.Unlock()
		n.fenceMu.Unlock()
		_ = os.RemoveAll(tmpDir)
		return false, fmt.Errorf("remove old pebble dir: %w", rerr)
	}
	if rerr := os.Rename(tmpDir, pebbleDir); rerr != nil {
		n.readMu.Unlock()
		n.fenceMu.Unlock()
		_ = os.RemoveAll(tmpDir)
		return false, fmt.Errorf("rename resync dir: %w", rerr)
	}
	if n.sstUploader != nil {
		n.sstUploader.Reset()
	}
	newDB, rerr := istore.Open(pebbleDir, n.log, n.pebbleOpts...)
	if rerr != nil {
		n.readMu.Unlock()
		n.fenceMu.Unlock()
		return false, fmt.Errorf("open new pebble after restore: %w", rerr)
	}
	newDB.SetHistoryRingSize(n.cfg.HistoryRingSize)
	newDB.SetInlineValueMax(n.cfg.InlineValueMax)
	if n.cfg.NodeID != "" {
		rerr = newDB.SetNodeID(n.cfg.NodeID)
		if rerr == nil {
			rerr = newDB.SetLeaderKnownPosition(known)
		}
		if rerr != nil {
			_ = newDB.Close()
			n.readMu.Unlock()
			n.fenceMu.Unlock()
			return false, fmt.Errorf("keep leader-known position across restore: %w", rerr)
		}
	}
	n.db.Store(newDB)
	n.readMu.Unlock()
	// n.mu guards the term (observeTerm, currentTerm); fenceMu is taken
	// before it, as in the write path.
	n.mu.Lock()
	n.term = newTerm
	n.mu.Unlock()
	n.fenceMu.Unlock()
	if n.sstUploader != nil {
		// Checkpoints upload what this misses themselves.
		if rerr := reconcileSSTs(ctx, n.sstUploader, newDB); rerr != nil {
			n.log.Warnf("t4: SST reconcile after restore: %v", rerr)
		}
	}
	return true, nil
}

// reconcileSSTs uploads the tables of db that up has not uploaded yet.
func reconcileSSTs(ctx context.Context, up *istore.SSTUploader, db *istore.Store) error {
	tables, err := istore.LiveTables(db.Pebble())
	if err != nil {
		return err
	}
	return up.Reconcile(ctx, tables)
}

// replayRemote replays WAL segments stored in the object store. afterSeq is
// the highest WAL/peer-stream sequence already applied to db (typically
// db.LastSequence()); entries with Sequence <= afterSeq are skipped. After
// merge, the stream is required to be sequence-contiguous starting from
// afterSeq+1, and to continue db's log: the entry at afterSeq must have the
// term db's last entry has (*divergedError otherwise, #441).
//
// coveredThrough is the latest checkpoint's sequence, which callers have
// just read: segments it covers may be garbage-collected, so a missing
// boundary entry at or below it is not evidence of anything.
func replayRemote(ctx context.Context, db *istore.Store, obj object.Store, afterSeq, coveredThrough int64, log Logger) error {
	keys, err := obj.List(ctx, "wal/")
	if err != nil {
		return err
	}
	// A store too old to record its last term (zero) cannot be checked.
	var b *replayBoundary
	if t := db.LastPosition().Term; t > 0 {
		b = &replayBoundary{term: t, coveredThrough: coveredThrough}
	}
	open := func(i int) (io.ReadCloser, error) { return obj.Get(ctx, keys[i]) }
	return mergeWALSegments(keys, open, afterSeq, b, "replayRemote", log, db.Recover)
}

// replayBoundary is what object storage's log must continue: the term of the
// replaying node's entry at afterSeq. coveredThrough is the latest
// checkpoint's sequence; at or below it the entry may be gone.
type replayBoundary struct {
	term           uint64
	coveredThrough int64
}

// divergedError reports that object storage's log does not continue the
// node's: the entry at seq has term remote there, local here. newest is the
// highest term in object storage, the earliest a checkpoint that repairs the
// node may be from.
type divergedError struct {
	seq           int64
	local, remote uint64
	newest        uint64
}

func (e *divergedError) Error() string {
	return fmt.Sprintf("local log diverged from object storage at seq %d (local term %d, object storage term %d)", e.seq, e.local, e.remote)
}

// errBoundaryUnverified means object storage lacks the entry at the replay
// boundary although nothing has covered it, so whether its log continues the
// node's cannot be checked.
var errBoundaryUnverified = errors.New("object storage lacks the entry at the replay boundary")

// mergeWALSegments reads the WAL segments at object keys, opened through
// open, and hands apply their entries with Sequence > afterSeq as one
// history in sequence order, in chunks of about replayChunkBytes: a backlog
// is streamed, one segment in memory at a time, not merged whole (#474).
// With a boundary it first checks that the history continues the caller's
// log at afterSeq. what names the caller in errors and logs.
//
// A hole fails it once reached, after the chunks before it were applied:
// those continue the caller's log, and the caller repairs the rest (a
// fresher checkpoint) or stops.
func mergeWALSegments(keys []string, open func(i int) (io.ReadCloser, error), afterSeq int64, boundary *replayBoundary, what string, log Logger, apply func([]wal.Entry) error) error {
	// Build per-term cutoffs to handle leader-change conflicts.
	//
	// When a new leader takes over at sequence X, it starts writing a new term
	// from sequence X+1. The old leader may have written S3 segments that cover
	// some of those same sequences (X+1, X+2, ...). Applying both the old-term
	// and new-term entries at the same sequence would corrupt the index.
	//
	// cutoff[term] is the minimum first sequence among all segments with term > term.
	// Old-term entries at sequence >= cutoff are superseded by the new term and
	// must be skipped. For the highest term present, cutoff = math.MaxInt64 (no
	// upper bound — apply all entries).
	cutoff := walTermCutoffs(keys)

	// A segment's entries that survive the cutoff all precede the next
	// segment of its term and its term's cutoff, as GCSegments relies on.
	// Skip fetching segments that end at or before afterSeq: with sync
	// upload there is one per write, and a restart would otherwise download
	// every segment since the last GC.
	firsts := map[uint64][]int64{}
	var newest uint64
	for _, key := range keys {
		term, first := parseWALKey(key)
		firsts[term] = append(firsts[term], first)
		newest = max(newest, term)
	}
	for _, fs := range firsts {
		slices.Sort(fs)
	}
	type segment struct {
		i     int
		term  uint64
		first int64
	}
	var segs []segment
	for i, key := range keys {
		term, first := parseWALKey(key)
		end := cutoff[term]
		fs := firsts[term]
		if j, _ := slices.BinarySearch(fs, first+1); j < len(fs) {
			end = min(end, fs[j])
		}
		if end-1 < afterSeq || (end-1 == afterSeq && boundary == nil) {
			continue
		}
		segs = append(segs, segment{i, term, first})
	}
	// In sequence order. After the cutoffs no sequence survives in two
	// terms, and segments of one term hold the same entries where they
	// overlap, so the first copy of each sequence is the one.
	slices.SortFunc(segs, func(a, b segment) int {
		return cmp.Or(cmp.Compare(a.first, b.first), cmp.Compare(a.term, b.term))
	})

	checkBoundary := boundary != nil && afterSeq > 0
	expected := afterSeq + 1
	var (
		chunk     []wal.Entry
		chunkSize int
	)
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		err := apply(chunk)
		chunk, chunkSize = nil, 0
		return err
	}
	for _, sg := range segs {
		key := keys[sg.i]
		rc, err := open(sg.i)
		if err != nil {
			return fmt.Errorf("%s get %q: %w", what, key, err)
		}
		sr, err := wal.NewSegmentReader(rc)
		if err != nil {
			_ = rc.Close()
			return fmt.Errorf("%s segment %q: %w", what, key, err)
		}
		entries, readErr := sr.ReadAll()
		_ = rc.Close()
		if errors.Is(readErr, wal.ErrUnknownOp) {
			return fmt.Errorf("%s segment %q: %w", what, key, readErr)
		}
		if readErr != nil {
			log.Warnf("t4: %s: partial segment %q: %v", what, key, readErr)
		}
		for _, e := range entries {
			seq := e.Sequence()
			if seq >= cutoff[sg.term] {
				continue // superseded by a higher-term entry at this sequence
			}
			if checkBoundary {
				if seq < afterSeq {
					continue
				}
				checkBoundary = false
				if seq == afterSeq {
					if e.Term != boundary.term {
						return &divergedError{seq: afterSeq, local: boundary.term, remote: e.Term, newest: newest}
					}
					continue
				}
				if afterSeq > boundary.coveredThrough {
					return errBoundaryUnverified
				}
			}
			if seq < expected {
				continue // already applied, or a copy of an entry passed on
			}
			if seq > expected {
				// Fail closed on holes: a missing sequence means we likely
				// raced WAL GC and must restore from a fresher checkpoint.
				if err := flush(); err != nil {
					return err
				}
				return fmt.Errorf("%s: missing sequence(s): expected %d got %d", what, expected, seq)
			}
			chunk = append(chunk, *e)
			chunkSize += e.MemSize()
			expected++
			if chunkSize >= replayChunkBytes {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}

// replayChunkBytes is roughly how much of the entries' keys and values
// mergeWALSegments hands apply at once. A variable for tests.
var replayChunkBytes = 64 << 20

// walTermCutoffs returns a map from term to the minimum first sequence of any
// segment whose term is strictly greater. Entries from a given term at
// sequences >= cutoff are superseded by the newer term and should be skipped.
// The highest term maps to math.MaxInt64 (no cutoff).
func walTermCutoffs(keys []string) map[uint64]int64 {
	// Collect the minimum first sequence for each term. The object-key field is
	// still named firstRev for v1 WAL compatibility.
	minFirstRev := map[uint64]int64{}
	for _, key := range keys {
		term, firstRev := parseWALKey(key)
		if existing, ok := minFirstRev[term]; !ok || firstRev < existing {
			minFirstRev[term] = firstRev
		}
	}
	cutoff := make(map[uint64]int64, len(minFirstRev))
	for term := range minFirstRev {
		c := int64(math.MaxInt64)
		for t, fr := range minFirstRev {
			if t > term && fr < c {
				c = fr
			}
		}
		cutoff[term] = c
	}
	return cutoff
}

// parseWALKey extracts term and first sequence from a WAL object key of the form
// "wal/{term:010d}/{firstRev:020d}".
func parseWALKey(key string) (term uint64, firstRev int64) {
	parts := strings.SplitN(key, "/", 3)
	if len(parts) != 3 {
		return 0, 0
	}
	term64, _ := strconv.ParseUint(strings.TrimLeft(parts[1], "0"), 10, 64)
	rev, _ := strconv.ParseInt(strings.TrimLeft(parts[2], "0"), 10, 64)
	return term64, rev
}
