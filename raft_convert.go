package t4

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/t4db/t4/internal/checkpoint"
	"github.com/t4db/t4/internal/election"
	istore "github.com/t4db/t4/internal/store"
	"github.com/t4db/t4/pkg/object"
)

// ConvertToRaft converts the lock mode cluster in store to Raft mode
// (docs/operations.md): it writes, as a Raft mode checkpoint, the latest
// checkpoint with the WAL after it replayed, then deletes the lock mode
// WAL and the leader lock. Raft mode nodes then start from that checkpoint,
// and lock mode nodes refuse the store.
//
// Every node of the cluster must be stopped first, the last leader
// cleanly: then it has uploaded its whole WAL and released the lock, which
// records how far it committed. ConvertToRaft refuses a lock still held and
// a WAL that falls short of the lock's record. tmpDir holds the database
// while it is rebuilt, the system temporary directory if empty; it returns
// the revision and sequence converted.
//
// Run again after a failure, it finishes what the last run left.
func ConvertToRaft(ctx context.Context, store object.Store, tmpDir string, log Logger) (rev, seq int64, err error) {
	if log == nil {
		log = NoopLogger
	}
	if rec, err := readRaftCluster(ctx, store); err != nil || rec != nil {
		if err == nil {
			err = errors.New("t4: the object store already holds a Raft mode cluster")
		}
		return 0, 0, err
	}
	lock, err := election.NewLock(store, "", "").Read(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("t4: read the leader lock: %w", err)
	}
	if lock != nil && (lock.ValidUntilNano != 0 || lock.LastSeenNano != 0) {
		return 0, 0, fmt.Errorf("t4: %s holds the leader lock (term %d); stop every node, the leader cleanly, before converting", lock.NodeID, lock.Term)
	}
	cp := checkpoint.New(log)
	cp.SetSequenceOrder()
	m, err := cp.ReadManifest(ctx, store)
	if err != nil {
		return 0, 0, fmt.Errorf("t4: read manifest: %w", err)
	}
	if m != nil && m.Consensus == string(ConsensusRaft) {
		// Converted by a run that stopped before cleaning up.
		rev, seq = m.Revision, m.LastSequence
	} else if rev, seq, err = convertToRaftCheckpoint(ctx, store, cp, m, lock, tmpDir, log); err != nil {
		return 0, 0, err
	}

	keys, err := store.List(ctx, "wal/")
	if err != nil {
		return rev, seq, err
	}
	if len(keys) > 0 {
		if err := store.DeleteMany(ctx, keys); err != nil {
			return rev, seq, fmt.Errorf("t4: delete the lock mode WAL: %w", err)
		}
	}
	if err := store.Delete(ctx, election.LockKey); err != nil {
		return rev, seq, fmt.Errorf("t4: delete the leader lock: %w", err)
	}
	return rev, seq, nil
}

// convertToRaftCheckpoint rebuilds the lock mode cluster's state from m's
// checkpoint and the WAL after it, and writes it as a Raft mode checkpoint
// at Raft index 0: before any Raft entry.
func convertToRaftCheckpoint(ctx context.Context, store object.Store, cp *checkpoint.Manager, m *checkpoint.Manifest, lock *election.LockRecord, tmpDir string, log Logger) (rev, seq int64, err error) {
	dir, err := os.MkdirTemp(tmpDir, "t4-convert-*")
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	dbDir := filepath.Join(dir, "db")
	var term uint64
	var covered int64
	if m != nil {
		if _, _, err := cp.Restore(ctx, store, m.CheckpointKey, dbDir); err != nil {
			return 0, 0, fmt.Errorf("t4: restore checkpoint %s: %w", m.CheckpointKey, err)
		}
		term, covered = m.Term, m.LastSequence
	}
	db, err := istore.Open(dbDir, log)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = db.Close() }()
	if err := replayRemote(ctx, db, store, db.LastSequence(), covered, log); err != nil {
		return 0, 0, fmt.Errorf("t4: replay the WAL: %w", err)
	}
	rev, seq = db.CurrentRevision(), db.LastSequence()
	if lock != nil && lock.CommittedSeq > seq {
		return 0, 0, fmt.Errorf("t4: object storage holds the WAL through seq %d, and the last leader committed through %d", seq, lock.CommittedSeq)
	}
	if seq == 0 {
		return 0, 0, errors.New("t4: the object store holds no data to convert; start Raft mode on an empty one")
	}
	hasMeta, err := db.HasMeta()
	if err != nil {
		return 0, 0, err
	}
	format := checkpoint.FormatVersionBase
	if hasMeta {
		format = checkpoint.FormatVersionMeta
	}
	cpDir := filepath.Join(dir, "cp")
	if err := db.Flush(); err != nil {
		return 0, 0, err
	}
	if err := db.Pebble().Checkpoint(cpDir); err != nil {
		return 0, 0, err
	}
	// A term past the lock mode checkpoint's keeps the two apart when no
	// WAL followed it.
	if err := cp.WriteDirAtRaftIndex(ctx, cpDir, store, term+1, rev, seq, 0, nil, format); err != nil {
		return 0, 0, fmt.Errorf("t4: write the Raft mode checkpoint: %w", err)
	}
	log.Infof("t4: converted to Raft mode at rev=%d seq=%d", rev, seq)
	return rev, seq, nil
}
