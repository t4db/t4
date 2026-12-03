// Package raftlog is the Raft log of Raft mode, kept in its own Pebble
// instance, separate from the T4 WAL and the T4 Pebble store.
//
// As in etcd, the library reads the log from a raft.MemoryStorage, and this
// package makes it durable: Save writes to Pebble before the memory copy,
// and Open loads the memory copy back.
package raftlog

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var (
	keyHardState = []byte("h")
	keySnapshot  = []byte("s")
)

const entryPrefix = 'e'

func entryKey(i uint64) []byte {
	k := make([]byte, 9)
	k[0] = entryPrefix
	binary.BigEndian.PutUint64(k[1:], i)
	return k
}

// Storage is a raft.MemoryStorage persisted in Pebble. The snapshot holds
// the membership and where the log starts.
type Storage struct {
	*raft.MemoryStorage
	db *pebble.DB
}

// Open opens or creates the log in dir. On first open the log starts empty
// with voters as its membership; later opens ignore voters.
func Open(dir string, voters []uint64) (*Storage, error) {
	db, err := pebble.Open(dir, &pebble.Options{Logger: quietLogger{}})
	if err != nil {
		return nil, fmt.Errorf("raftlog: open %s: %w", dir, err)
	}
	s := &Storage{MemoryStorage: raft.NewMemoryStorage(), db: db}
	if err := s.load(voters); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Storage) load(voters []uint64) error {
	snap := &pb.Snapshot{}
	switch err := s.get(keySnapshot, snap); {
	case errors.Is(err, pebble.ErrNotFound):
		snap = &pb.Snapshot{Metadata: &pb.SnapshotMetadata{ConfState: &pb.ConfState{Voters: voters}}}
		b := s.db.NewBatch()
		defer func() { _ = b.Close() }()
		if err := put(b, keySnapshot, snap); err != nil {
			return err
		}
		if err := b.Commit(pebble.Sync); err != nil {
			return fmt.Errorf("raftlog: write initial state: %w", err)
		}
	case err != nil:
		return err
	}
	if err := s.MemoryStorage.ApplySnapshot(snap); err != nil {
		return err
	}
	hs := &pb.HardState{}
	switch err := s.get(keyHardState, hs); {
	case err == nil:
		if err := s.SetHardState(hs); err != nil {
			return err
		}
	case !errors.Is(err, pebble.ErrNotFound):
		return err
	}
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: entryKey(0), UpperBound: entryKey(^uint64(0))})
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	var ents []*pb.Entry
	for ok := it.First(); ok; ok = it.Next() {
		e := &pb.Entry{}
		if err := proto.Unmarshal(it.Value(), e); err != nil {
			return fmt.Errorf("raftlog: decode entry: %w", err)
		}
		ents = append(ents, e)
	}
	if err := it.Error(); err != nil {
		return err
	}
	return s.Append(ents)
}

func (s *Storage) get(key []byte, m proto.Message) error {
	v, closer, err := s.db.Get(key)
	if err != nil {
		return err
	}
	defer func() { _ = closer.Close() }()
	if err := proto.Unmarshal(v, m); err != nil {
		return fmt.Errorf("raftlog: decode %q: %w", key, err)
	}
	return nil
}

// Close closes the Pebble instance.
func (s *Storage) Close() error { return s.db.Close() }

// Save persists what a raft.Ready asks for, in one synced batch, then makes
// it readable: a snapshot replaces the whole log, entries replace the log
// from their first index on, and the HardState is overwritten. Empty
// arguments are skipped.
func (s *Storage) Save(hs *pb.HardState, ents []*pb.Entry, snap *pb.Snapshot) error {
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	last, _ := s.LastIndex()
	if !raft.IsEmptySnap(snap) {
		if err := put(b, keySnapshot, snap); err != nil {
			return err
		}
		if err := b.DeleteRange(entryKey(0), entryKey(last+1), nil); err != nil {
			return err
		}
	}
	if len(ents) > 0 {
		if err := b.DeleteRange(entryKey(ents[0].GetIndex()), entryKey(max(last+1, ents[0].GetIndex())), nil); err != nil {
			return err
		}
		for _, e := range ents {
			if err := put(b, entryKey(e.GetIndex()), e); err != nil {
				return err
			}
		}
	}
	if !raft.IsEmptyHardState(hs) {
		if err := put(b, keyHardState, hs); err != nil {
			return err
		}
	}
	if err := b.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("raftlog: save: %w", err)
	}
	if !raft.IsEmptySnap(snap) {
		if err := s.MemoryStorage.ApplySnapshot(snap); err != nil {
			return err
		}
	}
	if err := s.Append(ents); err != nil {
		return err
	}
	if !raft.IsEmptyHardState(hs) {
		return s.SetHardState(hs)
	}
	return nil
}

// Compact drops the log up to and including i, replacing it with a snapshot
// at i that carries data. i must be an applied index.
func (s *Storage) Compact(i uint64, data []byte) error {
	prev, err := s.Snapshot()
	if err != nil {
		return err
	}
	if i <= prev.GetMetadata().GetIndex() {
		return raft.ErrCompacted
	}
	snap, err := s.CreateSnapshot(i, prev.GetMetadata().GetConfState(), data)
	if err != nil {
		return err
	}
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := put(b, keySnapshot, snap); err != nil {
		return err
	}
	if err := b.DeleteRange(entryKey(0), entryKey(i+1), nil); err != nil {
		return err
	}
	if err := b.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("raftlog: compact: %w", err)
	}
	return s.MemoryStorage.Compact(i)
}

func put(b *pebble.Batch, key []byte, m proto.Message) error {
	v, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	return b.Set(key, v, nil)
}

// quietLogger drops Pebble's informational lines (WAL recovery on every
// open) and keeps its fatal ones.
type quietLogger struct{}

func (quietLogger) Infof(string, ...interface{}) {}
func (quietLogger) Fatalf(format string, args ...interface{}) {
	pebble.DefaultLogger.Fatalf(format, args...)
}
