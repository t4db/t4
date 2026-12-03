// Package raftlog is the Raft log of Raft mode: a raft.Storage kept in its
// own Pebble instance, separate from the T4 WAL and the T4 Pebble store.
//
// T4 applies only committed entries, so its WAL never needs to drop a
// suffix. The Raft log does (a follower's uncommitted tail is replaced by the
// leader's), and Pebble gives that for free.
package raftlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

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

// Storage is a raft.Storage backed by Pebble.
//
// The snapshot's metadata marks where the log starts: the entry at its index
// is the last one compacted away, and its term answers Term(FirstIndex-1).
// Its ConfState is the cluster's membership.
type Storage struct {
	db *pebble.DB

	mu   sync.Mutex
	hs   *pb.HardState
	snap *pb.Snapshot
	last uint64 // index of the last entry; snap index when the log is empty
}

// Open opens or creates the log in dir. On first open the log starts empty
// with voters as its membership; later opens ignore voters.
func Open(dir string, voters []uint64) (*Storage, error) {
	db, err := pebble.Open(dir, &pebble.Options{Logger: quietLogger{}})
	if err != nil {
		return nil, fmt.Errorf("raftlog: open %s: %w", dir, err)
	}
	s := &Storage{db: db}
	if err := s.load(voters); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Storage) load(voters []uint64) error {
	s.hs = &pb.HardState{}
	if err := s.get(keyHardState, s.hs); err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return err
	}
	s.snap = &pb.Snapshot{}
	switch err := s.get(keySnapshot, s.snap); {
	case errors.Is(err, pebble.ErrNotFound):
		s.snap = &pb.Snapshot{Metadata: &pb.SnapshotMetadata{
			ConfState: &pb.ConfState{Voters: voters},
			Index:     new(uint64(0)),
			Term:      new(uint64(0)),
		}}
		b, err := proto.Marshal(s.snap)
		if err != nil {
			return err
		}
		if err := s.db.Set(keySnapshot, b, pebble.Sync); err != nil {
			return fmt.Errorf("raftlog: write initial state: %w", err)
		}
	case err != nil:
		return err
	}
	s.last = s.snap.GetMetadata().GetIndex()
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: entryKey(0), UpperBound: entryKey(^uint64(0))})
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	if it.Last() {
		s.last = binary.BigEndian.Uint64(it.Key()[1:])
	}
	return it.Error()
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

// InitialState implements raft.Storage.
func (s *Storage) InitialState() (*pb.HardState, *pb.ConfState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return proto.Clone(s.hs).(*pb.HardState), pb.EnsureConfState(proto.Clone(s.snap.GetMetadata().GetConfState()).(*pb.ConfState)), nil
}

func (s *Storage) offset() uint64 { return s.snap.GetMetadata().GetIndex() }

// Entries implements raft.Storage.
func (s *Storage) Entries(lo, hi, maxSize uint64) ([]*pb.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo <= s.offset() {
		return nil, raft.ErrCompacted
	}
	if hi > s.last+1 {
		return nil, fmt.Errorf("raftlog: entries hi %d beyond last index %d", hi, s.last)
	}
	if lo >= hi {
		return nil, raft.ErrUnavailable
	}
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: entryKey(lo), UpperBound: entryKey(hi)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	var (
		ents []*pb.Entry
		size uint64
	)
	for ok := it.First(); ok; ok = it.Next() {
		e := &pb.Entry{}
		if err := proto.Unmarshal(it.Value(), e); err != nil {
			return nil, fmt.Errorf("raftlog: decode entry: %w", err)
		}
		if e.GetIndex() != lo+uint64(len(ents)) {
			return nil, fmt.Errorf("raftlog: entry %d missing", lo+uint64(len(ents)))
		}
		size += uint64(proto.Size(e))
		if len(ents) > 0 && size > maxSize {
			break
		}
		ents = append(ents, e)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	if len(ents) == 0 {
		return nil, fmt.Errorf("raftlog: entry %d missing", lo)
	}
	return ents, nil
}

// Term implements raft.Storage.
func (s *Storage) Term(i uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case i < s.offset():
		return 0, raft.ErrCompacted
	case i == s.offset():
		return s.snap.GetMetadata().GetTerm(), nil
	case i > s.last:
		return 0, raft.ErrUnavailable
	}
	e := &pb.Entry{}
	if err := s.get(entryKey(i), e); err != nil {
		return 0, fmt.Errorf("raftlog: term of %d: %w", i, err)
	}
	return e.GetTerm(), nil
}

// LastIndex implements raft.Storage.
func (s *Storage) LastIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last, nil
}

// FirstIndex implements raft.Storage.
func (s *Storage) FirstIndex() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.offset() + 1, nil
}

// Snapshot implements raft.Storage.
func (s *Storage) Snapshot() (*pb.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return proto.Clone(s.snap).(*pb.Snapshot), nil
}

// Save persists what a raft.Ready asks for, in one synced batch: a snapshot
// replaces the whole log, entries replace the log from their first index on,
// and the HardState is overwritten. Empty arguments are skipped.
func (s *Storage) Save(hs *pb.HardState, ents []*pb.Entry, snap *pb.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	offset, last := s.offset(), s.last
	if !raft.IsEmptySnap(snap) {
		if snap.GetMetadata().GetIndex() <= offset {
			return raft.ErrSnapOutOfDate
		}
		if err := s.put(b, keySnapshot, snap); err != nil {
			return err
		}
		if err := b.DeleteRange(entryKey(0), entryKey(last+1), nil); err != nil {
			return err
		}
		offset, last = snap.GetMetadata().GetIndex(), snap.GetMetadata().GetIndex()
	}
	if len(ents) > 0 && ents[0].GetIndex() <= offset {
		// Already compacted into the snapshot.
		skip := offset + 1 - ents[0].GetIndex()
		if skip >= uint64(len(ents)) {
			ents = nil
		} else {
			ents = ents[skip:]
		}
	}
	if len(ents) > 0 {
		first := ents[0].GetIndex()
		if first > last+1 {
			return fmt.Errorf("raftlog: append at %d leaves a gap after %d", first, last)
		}
		if err := b.DeleteRange(entryKey(first), entryKey(last+1), nil); err != nil {
			return err
		}
		for _, e := range ents {
			if err := s.put(b, entryKey(e.GetIndex()), e); err != nil {
				return err
			}
		}
		last = ents[len(ents)-1].GetIndex()
	}
	if !raft.IsEmptyHardState(hs) {
		if err := s.put(b, keyHardState, hs); err != nil {
			return err
		}
	}
	if err := b.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("raftlog: save: %w", err)
	}
	if !raft.IsEmptySnap(snap) {
		s.snap = proto.Clone(snap).(*pb.Snapshot)
	}
	if !raft.IsEmptyHardState(hs) {
		s.hs = proto.Clone(hs).(*pb.HardState)
	}
	s.last = last
	return nil
}

// Compact drops the log up to and including i, replacing it with a snapshot
// at i that carries data. i must be an applied index.
func (s *Storage) Compact(i uint64, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i <= s.offset() {
		return raft.ErrCompacted
	}
	if i > s.last {
		return fmt.Errorf("raftlog: compact %d beyond last index %d", i, s.last)
	}
	e := &pb.Entry{}
	if err := s.get(entryKey(i), e); err != nil {
		return fmt.Errorf("raftlog: compact at %d: %w", i, err)
	}
	snap := &pb.Snapshot{
		Data: data,
		Metadata: &pb.SnapshotMetadata{
			ConfState: s.snap.GetMetadata().GetConfState(),
			Index:     new(i),
			Term:      new(e.GetTerm()),
		},
	}
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := s.put(b, keySnapshot, snap); err != nil {
		return err
	}
	if err := b.DeleteRange(entryKey(0), entryKey(i+1), nil); err != nil {
		return err
	}
	if err := b.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("raftlog: compact: %w", err)
	}
	s.snap = snap
	return nil
}

func (s *Storage) put(b *pebble.Batch, key []byte, m proto.Message) error {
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
