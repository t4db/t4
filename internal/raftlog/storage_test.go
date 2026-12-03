package raftlog

import (
	"errors"
	"slices"
	"testing"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func ent(i, term uint64) *pb.Entry {
	return &pb.Entry{Index: new(i), Term: new(term), Data: []byte{byte(i)}}
}

func terms(t *testing.T, s *Storage, lo, hi uint64) []uint64 {
	t.Helper()
	es, err := s.Entries(lo, hi, ^uint64(0))
	if err != nil {
		t.Fatalf("Entries(%d, %d): %v", lo, hi, err)
	}
	var out []uint64
	for i, e := range es {
		if e.GetIndex() != lo+uint64(i) {
			t.Fatalf("entry %d has index %d", lo+uint64(i), e.GetIndex())
		}
		out = append(out, e.GetTerm())
	}
	return out
}

func open(t *testing.T, dir string) *Storage {
	t.Helper()
	s, err := Open(dir, []uint64{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStorageContract(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)

	if f, _ := s.FirstIndex(); f != 1 {
		t.Fatalf("empty log: FirstIndex = %d, want 1", f)
	}
	if l, _ := s.LastIndex(); l != 0 {
		t.Fatalf("empty log: LastIndex = %d, want 0", l)
	}
	if term, err := s.Term(0); err != nil || term != 0 {
		t.Fatalf("Term(0) = %d, %v", term, err)
	}
	_, cs, _ := s.InitialState()
	if !slices.Equal(cs.GetVoters(), []uint64{1, 2, 3}) {
		t.Fatalf("voters = %v", cs.GetVoters())
	}

	hs := &pb.HardState{Term: new(uint64(2)), Vote: new(uint64(1)), Commit: new(uint64(3))}
	if err := s.Save(hs, []*pb.Entry{ent(1, 1), ent(2, 1), ent(3, 2), ent(4, 2), ent(5, 2)}, nil); err != nil {
		t.Fatal(err)
	}
	// A new leader replaces the uncommitted tail from 4.
	if err := s.Save(nil, []*pb.Entry{ent(4, 3)}, nil); err != nil {
		t.Fatal(err)
	}
	if got := terms(t, s, 1, 5); !slices.Equal(got, []uint64{1, 1, 2, 3}) {
		t.Fatalf("after truncation: terms %v", got)
	}
	if l, _ := s.LastIndex(); l != 4 {
		t.Fatalf("LastIndex = %d, want 4", l)
	}
	if _, err := s.Term(5); !errors.Is(err, raft.ErrUnavailable) {
		t.Fatalf("Term(5) after truncation: %v", err)
	}
	if err := s.Save(nil, []*pb.Entry{ent(7, 3)}, nil); err == nil {
		t.Fatal("append with a gap succeeded")
	}

	// maxSize still returns one entry.
	if es, _ := s.Entries(1, 5, 0); len(es) != 1 {
		t.Fatalf("Entries with maxSize 0 returned %d entries", len(es))
	}

	if err := s.Compact(2, []byte("cp")); err != nil {
		t.Fatal(err)
	}
	if f, _ := s.FirstIndex(); f != 3 {
		t.Fatalf("after compaction: FirstIndex = %d, want 3", f)
	}
	if term, err := s.Term(2); err != nil || term != 1 {
		t.Fatalf("Term(FirstIndex-1) = %d, %v", term, err)
	}
	if _, err := s.Term(1); !errors.Is(err, raft.ErrCompacted) {
		t.Fatalf("Term(1) after compaction: %v", err)
	}
	if _, err := s.Entries(2, 4, ^uint64(0)); !errors.Is(err, raft.ErrCompacted) {
		t.Fatalf("Entries(2) after compaction: %v", err)
	}
	if err := s.Compact(2, nil); !errors.Is(err, raft.ErrCompacted) {
		t.Fatalf("second Compact(2): %v", err)
	}
	// Entries the snapshot already covers are skipped.
	if err := s.Save(nil, []*pb.Entry{ent(2, 1), ent(3, 2), ent(4, 3), ent(5, 3)}, nil); err != nil {
		t.Fatal(err)
	}

	// Restart: everything comes back from Pebble.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(t, dir)
	defer func() { _ = s.Close() }()
	gotHS, _, _ := s.InitialState()
	if gotHS.GetTerm() != 2 || gotHS.GetVote() != 1 || gotHS.GetCommit() != 3 {
		t.Fatalf("HardState after restart: %v", gotHS)
	}
	if got := terms(t, s, 3, 6); !slices.Equal(got, []uint64{2, 3, 3}) {
		t.Fatalf("after restart: terms %v", got)
	}
	snap, _ := s.Snapshot()
	if snap.GetMetadata().GetIndex() != 2 || string(snap.GetData()) != "cp" {
		t.Fatalf("snapshot after restart: %v", snap)
	}

	// A snapshot from the leader replaces the whole log.
	in := &pb.Snapshot{Data: []byte("cp2"), Metadata: &pb.SnapshotMetadata{
		Index: new(uint64(10)), Term: new(uint64(4)), ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
	}}
	if err := s.Save(nil, nil, in); err != nil {
		t.Fatal(err)
	}
	if f, _ := s.FirstIndex(); f != 11 {
		t.Fatalf("after snapshot: FirstIndex = %d", f)
	}
	if l, _ := s.LastIndex(); l != 10 {
		t.Fatalf("after snapshot: LastIndex = %d", l)
	}
	if term, _ := s.Term(10); term != 4 {
		t.Fatalf("after snapshot: Term(10) = %d", term)
	}
	if err := s.Save(nil, []*pb.Entry{ent(11, 4)}, nil); err != nil {
		t.Fatal(err)
	}
	if got := terms(t, s, 11, 12); !slices.Equal(got, []uint64{4}) {
		t.Fatalf("after snapshot: terms %v", got)
	}
}
