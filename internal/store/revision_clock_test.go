package store

import (
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"
)

// openAt opens a store at dir, failing the test on error.
func openAt(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir, nil)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	return s
}

// editPebble applies fn to the raw database at dir with the store closed.
func editPebble(t *testing.T, dir string, fn func(*pebble.DB)) {
	t.Helper()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatalf("pebble.Open: %v", err)
	}
	fn(db)
	if err := db.Close(); err != nil {
		t.Fatalf("pebble close: %v", err)
	}
}

// metaCurrentRevKey is written NoSync on every Apply, so a hard kill can lose
// it. A store that came back without it used to fall back to the older clock
// and then report every revision one above the rest of the cluster (#491).
func TestEtcdClockSurvivesLostCurrentRevKey(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")

	s := openAt(t, dir)
	if base := s.RevisionBase(); base != 0 {
		t.Fatalf("fresh store RevisionBase = %d, want 0", base)
	}
	apply(t, s, createEntry(2, "/k/a", []byte("v")))
	apply(t, s, createEntry(3, "/k/b", []byte("v")))
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	editPebble(t, dir, func(db *pebble.DB) {
		if err := db.Delete(metaCurrentRevKey, pebble.Sync); err != nil {
			t.Fatalf("delete current rev: %v", err)
		}
	})

	s2 := openAt(t, dir)
	defer func() { _ = s2.Close() }()
	if base := s2.RevisionBase(); base != 0 {
		t.Fatalf("RevisionBase after losing metaCurrentRevKey = %d, want 0: this node would report every revision %d above the rest of the cluster", base, base)
	}
}

// The mirror risk: guessing the clock from surviving log entries would lower
// the revisions an older database serves. A store with no durable marker and
// no flag stays on the older clock.
func TestOlderClockStoreKeepsItsClock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")

	s := openAt(t, dir)
	apply(t, s, createEntry(2, "/k/a", []byte("v")))
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Rewrite the store as a pre-#485 one: no marker, and a metaCurrentRevKey
	// value that carries the revision and the lease flag but nothing after.
	editPebble(t, dir, func(db *pebble.DB) {
		if err := db.Delete(metaClockKey, pebble.Sync); err != nil {
			t.Fatalf("delete marker: %v", err)
		}
		v := make([]byte, 9)
		binary.BigEndian.PutUint64(v, 2)
		v[8] = leaseIdxMaintained
		if err := db.Set(metaCurrentRevKey, v, pebble.Sync); err != nil {
			t.Fatalf("set legacy current rev: %v", err)
		}
	})

	s2 := openAt(t, dir)
	defer func() { _ = s2.Close() }()
	if base := s2.RevisionBase(); base != 1 {
		t.Fatalf("RevisionBase of a pre-#485 store = %d, want 1: its etcd API would drop every revision by %d", base, 1-base)
	}
	if marked, err := s2.hasKey(metaClockKey); err != nil || marked {
		t.Fatalf("older-clock store gained a clock marker (marked=%v err=%v)", marked, err)
	}
}

// A database created by v1.8.0 has the flag but no marker. Opening it writes
// the marker from what the store still records, so the next hard kill cannot
// demote it.
func TestExistingEtcdClockStoreGainsDurableMarker(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")

	s := openAt(t, dir)
	apply(t, s, createEntry(2, "/k/a", []byte("v")))
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	editPebble(t, dir, func(db *pebble.DB) {
		if err := db.Delete(metaClockKey, pebble.Sync); err != nil {
			t.Fatalf("delete marker: %v", err)
		}
	})

	s2 := openAt(t, dir)
	defer func() { _ = s2.Close() }()
	if base := s2.RevisionBase(); base != 0 {
		t.Fatalf("RevisionBase = %d, want 0", base)
	}
	marked, err := s2.hasKey(metaClockKey)
	if err != nil {
		t.Fatalf("hasKey: %v", err)
	}
	if !marked {
		t.Fatal("opening a v1.8.0-created store did not write the durable clock marker")
	}
}
