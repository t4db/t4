package store

import (
	"errors"
	"fmt"
	"testing"

	"github.com/t4db/t4/internal/wal"
)

// TestRecoverCommitsInChunks: a replay larger than a batch is applied in
// several, so a backlog of any size fits under Pebble's 4 GB batch limit
// (#474); a rewrite anywhere still applies nothing.
func TestRecoverCommitsInChunks(t *testing.T) {
	old := recoverChunkBytes
	recoverChunkBytes = 1 << 10
	t.Cleanup(func() { recoverChunkBytes = old })

	value := make([]byte, 100)
	var entries []wal.Entry
	for rev := int64(1); rev <= 200; rev++ {
		entries = append(entries, createEntry(rev, fmt.Sprintf("k%03d", rev), value))
	}
	entries = append(entries, compactEntry(200, 100))

	s := openMem(t)
	bad := append(append([]wal.Entry(nil), entries[:150]...), createEntry(120, "again", value))
	if err := s.Recover(bad); !errors.Is(err, errRevisionRewrite) {
		t.Fatalf("a rewrite in the last chunk: %v", err)
	}
	if s.CurrentRevision() != InitialRevision || s.LastSequence() != 0 {
		t.Fatalf("a refused replay applied up to rev %d seq %d", s.CurrentRevision(), s.LastSequence())
	}

	if err := s.Recover(entries); err != nil {
		t.Fatal(err)
	}
	if s.CurrentRevision() != 200 || s.LastSequence() != 200 {
		t.Fatalf("at rev %d seq %d, want 200", s.CurrentRevision(), s.LastSequence())
	}
	for _, k := range []string{"k001", "k150", "k200"} {
		if kv, err := s.Get(k); err != nil || kv == nil {
			t.Fatalf("get %s: %+v %v", k, kv, err)
		}
	}
	if _, err := s.GetAt("k050", 50); !errors.Is(err, ErrCompacted) {
		t.Fatalf("read below the replayed compaction: %v", err)
	}
}
