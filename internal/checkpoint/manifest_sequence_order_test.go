package checkpoint_test

import (
	"context"
	"errors"
	"testing"

	"github.com/t4db/t4/internal/checkpoint"
	"github.com/t4db/t4/pkg/object"
)

// TestSequenceOrderedManifest: with SetSequenceOrder a newer term does not
// move the manifest back to a lower sequence, and an older term may move it
// forward (Raft mode, specs/tla/raftobject).
func TestSequenceOrderedManifest(t *testing.T) {
	ctx := context.Background()
	store := object.NewMem()
	cp := checkpoint.New(nil)
	cp.SetSequenceOrder()

	if err := cp.WriteManifest(ctx, store, &checkpoint.Manifest{Term: 2, LastSequence: 900}); err != nil {
		t.Fatal(err)
	}
	if err := cp.WriteManifest(ctx, store, &checkpoint.Manifest{Term: 3, LastSequence: 800}); !errors.Is(err, checkpoint.ErrStaleManifest) {
		t.Fatalf("a higher term at a lower sequence: %v, want ErrStaleManifest", err)
	}
	if err := cp.WriteManifest(ctx, store, &checkpoint.Manifest{Term: 1, LastSequence: 1000}); err != nil {
		t.Fatalf("a lower term at a higher sequence: %v", err)
	}
	m, err := cp.ReadManifest(ctx, store)
	if err != nil || m.LastSequence != 1000 {
		t.Fatalf("manifest %+v %v", m, err)
	}
}
