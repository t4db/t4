package wal

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestUploadGate: a sealed segment uploads only once the gate covers its last
// sequence, and Close leaves a segment the gate holds back local.
func TestUploadGate(t *testing.T) {
	var (
		gate atomic.Int64
		mu   sync.Mutex
		keys []string
	)
	uploaded := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(keys)
	}
	uploader := func(_ context.Context, _, key string) error {
		mu.Lock()
		keys = append(keys, key)
		mu.Unlock()
		return nil
	}
	old := gateRetry
	gateRetry = 10 * time.Millisecond
	t.Cleanup(func() { gateRetry = old })

	w, err := Open(t.TempDir(), 1, 1, WithUploader(uploader), WithSegmentMaxSize(1), WithUploadGate(gate.Load))
	if err != nil {
		t.Fatal(err)
	}
	w.Start(t.Context())
	for seq := int64(1); seq <= 3; seq++ { // one segment each
		if err := w.Append(&Entry{ID: seq, Revision: seq, Term: 1, Op: OpCreate, Key: "k", Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(100 * time.Millisecond)
	if got := uploaded(); len(got) != 0 {
		t.Fatalf("uploaded %v before the gate opened", got)
	}
	gate.Store(2)
	deadline := time.Now().Add(5 * time.Second)
	for len(uploaded()) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got, want := uploaded(), []string{ObjectKey(1, 1), ObjectKey(1, 2)}; !slices.Equal(got, want) {
		t.Fatalf("uploaded %v, want %v", got, want)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close with a held-back segment: %v", err)
	}
	if got := uploaded(); len(got) != 2 {
		t.Fatalf("Close uploaded past the gate: %v", got)
	}
}
