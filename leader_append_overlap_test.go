package t4

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/t4db/t4/internal/testhook"
	"github.com/t4db/t4/internal/wal"
)

// TestLeaderAppendFailureAfterBroadcast: the leader sends a batch to its
// followers while appending it to its own WAL. If its append then fails, the
// write fails, the leader stops, no follower exposes the batch before a new
// leader decides about it, and the survivors carry on and converge.
func TestLeaderAppendFailureAfterBroadcast(t *testing.T) {
	c := newFailoverCluster(t, 3)
	leader := c.leader(t, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	warm, err := leader.Put(ctx, "/warm", []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range c.survivors(leader) {
		if err := n.WaitForRevision(ctx, warm); err != nil {
			t.Fatal(err)
		}
	}

	errAppend := errors.New("injected append failure")
	fail := func(entries []*wal.Entry) error {
		if !slices.ContainsFunc(entries, func(e *wal.Entry) bool { return e.Key == "/fail" }) {
			return nil
		}
		time.Sleep(300 * time.Millisecond) // the followers write and ACK it meanwhile
		return errAppend
	}
	testhook.LeaderAppendBatch.Store(&fail)
	t.Cleanup(func() { testhook.LeaderAppendBatch.Store(nil) })

	walSeq := func(n *Node) int64 {
		seq, err := wal.MaxSequence(filepath.Join(n.cfg.DataDir, "wal"))
		if err != nil {
			t.Fatal(err)
		}
		return seq
	}
	before := map[*Node]int64{}
	for _, n := range c.survivors(leader) {
		before[n] = walSeq(n)
	}
	if _, err := leader.Put(ctx, "/fail", []byte("v"), 0); err == nil {
		t.Fatal("a write whose leader append failed was acknowledged")
	}
	select {
	case <-leader.Done():
	case <-ctx.Done():
		t.Fatal("the leader kept running after its append failed")
	}
	wrote := false
	for _, n := range c.survivors(leader) {
		if kv, _ := n.Get("/fail"); kv != nil {
			t.Fatal("a follower exposed a batch its leader never appended")
		}
		wrote = wrote || walSeq(n) > before[n]
	}
	if !wrote {
		t.Fatal("no follower wrote the batch while the leader appended it: replication did not overlap the append")
	}
	testhook.LeaderAppendBatch.Store(nil)

	next := waitForLeaderNodeLocal(t, c.survivors(leader), 60*time.Second)
	rev, err := next.Put(ctx, "/after", []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	want, err := next.HashKV(rev)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range c.survivors(leader) {
		if err := n.WaitForRevision(ctx, rev); err != nil {
			t.Fatal(err)
		}
		got, err := n.HashKV(rev)
		if err != nil {
			t.Fatal(err)
		}
		if got.Hash != want.Hash {
			t.Fatalf("survivors diverged: %+v vs %+v", got, want)
		}
	}
}
