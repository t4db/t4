package t4

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/t4db/t4/pkg/object"
)

// TestLeaderDoesNotExposeUnfencedWrite (#443): a write that a node may lack
// is fenced out of elections before the leader applies it, so a reader on
// the leader never sees a write a new leader may not have. If the fence
// cannot be written, the leader stops rather than apply it.
func TestLeaderDoesNotExposeUnfencedWrite(t *testing.T) {
	shared := object.NewMem()
	type member struct {
		cfg   Config
		node  *Node
		store *gatedStore
	}
	members := make([]*member, 3)
	for i := range members {
		addr := freeAddrLocal(t)
		m := &member{store: newGatedStore(shared)}
		m.cfg = Config{
			DataDir: t.TempDir(), ObjectStore: m.store, NodeID: fmt.Sprintf("lf-node-%d", i),
			PeerListenAddr: addr, AdvertisePeerAddr: addr, FollowerMaxRetries: 2, PeerBufferSize: 1000,
			SegmentMaxAge: time.Hour, CheckpointInterval: time.Hour, LeaderWatchInterval: minLeaderWatchInterval,
		}
		n, err := Open(m.cfg)
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		m.node = n
		members[i] = m
	}
	t.Cleanup(func() {
		for _, m := range members {
			if m.node != nil {
				_ = m.node.Close()
			}
		}
	})
	var all []*Node
	for _, m := range members {
		all = append(all, m.node)
	}
	leaderNode := waitForLeaderNodeLocal(t, all, 10*time.Second)
	var a, c *member
	for _, m := range members {
		switch {
		case m.node == leaderNode:
			a = m
		case c == nil:
			c = m
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if _, err := a.node.Put(ctx, "/warm", []byte("v"), 0); err != nil {
		t.Fatal(err)
	}

	// C leaves, so the next write needs a fence, which A cannot write.
	if err := c.node.Close(); err != nil {
		t.Fatal(err)
	}
	c.node = nil
	a.store.block()
	putCtx, putCancel := context.WithTimeout(ctx, 2*time.Second)
	if _, err := a.node.Put(putCtx, "/unfenced", []byte("v"), 0); err == nil {
		t.Fatal("a write needing an unwritable fence was acknowledged")
	}
	putCancel()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if kv, _ := a.node.Get("/unfenced"); kv != nil {
			t.Fatal("the leader exposed a write it could not fence")
		}
		select {
		case <-a.node.stopped:
			return // stepped down without ever exposing it
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatal("the leader neither exposed the write nor stopped")
}
