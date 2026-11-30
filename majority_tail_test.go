package t4

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/t4db/t4/internal/election"
	"github.com/t4db/t4/internal/wal"
	"github.com/t4db/t4/pkg/object"
)

// TestMajorityLeaderCommitsInheritedTail: in majority mode, follower B holds
// an entry its leader A never declared committed. B takes over, but exposes
// and uploads the entry only once an entry of its own term is on a majority
// of voters, and does not lead until then.
func TestMajorityLeaderCommitsInheritedTail(t *testing.T) {
	oldTick, oldTimeout := membershipTick, memberTimeout
	membershipTick, memberTimeout = 50*time.Millisecond, time.Hour
	t.Cleanup(func() { membershipTick, memberTimeout = oldTick, oldTimeout })

	shared := object.NewMem()
	type member struct {
		cfg   Config
		node  *Node
		store *gatedStore
		proxy *blockableProxyLocal
	}
	members := make([]*member, 3)
	for i := range members {
		listen := freeAddrLocal(t)
		m := &member{proxy: newBlockableProxyLocal(t, listen), store: newGatedStore(shared)}
		m.cfg = Config{
			DataDir:             t.TempDir(),
			ObjectStore:         m.store,
			NodeID:              fmt.Sprintf("maj-node-%d", i),
			PeerListenAddr:      listen,
			AdvertisePeerAddr:   m.proxy.Addr(),
			FollowerMaxRetries:  2,
			FollowerWaitMode:    FollowerWaitMajority,
			SegmentMaxAge:       200 * time.Millisecond,
			CheckpointInterval:  time.Hour,
			LeaderWatchInterval: minLeaderWatchInterval,
		}
		members[i] = m
	}
	t.Cleanup(func() {
		for _, m := range members {
			if m.node != nil {
				_ = m.node.Close()
			}
		}
	})
	for _, m := range members {
		n, err := Open(m.cfg)
		if err != nil {
			t.Fatal(err)
		}
		m.node = n
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	for _, m := range members {
		for {
			if v := m.node.recordedVoters(); len(v) == 3 {
				break
			}
			if ctx.Err() != nil {
				t.Fatal("membership never reached three voters")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	all := []*Node{members[0].node, members[1].node, members[2].node}
	leader := waitForLeaderNodeLocal(t, all, 10*time.Second)
	var a, b, c *member
	for _, m := range members {
		switch {
		case m.node == leader:
			a = m
		case b == nil:
			b = m
		default:
			c = m
		}
	}
	warm, err := a.node.Put(ctx, "/warm", []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.node.WaitForRevision(ctx, warm); err != nil {
		t.Fatal(err)
	}

	// C leaves, so A must fence its next write, which it cannot with its
	// object storage gone: B holds the entry, not declared committed.
	if err := c.node.Close(); err != nil {
		t.Fatal(err)
	}
	c.node = nil
	bWAL := b.cfg.DataDir + "/wal"
	before, err := wal.MaxSequence(bWAL)
	if err != nil {
		t.Fatal(err)
	}
	a.store.block()
	go func() { _, _ = a.node.Put(ctx, "/tail", []byte("v"), 0) }()
	for {
		if seq, _ := wal.MaxSequence(bWAL); seq > before {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("B never wrote the entry")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// A is gone. B takes over the lock but has no voter majority to commit
	// with: it must neither lead, expose the entry, nor upload it.
	a.proxy.block()
	deadline := time.Now().Add(30 * time.Second)
	probe := election.NewLock(shared, "probe", "")
	for {
		if rec, _ := probe.Read(ctx); rec != nil && rec.NodeID == b.cfg.NodeID {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("B never took over the lock")
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(time.Second)
	if b.node.IsLeader() {
		t.Fatal("B leads without having committed its inherited log")
	}
	if kv, _ := b.node.Get("/tail"); kv != nil {
		t.Fatal("B exposed an entry no majority committed")
	}
	if objectStoreHasKey(t, shared, "/tail") {
		t.Fatal("an entry no majority committed reached object storage")
	}

	// C is back: B commits the inherited entry with one of its own term.
	if c.node, err = Open(c.cfg); err != nil {
		t.Fatal(err)
	}
	for _, n := range []*Node{b.node, c.node} {
		for {
			if kv, _ := n.Get("/tail"); kv != nil {
				break
			}
			if ctx.Err() != nil {
				t.Fatal("the inherited entry never became visible once a majority was back")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !b.node.IsLeader() {
		t.Fatal("B does not lead after committing its inherited log")
	}
	for !objectStoreHasKey(t, shared, "/tail") {
		if ctx.Err() != nil {
			t.Fatal("the committed entry never reached object storage")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// objectStoreHasKey reports whether any WAL segment in store holds a write to key.
func objectStoreHasKey(t *testing.T, store object.Store, key string) bool {
	t.Helper()
	ctx := context.Background()
	keys, err := store.List(ctx, "wal/")
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		rc, err := store.Get(ctx, k)
		if errors.Is(err, object.ErrNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		sr, err := wal.NewSegmentReader(rc)
		if err != nil {
			_ = rc.Close()
			t.Fatal(err)
		}
		entries, _ := sr.ReadAll()
		_ = rc.Close()
		if slices.ContainsFunc(entries, func(e *wal.Entry) bool { return e.Key == key }) {
			return true
		}
	}
	return false
}
