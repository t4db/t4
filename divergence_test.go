package t4

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/t4db/t4/internal/wal"
	"github.com/t4db/t4/pkg/object"
)

// TestFollowerWithUnfencedTailResyncsAfterTakeover (#441, #442): follower B
// writes an entry its leader A never got fenced, and must not expose it. A
// dies, and C, which lacks the entry, takes over and writes different entries
// at the same sequences. B must not keep its entry and continue past C's: C
// refuses B's stream, and B resyncs from a checkpoint of C's term.
func TestFollowerWithUnfencedTailResyncsAfterTakeover(t *testing.T) {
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
			NodeID:              fmt.Sprintf("div-node-%d", i),
			PeerListenAddr:      listen,
			AdvertisePeerAddr:   m.proxy.Addr(),
			FollowerMaxRetries:  2,
			PeerBufferSize:      1000,
			SegmentMaxAge:       time.Hour,
			CheckpointInterval:  2 * time.Second,
			LeaderWatchInterval: minLeaderWatchInterval,
		}
		n, err := Open(m.cfg)
		if err != nil {
			t.Fatalf("open node %d: %v", i, err)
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
	var a, b, c *member
	for _, m := range members {
		switch {
		case m.node == leaderNode:
			a = m
		case b == nil:
			b = m
		default:
			c = m
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	warm, err := a.node.Put(ctx, "/warm", []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []*member{b, c} {
		if err := m.node.WaitForRevision(ctx, warm); err != nil {
			t.Fatal(err)
		}
	}

	// C leaves, so A must fence its next write; A cannot, with its object
	// storage gone, but B writes and acknowledges it. B must not apply it
	// (#442): A never declared it committed.
	if err := c.node.Close(); err != nil {
		t.Fatal(err)
	}
	c.node = nil
	bWAL := filepath.Join(b.cfg.DataDir, "wal")
	before, err := wal.MaxSequence(bWAL)
	if err != nil {
		t.Fatal(err)
	}
	a.store.block()
	go func() {
		putCtx, putCancel := context.WithTimeout(ctx, 2*time.Second)
		defer putCancel()
		_, _ = a.node.Put(putCtx, "/tail", []byte("unfenced"), 0)
	}()
	for {
		if seq, _ := wal.MaxSequence(bWAL); seq > before {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("B never wrote the unfenced entry")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// A dies. B, which holds the entry, cannot take over without object
	// storage; C comes back and does, without it.
	a.proxy.block()
	b.store.block()
	time.Sleep(500 * time.Millisecond)
	if kv, _ := b.node.Get("/tail"); kv != nil {
		t.Fatal("B exposed an entry its leader never acknowledged (#442)")
	}
	c.node, err = Open(c.cfg)
	if err != nil {
		t.Fatalf("reopen C: %v", err)
	}
	if got := waitForLeaderNodeLocal(t, []*Node{c.node}, 60*time.Second); got != c.node {
		t.Fatal("C did not take over")
	}
	if kv, _ := c.node.Get("/tail"); kv != nil {
		t.Fatal("C has the unfenced entry; the test did not set up divergence")
	}
	var last int64
	for i := 1; i <= 3; i++ {
		if last, err = c.node.Put(ctx, fmt.Sprintf("/new/%d", i), []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
	}

	// B follows C: it must end up with C's history, not its own entry.
	b.store.unblock()
	for {
		kv, _ := b.node.Get("/new/3")
		tail, _ := b.node.Get("/tail")
		if kv != nil && tail == nil {
			break
		}
		if kv != nil && tail != nil {
			t.Fatal("B applied C's entries on top of its own unfenced entry: replicas diverged")
		}
		if ctx.Err() != nil {
			t.Fatalf("B never converged on C's history (has /new/3: %v, /tail: %v)", kv != nil, tail != nil)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := b.node.WaitForRevision(ctx, last); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"/warm", "/new/1", "/new/2"} {
		if kv, _ := b.node.Get(key); kv == nil {
			t.Errorf("B lacks %s after resync", key)
		}
	}

	// A restarts with the entry still in its local WAL. Object-storage
	// replay must not stack C's entries on it; it rejoins and resyncs.
	_ = a.node.Close()
	a.node = nil
	a.store.unblock()
	a.proxy.unblock()
	if a.node, err = Open(a.cfg); err != nil {
		t.Fatalf("reopen A: %v", err)
	}
	for {
		kv, _ := a.node.Get("/new/3")
		tail, _ := a.node.Get("/tail")
		if kv != nil && tail == nil {
			break
		}
		if kv != nil && tail != nil {
			t.Fatal("restarted A applied C's entries on top of its own unfenced entry")
		}
		if ctx.Err() != nil {
			t.Fatalf("restarted A never converged (has /new/3: %v, /tail: %v)", kv != nil, tail != nil)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestFollowerRestartKeepsUnackedTailHidden (#442): a follower restarts while
// it holds entries it acknowledged but its leader has not declared committed.
// It must reopen (its WAL already holds them: asking the leader for them
// again would write them twice), keep them hidden, and apply them once the
// leader declares them committed.
func TestFollowerRestartKeepsUnackedTailHidden(t *testing.T) {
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
			DataDir: t.TempDir(), ObjectStore: m.store, NodeID: fmt.Sprintf("hide-node-%d", i),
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
	var a, b, c *member
	for _, m := range members {
		switch {
		case m.node == leaderNode:
			a = m
		case b == nil:
			b = m
		default:
			c = m
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	warm, err := a.node.Put(ctx, "/warm", []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.node.WaitForRevision(ctx, warm); err != nil {
		t.Fatal(err)
	}

	// C leaves, so writes need a fence; with A's object storage gone, B
	// acknowledges /held but A cannot declare it committed.
	if err := c.node.Close(); err != nil {
		t.Fatal(err)
	}
	c.node = nil
	bWAL := filepath.Join(b.cfg.DataDir, "wal")
	before, err := wal.MaxSequence(bWAL)
	if err != nil {
		t.Fatal(err)
	}
	a.store.block()
	held := make(chan error, 1)
	go func() {
		_, err := a.node.Put(ctx, "/held", []byte("v"), 0)
		held <- err
	}()
	for {
		if seq, _ := wal.MaxSequence(bWAL); seq > before {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("B never wrote /held")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := b.node.Close(); err != nil {
		t.Fatal(err)
	}
	if b.node, err = Open(b.cfg); err != nil {
		t.Fatalf("reopen B with an unacknowledged tail: %v", err)
	}
	if kv, _ := b.node.Get("/held"); kv != nil {
		t.Fatal("restarted B exposed an entry its leader never declared committed")
	}

	// A reaches object storage again: the fence is written, /held is
	// acknowledged and declared committed, and B applies it.
	a.store.unblock()
	select {
	case err := <-held:
		if err != nil {
			t.Fatalf("put /held: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("/held was never acknowledged")
	}
	for {
		if kv, _ := b.node.Get("/held"); kv != nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("B never applied /held after it was declared committed")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestRestartedFollowerDropsTailOfDeposedLeader (#442): follower B goes down
// holding an entry its leader A never got fenced. C takes over without it and
// writes past it. On restart, object-storage replay applies C's history over
// B's unapplied tail: B must not keep that entry in its WAL, where a replay
// up to its visible mark could later apply it.
func TestRestartedFollowerDropsTailOfDeposedLeader(t *testing.T) {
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
			DataDir: t.TempDir(), ObjectStore: m.store, NodeID: fmt.Sprintf("drop-node-%d", i),
			PeerListenAddr: listen, AdvertisePeerAddr: m.proxy.Addr(), FollowerMaxRetries: 2, PeerBufferSize: 1000,
			SegmentMaxAge: time.Hour, CheckpointInterval: time.Hour, LeaderWatchInterval: minLeaderWatchInterval,
		}
		n, err := Open(m.cfg)
		if err != nil {
			t.Fatalf("open node %d: %v", i, err)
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
	var a, b, c *member
	for _, m := range members {
		switch {
		case m.node == leaderNode:
			a = m
		case b == nil:
			b = m
		default:
			c = m
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	warm, err := a.node.Put(ctx, "/warm", []byte("v"), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []*member{b, c} {
		if err := m.node.WaitForRevision(ctx, warm); err != nil {
			t.Fatal(err)
		}
	}

	// As in TestFollowerWithUnfencedTailResyncsAfterTakeover, B writes /tail
	// but A cannot fence it; then B goes down with it, and A dies.
	if err := c.node.Close(); err != nil {
		t.Fatal(err)
	}
	c.node = nil
	bWAL := filepath.Join(b.cfg.DataDir, "wal")
	before, err := wal.MaxSequence(bWAL)
	if err != nil {
		t.Fatal(err)
	}
	a.store.block()
	go func() {
		putCtx, putCancel := context.WithTimeout(ctx, 2*time.Second)
		defer putCancel()
		_, _ = a.node.Put(putCtx, "/tail", []byte("unfenced"), 0)
	}()
	for {
		if seq, _ := wal.MaxSequence(bWAL); seq > before {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("B never wrote the unfenced entry")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := b.node.Close(); err != nil {
		t.Fatal(err)
	}
	b.node = nil
	if !walHasKey(t, bWAL, "/tail") {
		t.Fatal("B's WAL lacks /tail; the test did not set up the tail")
	}
	a.proxy.block()

	// C takes over without /tail and writes past it; with no follower
	// connected, each write reaches object storage before it is acknowledged.
	if c.node, err = Open(c.cfg); err != nil {
		t.Fatalf("reopen C: %v", err)
	}
	if got := waitForLeaderNodeLocal(t, []*Node{c.node}, 60*time.Second); got != c.node {
		t.Fatal("C did not take over")
	}
	var last int64
	for i := 1; i <= 3; i++ {
		if last, err = c.node.Put(ctx, fmt.Sprintf("/new/%d", i), []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
	}

	if b.node, err = Open(b.cfg); err != nil {
		t.Fatalf("reopen B: %v", err)
	}
	if err := b.node.WaitForRevision(ctx, last); err != nil {
		t.Fatal(err)
	}
	if kv, _ := b.node.Get("/tail"); kv != nil {
		t.Fatal("restarted B exposed an entry its leader never acknowledged")
	}
	// Open's replay already reached C's last write; the follow loop settles
	// the WAL tail as it starts.
	for walHasKey(t, bWAL, "/tail") {
		if ctx.Err() != nil {
			t.Fatal("restarted B kept a deposed leader's entry in its WAL under C's history")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// walHasKey reports whether a local WAL directory holds an entry for key.
func walHasKey(t *testing.T, dir, key string) bool {
	t.Helper()
	paths, err := wal.LocalSegments(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range paths {
		sr, closer, err := wal.OpenSegmentFile(p)
		if errors.Is(err, os.ErrNotExist) {
			continue // the follower is replacing its WAL
		}
		if err != nil {
			t.Fatal(err)
		}
		entries, _ := sr.ReadAll()
		closer()
		for _, e := range entries {
			if e.Key == key {
				return true
			}
		}
	}
	return false
}
