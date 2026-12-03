package t4

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/t4db/t4/internal/wal"
)

// raftCluster is an in-process Raft mode cluster.
type raftCluster struct {
	t       *testing.T
	members map[string]string // NodeID → peer address
	dirs    map[string]string
	nodes   map[string]*Node
}

func newRaftCluster(t *testing.T, size int) *raftCluster {
	c := &raftCluster{t: t, members: map[string]string{}, dirs: map[string]string{}, nodes: map[string]*Node{}}
	for i := range size {
		id := fmt.Sprintf("n%d", i)
		c.members[id] = freeAddrLocal(t)
		c.dirs[id] = t.TempDir()
	}
	for id := range c.members {
		c.open(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.close(id)
		}
	})
	return c
}

func (c *raftCluster) open(id string) {
	c.t.Helper()
	n, err := Open(Config{
		Consensus:      ConsensusRaft,
		InitialCluster: c.members,
		NodeID:         id,
		PeerListenAddr: c.members[id],
		DataDir:        c.dirs[id],
		Logger:         NoopLogger,
	})
	if err != nil {
		c.t.Fatalf("open %s: %v", id, err)
	}
	c.nodes[id] = n
}

func (c *raftCluster) close(id string) {
	c.t.Helper()
	if err := c.nodes[id].Close(); err != nil {
		c.t.Errorf("close %s: %v", id, err)
	}
	delete(c.nodes, id)
}

// leader waits until exactly one open node takes writes and returns its ID.
func (c *raftCluster) leader() string {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []string
		for id, n := range c.nodes {
			if n.IsLeader() {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no single leader")
	return ""
}

// put writes through node id, retrying while there is no leader.
func (c *raftCluster) put(id, key, value string) int64 {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		rev, err := c.nodes[id].Put(ctx, key, []byte(value), 0)
		cancel()
		if err == nil {
			return rev
		}
		if !errors.Is(err, ErrNoLeader) || time.Now().After(deadline) {
			c.t.Fatalf("put %s via %s: %v", key, id, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// converge waits until every open node is at rev and holds want.
func (c *raftCluster) converge(rev int64, want map[string]string) {
	c.t.Helper()
	for id, n := range c.nodes {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := n.WaitForRevision(ctx, rev)
		cancel()
		if err != nil {
			c.t.Fatalf("%s: wait for revision %d: %v (at %d)", id, rev, err, n.CurrentRevision())
		}
		for k, v := range want {
			kv, err := n.Get(k)
			if err != nil || kv == nil || string(kv.Value) != v {
				c.t.Fatalf("%s: %s = %+v (%v), want %q", id, k, kv, err, v)
			}
		}
	}
}

func TestRaftModeWritesReachEveryNode(t *testing.T) {
	c := newRaftCluster(t, 3)
	c.leader()
	want := map[string]string{}
	var rev int64
	for i := range 30 {
		for id := range c.members {
			k := fmt.Sprintf("k-%s-%d", id, i)
			// Through followers too: they forward to the leader.
			rev = max(rev, c.put(id, k, "v"))
			want[k] = "v"
		}
	}
	if rev != 90 {
		t.Fatalf("90 puts ended at revision %d", rev)
	}
	c.converge(rev, want)

	// Conditions are evaluated on the leader's state and hold everywhere.
	lead := c.leader()
	ctx := context.Background()
	if _, err := c.nodes[lead].Create(ctx, "k-n0-0", []byte("x"), 0); !errors.Is(err, ErrKeyExists) {
		t.Fatalf("create of an existing key: %v", err)
	}
	for id := range c.members {
		if id == lead {
			continue
		}
		cur := c.mustGet(id, "k-n0-0").Revision
		_, _, ok, err := c.nodes[id].Update(ctx, "k-n0-0", []byte("updated"), cur+1000, 0)
		if err != nil || ok {
			t.Fatalf("update at a stale revision: ok=%v err=%v", ok, err)
		}
		newRev, _, ok, err := c.nodes[id].Update(ctx, "k-n0-0", []byte("updated"), cur, 0)
		if err != nil || !ok {
			t.Fatalf("update at the current revision: ok=%v err=%v", ok, err)
		}
		want["k-n0-0"] = "updated"
		c.converge(newRev, want)
		break
	}
}

func (c *raftCluster) mustGet(id, key string) *KeyValue {
	c.t.Helper()
	kv, err := c.nodes[id].Get(key)
	if err != nil || kv == nil {
		c.t.Fatalf("%s: get %s: %+v %v", id, key, kv, err)
	}
	return kv
}

// TestRaftModeLeaderFailover: writers keep writing through every node while
// the leader is closed. Every acknowledged write survives on every node, the
// old leader catches up when it comes back, and the nodes agree on every
// revision.
func TestRaftModeLeaderFailover(t *testing.T) {
	c := newRaftCluster(t, 3)
	old := c.leader()

	var (
		mu    sync.Mutex
		acked = map[string]string{}
		wg    sync.WaitGroup
		stop  = make(chan struct{})
	)
	for id := range c.members {
		if id == old {
			continue
		}
		n := c.nodes[id]
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := fmt.Sprintf("w-%s-%d", id, i)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err := n.Put(ctx, k, []byte(k), 0)
				cancel()
				if err == nil {
					mu.Lock()
					acked[k] = k
					mu.Unlock()
				} else {
					time.Sleep(10 * time.Millisecond)
				}
			}
		}()
	}
	time.Sleep(300 * time.Millisecond)
	c.close(old)
	lead := c.leader()
	if lead == old {
		t.Fatal("the closed node is still the leader")
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()

	rev := c.put(lead, "after", "x")
	c.open(old)
	mu.Lock()
	acked["after"] = "x"
	if len(acked) < 10 {
		t.Fatalf("only %d writes acknowledged", len(acked))
	}
	c.converge(rev, acked)
	mu.Unlock()

	// Same revisions everywhere: each node's history of every key matches.
	for id, n := range c.nodes {
		for k := range acked {
			if a, b := c.mustGet(id, k).Revision, c.mustGet(lead, k).Revision; a != b {
				t.Fatalf("%s: %s at revision %d, leader has %d", id, k, a, b)
			}
		}
		if n.CurrentRevision() != rev {
			t.Fatalf("%s at revision %d, want %d", id, n.CurrentRevision(), rev)
		}
	}
}

func TestRaftModeRestartAll(t *testing.T) {
	c := newRaftCluster(t, 3)
	want := map[string]string{}
	var rev int64
	for i := range 20 {
		k := fmt.Sprintf("k%d", i)
		rev = c.put(c.leader(), k, k)
		want[k] = k
	}
	for id := range c.members {
		c.close(id)
	}
	for id := range c.members {
		c.open(id)
	}
	c.converge(rev, want)
	rev = c.put(c.leader(), "more", "m")
	want["more"] = "m"
	c.converge(rev, want)
}

func TestRaftModeMinorityRefusesWrites(t *testing.T) {
	c := newRaftCluster(t, 3)
	lead := c.leader()
	c.put(lead, "a", "1")
	var left string
	for id := range c.members {
		if left == "" && id != lead {
			left = id
			continue
		}
		c.close(id)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := c.nodes[left].Put(ctx, "b", []byte("2"), 0); err == nil {
		t.Fatal("a lone node acknowledged a write")
	}
	if kv, _ := c.nodes[left].Get("b"); kv != nil {
		t.Fatalf("a lone node applied %+v", kv)
	}
}

func TestRaftBatchEncoding(t *testing.T) {
	batch := []*writeReq{
		{entry: createEntryForTest(5, "a", "1")},
		{entry: createEntryForTest(6, "b", "2")},
	}
	proposer, id, base, entries, err := decodeRaftBatch(encodeRaftBatch(7, 8, 9, batch))
	if err != nil || proposer != 7 || id != 8 || base != 9 || len(entries) != 2 ||
		entries[0].Key != "a" || entries[1].Revision != 6 || string(entries[1].Value) != "2" {
		t.Fatalf("round trip: %d %d %d %+v %v", proposer, id, base, entries, err)
	}
	data := encodeRaftBatch(7, 8, 9, batch)
	if _, _, _, _, err := decodeRaftBatch(data[:len(data)-1]); err == nil {
		t.Fatal("a truncated batch decoded")
	}
}

func createEntryForTest(rev int64, key, value string) wal.Entry {
	return wal.Entry{Revision: rev, Term: 1, Op: wal.OpCreate, Key: key, Value: []byte(value), CreateRevision: rev, Version: 1}
}

// TestRaftModeSkipsStaleEntries: an entry prepared on a state the log did
// not reach is skipped, and when it is the leader's own, its writers are
// told and the leader takes writes again from what is applied.
func TestRaftModeSkipsStaleEntries(t *testing.T) {
	c := newRaftCluster(t, 1)
	lead := c.leader()
	n := c.nodes[lead]
	c.put(lead, "a", "1")
	ctx := context.Background()

	// Another node's entry, prepared past what is applied.
	stale := []*writeReq{{entry: createEntryForTest(9, "ghost", "x")}}
	if err := n.raft.node.Propose(ctx, encodeRaftBatch(n.raft.id+1, 1, n.db.Load().LastSequence()+5, stale)); err != nil {
		t.Fatal(err)
	}
	rev := c.put(lead, "b", "2")
	if rev != 2 {
		t.Fatalf("put after a skipped entry at revision %d, want 2", rev)
	}
	if kv, _ := n.Get("ghost"); kv != nil {
		t.Fatalf("a stale entry was applied: %+v", kv)
	}

	// The leader's own: its writer fails, and the leader rearms.
	req := newWriteReq(ctx, createEntryForTest(3, "own", "x"))
	n.queued.Add(1)
	r := n.raft
	r.mu.Lock()
	r.proposals[42] = &raftProposal{term: n.currentTerm(), batch: []*writeReq{req}}
	r.mu.Unlock()
	if err := r.node.Propose(ctx, encodeRaftBatch(r.id, 42, n.db.Load().LastSequence()+1, []*writeReq{req})); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-req.done:
		if !errors.Is(err, errRaftStale) {
			t.Fatalf("own stale entry finished with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("own stale entry never finished")
	}
	c.leader()
	if rev := c.put(lead, "c", "3"); rev != 3 {
		t.Fatalf("put after rearm at revision %d, want 3", rev)
	}
	c.converge(3, map[string]string{"a": "1", "b": "2", "c": "3"})
}
