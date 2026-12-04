package t4

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/t4db/t4/internal/checkpoint"
	"github.com/t4db/t4/internal/election"
	"github.com/t4db/t4/internal/raftnode"
	istore "github.com/t4db/t4/internal/store"
	"github.com/t4db/t4/internal/wal"
	"github.com/t4db/t4/pkg/object"
)

// raftCluster is an in-process Raft mode cluster on a shared object store.
type raftCluster struct {
	t     *testing.T
	store *downStore // shared; down for every node at once
	// tune, if set, adjusts each node's Config.
	tune  func(*Config)
	addrs map[string]string // NodeID → peer address
	dirs  map[string]string
	nodes map[string]*Node
}

// newRaftCluster opens size nodes at once; one founds the cluster and the
// others join it. It waits until all are voters. tune, if given, adjusts
// every node's Config.
func newRaftCluster(t *testing.T, size int, tune ...func(*Config)) *raftCluster {
	c := newEmptyRaftCluster(t)
	if len(tune) > 0 {
		c.tune = tune[0]
	}
	for i := range size {
		c.add(fmt.Sprintf("n%d", i))
	}
	c.waitVoters(size)
	return c
}

func newEmptyRaftCluster(t *testing.T) *raftCluster {
	for v, d := range map[*time.Duration]time.Duration{&raftMembershipTick: 100 * time.Millisecond, &raftJoinRetry: 100 * time.Millisecond} {
		old := *v
		*v = d
		t.Cleanup(func() { *v = old })
	}
	c := &raftCluster{t: t, store: &downStore{Mem: object.NewMem()}, addrs: map[string]string{}, dirs: map[string]string{}, nodes: map[string]*Node{}}
	// Cleanups run last first: the nodes close before their directories,
	// which Windows cannot remove while files in them are open.
	_ = t.TempDir()
	t.Cleanup(func() {
		for id := range c.nodes {
			c.close(id)
		}
	})
	return c
}

// add opens a new node.
func (c *raftCluster) add(id string) {
	c.t.Helper()
	c.addrs[id] = freeAddrLocal(c.t)
	c.dirs[id] = c.t.TempDir()
	c.open(id)
}

func (c *raftCluster) open(id string) {
	c.t.Helper()
	cfg := Config{
		Consensus:      ConsensusRaft,
		ObjectStore:    c.store,
		NodeID:         id,
		PeerListenAddr: c.addrs[id],
		DataDir:        c.dirs[id],
		Logger:         NoopLogger,
	}
	if c.tune != nil {
		c.tune(&cfg)
	}
	n, err := Open(cfg)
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

// waitMembers waits until every open node has applied exactly voters and
// learners, by NodeID.
func (c *raftCluster) waitMembers(voters, learners []string) {
	c.t.Helper()
	names := func(ms []raftnode.Member) []string {
		var out []string
		for _, m := range ms {
			out = append(out, m.Name)
		}
		slices.Sort(out)
		return out
	}
	slices.Sort(voters)
	slices.Sort(learners)
	deadline := time.Now().Add(15 * time.Second)
	for id, n := range c.nodes {
		for {
			m := n.raft.node.Membership()
			if slices.Equal(names(m.Voters), voters) && slices.Equal(names(m.Learners), learners) {
				break
			}
			if time.Now().After(deadline) {
				c.t.Fatalf("%s: voters %v learners %v, want %v %v", id, names(m.Voters), names(m.Learners), voters, learners)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// waitVoters waits until every open node is a voter, and sees all of them.
func (c *raftCluster) waitVoters(size int) {
	c.t.Helper()
	var all []string
	for id := range c.nodes {
		all = append(all, id)
	}
	if len(all) != size {
		c.t.Fatalf("%d nodes open, want %d", len(all), size)
	}
	c.waitMembers(all, nil)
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
		for id := range c.addrs {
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
	for id := range c.addrs {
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
	for id := range c.addrs {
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
	for id := range c.addrs {
		c.close(id)
	}
	for id := range c.addrs {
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
	for id := range c.addrs {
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

// TestRaftModeMembershipGrows: a node started alone founds the cluster;
// nodes started later join as learners, become voters, and the cluster
// record lists them.
func TestRaftModeMembershipGrows(t *testing.T) {
	c := newEmptyRaftCluster(t)
	c.add("n0")
	c.waitMembers([]string{"n0"}, nil)
	c.put(c.leader(), "a", "1")
	c.add("n1")
	c.add("n2")
	c.waitVoters(3)
	rev := c.put("n2", "b", "2")
	c.converge(rev, map[string]string{"a": "1", "b": "2"})

	deadline := time.Now().Add(5 * time.Second)
	for {
		rec, err := readRaftCluster(context.Background(), c.store)
		if err == nil && rec != nil && len(rec.Members) == 3 && !slices.ContainsFunc(rec.Members, func(m raftClusterMember) bool { return !m.Voter }) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cluster record: %+v %v", rec, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestRaftModeRemovesGoneMemberAndTakesItBack: a voter gone longer than
// raftMemberTimeout is removed while more than minAutoVoters remain, and
// joins again, from its own log, when it comes back.
func TestRaftModeRemovesGoneMemberAndTakesItBack(t *testing.T) {
	old := raftMemberTimeout
	raftMemberTimeout = time.Second
	t.Cleanup(func() { raftMemberTimeout = old })
	c := newRaftCluster(t, 4)

	var gone string
	for id := range c.nodes {
		if id != c.leader() {
			gone = id
			break
		}
	}
	c.close(gone)
	var rest []string
	for id := range c.nodes {
		rest = append(rest, id)
	}
	c.waitMembers(rest, nil)
	rev := c.put(c.leader(), "while-gone", "x")

	c.open(gone)
	c.waitVoters(4)
	c.converge(rev, map[string]string{"while-gone": "x"})

	// Never below three voters.
	for _, id := range rest[:2] {
		if id == c.leader() {
			continue
		}
		c.close(id)
		break
	}
	time.Sleep(3 * raftMemberTimeout)
	if got := len(c.nodes[c.leader()].raft.node.Membership().Voters); got != 3 {
		t.Fatalf("%d voters after losing one of four, want 3", got)
	}
}

// TestRaftModeWipedMemberRejoins: a member that comes back without its
// data is removed and added back empty, and catches up.
func TestRaftModeWipedMemberRejoins(t *testing.T) {
	c := newRaftCluster(t, 3)
	rev := c.put(c.leader(), "a", "1")
	var wiped string
	for id := range c.nodes {
		if id != c.leader() {
			wiped = id
			break
		}
	}
	oldID := c.nodes[wiped].raft.id
	c.close(wiped)
	c.dirs[wiped] = t.TempDir()
	c.open(wiped)
	if c.nodes[wiped].raft.id == oldID {
		t.Fatal("a wiped node kept its Raft ID")
	}
	c.waitVoters(3)
	c.converge(rev, map[string]string{"a": "1"})
	rev = c.put(wiped, "b", "2")
	c.converge(rev, map[string]string{"a": "1", "b": "2"})
}

// TestConsensusModesKeepToTheirStores: neither mode opens a store the
// other one writes.
func TestConsensusModesKeepToTheirStores(t *testing.T) {
	c := newRaftCluster(t, 1)
	_, err := Open(Config{ObjectStore: c.store.Mem, DataDir: t.TempDir(), Logger: NoopLogger})
	if err == nil || !strings.Contains(err.Error(), "Raft mode cluster") {
		t.Fatalf("lock mode opened a Raft mode store: %v", err)
	}

	lockStore := object.NewMem()
	if err := lockStore.Put(context.Background(), election.LockKey, strings.NewReader("{}")); err != nil {
		t.Fatal(err)
	}
	_, err = Open(Config{Consensus: ConsensusRaft, ObjectStore: lockStore, NodeID: "x", PeerListenAddr: freeAddrLocal(t), DataDir: t.TempDir(), Logger: NoopLogger})
	if err == nil || !strings.Contains(err.Error(), "lock mode cluster") {
		t.Fatalf("Raft mode opened a lock mode store: %v", err)
	}
}

func TestNextRaftMembership(t *testing.T) {
	now := time.Now()
	start := now.Add(-time.Hour)
	mem := func(voters, learners []uint64) raftnode.Membership {
		var m raftnode.Membership
		for _, id := range voters {
			m.Voters = append(m.Voters, raftnode.Member{ID: id, Name: fmt.Sprint(id)})
		}
		for _, id := range learners {
			m.Learners = append(m.Learners, raftnode.Member{ID: id, Name: fmt.Sprint(id)})
		}
		return m
	}
	seen := func(ids ...uint64) map[uint64]time.Time {
		out := map[uint64]time.Time{}
		for _, id := range ids {
			out[id] = now
		}
		return out
	}
	for _, tc := range []struct {
		name     string
		cur      raftnode.Membership
		match    map[uint64]uint64
		seen     map[uint64]time.Time
		caughtUp uint64
		want     string
	}{
		{"caught-up learner promoted", mem([]uint64{1}, []uint64{2}), map[uint64]uint64{2: 10}, seen(1, 2), 10, "promote 2 to voter"},
		{"behind learner waits", mem([]uint64{1}, []uint64{2}), map[uint64]uint64{2: 9}, seen(1, 2), 10, ""},
		{"no promotion before a sample", mem([]uint64{1}, []uint64{2}), map[uint64]uint64{2: 10}, seen(1, 2), 0, ""},
		{"voter cap", mem([]uint64{1, 2, 3, 4, 5}, []uint64{6}), map[uint64]uint64{6: 10}, seen(1, 2, 3, 4, 5, 6), 10, ""},
		{"gone learner removed", mem([]uint64{1}, []uint64{2}), nil, seen(1), 10, "remove learner 2"},
		{"gone voter removed above three", mem([]uint64{1, 2, 3, 4}, nil), nil, seen(1, 2, 3), 10, "remove voter 4"},
		{"never below three voters", mem([]uint64{1, 2, 3}, nil), nil, seen(1, 2), 10, ""},
		{"the leader is never removed", mem([]uint64{1, 2, 3, 4}, nil), nil, seen(2, 3, 4), 10, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, why := nextRaftMembership(1, tc.cur, tc.match, tc.seen, tc.caughtUp, start, now)
			if why != tc.want {
				t.Fatalf("got %q, want %q", why, tc.want)
			}
		})
	}
	// A member never heard since the leader started counts from then.
	if _, why := nextRaftMembership(1, mem([]uint64{1, 2, 3, 4}, nil), nil, seen(1, 2, 3), 0, now.Add(-time.Second), now); why != "" {
		t.Fatalf("removed a member right after the leader started: %q", why)
	}
}

// TestRaftModeLinearizableReads: a linearizable read on any node sees every
// write acknowledged before it began, compactions included.
func TestRaftModeLinearizableReads(t *testing.T) {
	c := newRaftCluster(t, 3)
	ctx := context.Background()
	lead := c.leader()
	var rev int64
	for i := range 50 {
		v := fmt.Sprint(i)
		rev = c.put(lead, "k", v)
		for id, n := range c.nodes {
			kv, err := n.LinearizableGet(ctx, "k")
			if err != nil || kv == nil || string(kv.Value) != v {
				t.Fatalf("%s read %+v (%v) after write %s", id, kv, err, v)
			}
			if r, err := n.LinearizableRevision(ctx); err != nil || r < rev {
				t.Fatalf("%s at revision %d (%v) after write at %d", id, r, err, rev)
			}
		}
	}
	if err := c.nodes[lead].Compact(ctx, rev-1); err != nil {
		t.Fatal(err)
	}
	for id, n := range c.nodes {
		if _, err := n.LinearizableGet(ctx, "k", WithRevision(rev-10)); !errors.Is(err, ErrCompacted) {
			t.Fatalf("%s read below a compaction: %v", id, err)
		}
	}
}

// TestRaftModeCutOffNodeRefusesLinearizableReads: a node without a
// majority, leader or not, serves serializable reads only.
func TestRaftModeCutOffNodeRefusesLinearizableReads(t *testing.T) {
	c := newRaftCluster(t, 3)
	lead := c.leader()
	c.put(lead, "a", "1")
	for id := range c.addrs {
		if id != lead {
			c.close(id)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.nodes[lead].LinearizableGet(ctx, "a"); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("a cut-off leader's linearizable read: %v", err)
	}
	if kv, err := c.nodes[lead].Get("a"); err != nil || kv == nil {
		t.Fatalf("serializable read: %+v %v", kv, err)
	}
}

// TestRaftModeLeaseRenewals: renewals go to the leader from any node, and a
// new leader counts every lease as renewed an election timeout after it
// took over.
func TestRaftModeLeaseRenewals(t *testing.T) {
	c := newRaftCluster(t, 3)
	ctx := context.Background()
	lead := c.leader()
	var followers []string
	for id := range c.nodes {
		if id != lead {
			followers = append(followers, id)
		}
	}
	before := time.Now()
	if err := c.nodes[followers[0]].RenewLease(ctx, 7, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	at, err := c.nodes[followers[1]].LeaseRenewedAt(ctx, []int64{7})
	if err != nil || at[0].Before(before.Add(-100*time.Millisecond)) {
		t.Fatalf("renewal time %v (%v), renewed after %v", at, err, before)
	}

	closed := time.Now()
	c.close(lead)
	newLead := c.leader()
	at, err = c.nodes[newLead].LeaseRenewedAt(ctx, []int64{7, 8})
	if err != nil {
		t.Fatal(err)
	}
	for i, a := range at {
		if !a.After(closed.Add(time.Second)) {
			t.Fatalf("lease %d renewed at %v after a leader change, want after the old leader closed (%v) plus an election timeout", i, a, closed)
		}
	}
}

// fastObjectStore makes uploads and checkpoints frequent.
func fastObjectStore(cfg *Config) {
	cfg.SegmentMaxAge = 50 * time.Millisecond
	cfg.CheckpointInterval = 200 * time.Millisecond
}

// waitCovered waits until object storage holds every entry through what
// node id applied.
func (c *raftCluster) waitCovered(id string) int64 {
	c.t.Helper()
	n := c.nodes[id]
	want := n.db.Load().LastSequence()
	deadline := time.Now().Add(15 * time.Second)
	for {
		got, err := n.raftCovered(context.Background())
		if err == nil && got >= want {
			return got
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("object storage covers %d (%v), want %d", got, err, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// restoreFromObjectStore rebuilds the cluster's state from object storage
// alone: the manifest's checkpoint and the WAL after it, reaching at least
// seq. The cluster keeps checkpointing, and GC after a newer checkpoint may
// delete segments an attempt still needs: it starts over.
func (c *raftCluster) restoreFromObjectStore(seq int64) *istore.Store {
	c.t.Helper()
	ctx := context.Background()
	cp := checkpoint.New(nil)
	deadline := time.Now().Add(10 * time.Second)
	for {
		m, err := cp.ReadManifest(ctx, c.store)
		if err != nil {
			c.t.Fatal(err)
		}
		dir := filepath.Join(c.t.TempDir(), "db")
		var from int64
		if m != nil {
			if _, _, err := cp.Restore(ctx, c.store, m.CheckpointKey, dir); err != nil {
				c.t.Fatal(err)
			}
			from = m.LastSequence
		}
		db, err := istore.Open(dir, NoopLogger)
		if err != nil {
			c.t.Fatal(err)
		}
		got, err := replayRaftWAL(ctx, c.store, db, from, math.MaxInt64)
		if err == nil && got >= seq {
			c.t.Cleanup(func() { _ = db.Close() })
			return db
		}
		_ = db.Close()
		if time.Now().After(deadline) {
			c.t.Fatalf("object storage rebuilds through seq %d (%v), want %d", got, err, seq)
		}
	}
}

func sameState(t *testing.T, got *istore.Store, want *Node) {
	t.Helper()
	if got.CurrentRevision() != want.CurrentRevision() || got.LastSequence() != want.db.Load().LastSequence() {
		t.Fatalf("restored at rev %d seq %d, cluster at rev %d seq %d", got.CurrentRevision(), got.LastSequence(), want.CurrentRevision(), want.db.Load().LastSequence())
	}
	kvs, err := want.List("")
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range kvs {
		r, err := got.Get(kv.Key)
		if err != nil || r == nil || string(r.Value) != string(kv.Value) || r.Revision != kv.Revision {
			t.Fatalf("restored %s = %+v (%v), cluster has %q at %d", kv.Key, r, err, kv.Value, kv.Revision)
		}
	}
}

// TestRaftModeObjectStoreHoldsTheCluster: the leader's checkpoints and WAL
// segments rebuild the cluster's state, and GC keeps only what the latest
// checkpoint needs.
func TestRaftModeObjectStoreHoldsTheCluster(t *testing.T) {
	c := newRaftCluster(t, 3, fastObjectStore)
	lead := c.leader()
	for i := range 200 {
		c.put(lead, fmt.Sprintf("k%03d", i%50), fmt.Sprint(i))
		if i%40 == 0 {
			time.Sleep(250 * time.Millisecond) // let checkpoints and GC run
		}
	}
	sameState(t, c.restoreFromObjectStore(c.waitCovered(lead)), c.nodes[lead])

	ctx := context.Background()
	m, err := checkpoint.New(nil).ReadManifest(ctx, c.store)
	if err != nil || m == nil || m.RaftIndex == 0 {
		t.Fatalf("manifest %+v %v", m, err)
	}
	segs, _, _ := raftWALSegments(ctx, c.store)
	for _, s := range segs {
		if s[1] <= m.LastSequence-int64(1000) {
			t.Fatalf("segment %v far below the manifest at %d survived GC", s, m.LastSequence)
		}
	}
	// Every node compacted its log to the checkpoint.
	deadline := time.Now().Add(10 * time.Second)
	for id, n := range c.nodes {
		for {
			if idx, _, _ := n.raft.node.Snapshot(); idx > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s never compacted its Raft log", id)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// TestRaftModeSurvivesObjectStoreOutage: with object storage down, writes
// and linearizable reads go on; once it is back, uploads catch up.
func TestRaftModeSurvivesObjectStoreOutage(t *testing.T) {
	c := newRaftCluster(t, 3, fastObjectStore)
	lead := c.leader()
	c.put(lead, "before", "1")
	c.store.down.Store(true)
	deadline := time.Now().Add(3 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		for id := range c.nodes {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := c.nodes[id].Put(ctx, fmt.Sprintf("during-%s-%d", id, i), []byte("x"), 0)
			if err == nil {
				_, err = c.nodes[id].LinearizableGet(ctx, "before")
			}
			cancel()
			if err != nil {
				t.Fatalf("with object storage down, %s: %v", id, err)
			}
		}
	}
	c.store.down.Store(false)
	sameState(t, c.restoreFromObjectStore(c.waitCovered(lead)), c.nodes[lead])
}

// TestRaftModeLaggingNodeRestoresCheckpoint: a node behind the compacted
// Raft log, or back without its data, catches up from a checkpoint.
func TestRaftModeLaggingNodeRestoresCheckpoint(t *testing.T) {
	c := newRaftCluster(t, 3, fastObjectStore)
	lead := c.leader()
	var behind, wiped string
	for id := range c.nodes {
		switch {
		case id == lead:
		case behind == "":
			behind = id
		default:
			wiped = id
		}
	}
	c.put(lead, "a", "1")
	c.close(behind)
	want := map[string]string{"a": "1"}
	var rev int64
	for i := range 100 {
		k := fmt.Sprint("k", i)
		rev = c.put(lead, k, k)
		want[k] = k
	}
	// Wait until the leader compacted past what the closed node holds.
	deadline := time.Now().Add(10 * time.Second)
	for {
		if idx, _, _ := c.nodes[lead].raft.node.Snapshot(); idx > c.nodes[lead].raft.node.Applied()-5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the leader never compacted its log")
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.open(behind)
	c.converge(rev, want)

	c.close(wiped)
	c.dirs[wiped] = t.TempDir()
	c.open(wiped)
	c.waitVoters(3)
	rev = c.put(lead, "z", "z")
	want["z"] = "z"
	c.converge(rev, want)
}
