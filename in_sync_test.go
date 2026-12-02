package t4

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/t4db/t4/internal/election"
	"github.com/t4db/t4/internal/metrics"
	"github.com/t4db/t4/pkg/object"
)

// waitInSync waits until the lock lists exactly want.
func waitInSync(t *testing.T, store object.Store, want []string, timeout time.Duration) {
	t.Helper()
	lock := election.NewLock(store, "observer", "")
	deadline := time.Now().Add(timeout)
	for {
		rec, err := lock.Read(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if rec != nil && slices.Equal(rec.InSync, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lock lists %v, want %v", rec.InSync, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestLockListsFollowersInSync: the leader lists its caught-up followers in
// the lock and counts on their promises; when one goes away it unlists it,
// after which it serves linearizable reads again.
func TestLockListsFollowersInSync(t *testing.T) {
	nodes, _, store := openCountedCluster(t)
	leader := settleCluster(t, nodes)
	var followers []*Node
	var ids []string
	for _, n := range nodes {
		if n != leader {
			followers = append(followers, n)
			ids = append(ids, n.cfg.NodeID)
		}
	}
	slices.Sort(ids)
	waitInSync(t, store, ids, 10*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := leader.LinearizableGet(ctx, "/settle"); err != nil {
		t.Fatalf("read with every follower promising: %v", err)
	}

	gone := followers[0]
	if err := gone.Close(); err != nil {
		t.Fatal(err)
	}
	stayed := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return id == gone.cfg.NodeID })
	waitInSync(t, store, stayed, evictAfter+5*time.Second)
	if _, err := leader.LinearizableGet(ctx, "/settle"); err != nil {
		t.Fatalf("read after the follower was unlisted: %v", err)
	}
	if _, err := leader.Put(ctx, "/after", []byte("v"), 0); err != nil {
		t.Fatalf("write after the follower was unlisted: %v", err)
	}
}

// TestNoInSyncWithoutFollowerWaits: in wait mode none nothing fences a
// listed follower from lacking acknowledged writes, so nobody is listed.
func TestNoInSyncWithoutFollowerWaits(t *testing.T) {
	store := object.NewMem()
	nodes := make([]*Node, 2)
	for i := range nodes {
		addr := freeAddrLocal(t)
		n, err := Open(Config{
			DataDir:           t.TempDir(),
			ObjectStore:       store,
			NodeID:            fmt.Sprintf("none-node-%d", i),
			PeerListenAddr:    addr,
			AdvertisePeerAddr: addr,
			FollowerWaitMode:  FollowerWaitNone,
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
		t.Cleanup(func() { _ = n.Close() })
	}
	leader := settleCluster(t, nodes)
	time.Sleep(4 * heartbeatInterval)
	rec, err := election.NewLock(store, "observer", "").Read(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.InSync) != 0 {
		t.Fatalf("wait mode none listed %v", rec.InSync)
	}
	if p := leader.inSync.Load(); p != nil {
		t.Fatalf("wait mode none counts promises of %v", p.IDs())
	}
}

// unlistFails fails every lock write that leaves out keep while armed, as
// object storage failing just when the leader tries to unlist a follower.
type unlistFails struct {
	object.ConditionalStore
	keep  atomic.Pointer[string]
	fails atomic.Int64
}

func (s *unlistFails) PutIfMatch(ctx context.Context, key string, r io.Reader, etag string) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if keep := s.keep.Load(); keep != nil && key == election.LockKey {
		var rec election.LockRecord
		if err := json.Unmarshal(b, &rec); err == nil && !slices.Contains(rec.InSync, *keep) {
			s.fails.Add(1)
			return errors.New("injected: object storage unavailable")
		}
	}
	return s.ConditionalStore.PutIfMatch(ctx, key, bytes.NewReader(b), etag)
}

// TestNoReadPastAListedFollowersPromise: while a follower is listed, the
// leader serves no linearizable read once that follower's promise has run
// out, though its lock lease still holds: the follower may take over then.
func TestNoReadPastAListedFollowersPromise(t *testing.T) {
	store := &unlistFails{ConditionalStore: object.NewMem()}
	nodes := make([]*Node, 2)
	for i := range nodes {
		addr := freeAddrLocal(t)
		n, err := Open(Config{
			DataDir:           t.TempDir(),
			ObjectStore:       store,
			NodeID:            fmt.Sprintf("promise-node-%d", i),
			PeerListenAddr:    addr,
			AdvertisePeerAddr: addr,
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
		t.Cleanup(func() { _ = n.Close() })
	}
	leader := settleCluster(t, nodes)
	follower := nodes[0]
	if follower == leader {
		follower = nodes[1]
	}
	id := follower.cfg.NodeID
	waitInSync(t, store, []string{id}, 10*time.Second)

	store.keep.Store(&id)
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	srv := leader.leasePeers.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	refused := false
	for deadline := time.Now().Add(evictAfter + time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		ranOut := time.Now().After(srv.Promised(id).Add(promiseTTL))
		_, err := leader.LinearizableGet(ctx, "/settle")
		if ranOut && err == nil {
			t.Fatal("leader served a read after a listed follower's promise ran out")
		}
		if err != nil && strings.Contains(err.Error(), "stopped promising") {
			refused = true
		}
	}
	if !refused {
		t.Fatal("no read was refused for a promise; the test did not exercise it")
	}
	if store.fails.Load() == 0 {
		t.Fatal("the leader never tried to unlist the follower")
	}
}

// TestListedFollowerTakesOverFast: when the leader dies (here: it loses its
// followers and object storage at once), a listed follower takes over about
// takeoverAfter after it last heard it, not knownTakeoverDelay, and holds
// every write the leader acknowledged. With a shorter HeartbeatInterval it
// takes over sooner than the default interval allows at all.
func TestListedFollowerTakesOverFast(t *testing.T) {
	for _, hb := range []time.Duration{heartbeatInterval, 100 * time.Millisecond} {
		t.Run(hb.String(), func(t *testing.T) { testListedFollowerTakesOverFast(t, hb) })
	}
}

func testListedFollowerTakesOverFast(t *testing.T, hb time.Duration) {
	shared := object.NewMem()
	nodes := make([]*Node, 3)
	stores := make([]*downStore, 3)
	proxies := make([]*stallingProxy, 3)
	for i := range nodes {
		listen := freeAddrLocal(t)
		proxies[i] = newStallingProxy(t, listen)
		stores[i] = &downStore{Mem: shared}
		n, err := Open(Config{
			DataDir:           t.TempDir(),
			ObjectStore:       stores[i],
			NodeID:            fmt.Sprintf("fast-node-%d", i),
			PeerListenAddr:    listen,
			AdvertisePeerAddr: proxies[i].Addr(),
			HeartbeatInterval: hb,
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
		t.Cleanup(func() { _ = n.Close() })
	}
	leader := settleCluster(t, nodes)
	var ids []string
	idx := 0
	for i, n := range nodes {
		if n == leader {
			idx = i
		} else {
			ids = append(ids, n.cfg.NodeID)
		}
	}
	slices.Sort(ids)
	waitInSync(t, shared, ids, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rev, err := leader.Put(ctx, "/last", []byte("acked"), 0)
	if err != nil {
		t.Fatal(err)
	}

	failovers := failoverCount(t)
	proxies[idx].stall()
	stores[idx].down.Store(true)
	start := time.Now()
	var next *Node
	for next == nil {
		if time.Since(start) > knownTakeoverDelay {
			t.Fatalf("no takeover within knownTakeoverDelay (%v)", knownTakeoverDelay)
		}
		for i, n := range nodes {
			if i != idx && n.IsLeader() {
				next = n
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	took := time.Since(start)
	t.Logf("%s took over %v after the leader died", next.cfg.NodeID, took.Round(time.Millisecond))
	// The follower counts takeoverAfter from the last heartbeat it heard,
	// which arrived up to an interval, plus delivery delay, before the stall.
	if floor := takeoverAfterOf(hb) - 2*hb; took < floor {
		t.Fatalf("took over after %v, before takeoverAfter less the last heartbeat's age (%v)", took, floor)
	}
	if took > takeoverAfterOf(hb)+2*time.Second {
		t.Fatalf("took over after %v, want about takeoverAfter (%v)", took, takeoverAfterOf(hb))
	}
	if defaultFloor := takeoverAfter - 2*heartbeatInterval; hb < heartbeatInterval && took >= defaultFloor {
		t.Fatalf("took over after %v, no sooner than the default interval allows (%v): the follower did not go by the leader's interval", took, defaultFloor)
	}
	if err := next.WaitForRevision(ctx, rev); err != nil {
		t.Fatal(err)
	}
	if kv, err := next.Get("/last"); err != nil || kv == nil || string(kv.Value) != "acked" {
		t.Fatalf("new leader lacks the acknowledged write: %+v %v", kv, err)
	}
	// Observed once becomeLeader returns, which can be after IsLeader.
	deadline := time.Now().Add(5 * time.Second)
	for failoverCount(t) == failovers {
		if time.Now().After(deadline) {
			t.Fatal("t4_failover_duration_seconds not observed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func failoverCount(t *testing.T) uint64 {
	t.Helper()
	families, err := metrics.Gatherer().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() == "t4_failover_duration_seconds" {
			return f.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	return 0
}

// downStore is one node's view of a shared store; while down it fails every
// call, as if that node lost object storage.
type downStore struct {
	*object.Mem
	down atomic.Bool
}

var errDown = errors.New("object store unreachable")

func (s *downStore) Put(ctx context.Context, key string, r io.Reader) error {
	if s.down.Load() {
		return errDown
	}
	return s.Mem.Put(ctx, key, r)
}

func (s *downStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.down.Load() {
		return nil, errDown
	}
	return s.Mem.Get(ctx, key)
}

func (s *downStore) Delete(ctx context.Context, key string) error {
	if s.down.Load() {
		return errDown
	}
	return s.Mem.Delete(ctx, key)
}

func (s *downStore) DeleteMany(ctx context.Context, keys []string) error {
	if s.down.Load() {
		return errDown
	}
	return s.Mem.DeleteMany(ctx, keys)
}

func (s *downStore) List(ctx context.Context, prefix string) ([]string, error) {
	if s.down.Load() {
		return nil, errDown
	}
	return s.Mem.List(ctx, prefix)
}

func (s *downStore) GetETag(ctx context.Context, key string) (*object.GetWithETag, error) {
	if s.down.Load() {
		return nil, errDown
	}
	return s.Mem.GetETag(ctx, key)
}

func (s *downStore) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	if s.down.Load() {
		return errDown
	}
	return s.Mem.PutIfAbsent(ctx, key, r)
}

func (s *downStore) PutIfMatch(ctx context.Context, key string, r io.Reader, etag string) error {
	if s.down.Load() {
		return errDown
	}
	return s.Mem.PutIfMatch(ctx, key, r, etag)
}

// TestLiveLeaderKeepsPriority: a leader that loses its follower but reaches
// object storage unlists it before the follower's takeoverAfter, so the
// follower's takeover finds itself unlisted and fails.
func TestLiveLeaderKeepsPriority(t *testing.T) {
	shared := object.NewMem()
	nodes := make([]*Node, 2)
	proxies := make([]*stallingProxy, 2)
	for i := range nodes {
		listen := freeAddrLocal(t)
		proxies[i] = newStallingProxy(t, listen)
		n, err := Open(Config{
			DataDir:           t.TempDir(),
			ObjectStore:       shared,
			NodeID:            fmt.Sprintf("prio-node-%d", i),
			PeerListenAddr:    listen,
			AdvertisePeerAddr: proxies[i].Addr(),
		})
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = n
		t.Cleanup(func() { _ = n.Close() })
	}
	leader := settleCluster(t, nodes)
	idx, follower := 0, nodes[1]
	if leader == nodes[1] {
		idx, follower = 1, nodes[0]
	}
	waitInSync(t, shared, []string{follower.cfg.NodeID}, 10*time.Second)

	proxies[idx].stall()
	waitInSync(t, shared, nil, takeoverAfter)
	// Past the follower's first takeover attempts, short of the 7 s rule
	// for known followers, which a renewing leader holds off anyway.
	time.Sleep(3 * time.Second)
	if follower.IsLeader() || !leader.IsLeader() {
		t.Fatalf("a follower cut off from a live leader took over (leader=%v follower=%v)", leader.IsLeader(), follower.IsLeader())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := leader.LinearizableGet(ctx, "/settle"); err != nil {
		t.Fatalf("leader without its unlisted follower: %v", err)
	}
}
