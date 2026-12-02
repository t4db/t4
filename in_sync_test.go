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
	if ids := leader.inSync.Load(); ids != nil {
		t.Fatalf("wait mode none counts promises of %v", *ids)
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
