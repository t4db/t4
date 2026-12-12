package t4

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/t4db/t4/internal/election"
	"github.com/t4db/t4/internal/testutil"
	"github.com/t4db/t4/pkg/object"
)

// TestWipedNodeWillNotLeadBehindTheFence: a leader whose data directory is
// replaced, or whose crash lost WAL segments, restarts and finds its own
// leader lock. Its local state is behind the fence that lock records, so the
// writes it acknowledged live only in its followers' WALs. It must not
// reclaim the lock: leading from there would serve reads without those
// writes and make the followers holding them discard their logs to follow it
// (#484). With no peer to take over, Open fails rather than serve.
func TestWipedNodeWillNotLeadBehindTheFence(t *testing.T) {
	store := object.NewMem()
	ctx := context.Background()

	// The lock a leader left behind, fencing writes through sequence 84.
	held := election.Fence{Rev: 84, Seq: 84, Term: 2}
	if _, won, err := election.NewLock(store, "node-a", "127.0.0.1:1").
		TryAcquire(ctx, 1, held); err != nil || !won {
		t.Fatalf("seed the leader lock: won=%v err=%v", won, err)
	}

	defer func(d time.Duration) { fencedLeaderWait = d }(fencedLeaderWait)
	fencedLeaderWait = 500 * time.Millisecond

	addr := testutil.FreeAddr(t)
	n, err := Open(Config{
		NodeID:            "node-a",
		DataDir:           t.TempDir(), // empty: the replaced disk
		ObjectStore:       store,
		PeerListenAddr:    addr,
		AdvertisePeerAddr: addr,
	})
	if err == nil {
		_ = n.Close()
		t.Fatal("node started with an empty data directory behind the lock's fence")
	}
	// An operator has to be able to tell this apart from a flaky object store.
	if !strings.Contains(err.Error(), "fence") {
		t.Errorf("error should name the fence, got %q", err.Error())
	}

	// Above all: the lock must still fence out this node, so that a follower
	// holding sequence 84 can still take over.
	rec, rerr := election.NewLock(store, "probe", "").Read(ctx)
	if rerr != nil || rec == nil {
		t.Fatalf("read lock back: rec=%v err=%v", rec, rerr)
	}
	if rec.Term != 2 || rec.CommittedSeq != held.Seq || rec.CommittedTerm != held.Term {
		t.Errorf("lock was rewritten: term=%d seq=%d entryTerm=%d, want term=2 seq=84 entryTerm=2",
			rec.Term, rec.CommittedSeq, rec.CommittedTerm)
	}
	if rec.Blocks(election.Fence{Rev: 84, Seq: 84, Term: 2}) {
		t.Error("lock must not fence out a node that holds sequence 84")
	}
}

// TestWipedNodeFollowsTheNodeThatTakesOver is the other half: while the wiped
// node waits, a peer that does hold the acknowledged writes takes the lock.
// The wiped node must then start as that node's follower and catch up from
// its stream, rather than failing (#484).
func TestWipedNodeFollowsTheNodeThatTakesOver(t *testing.T) {
	store := object.NewMem()
	ctx := context.Background()

	held := election.Fence{Rev: 84, Seq: 84, Term: 2}
	if _, won, err := election.NewLock(store, "node-a", "127.0.0.1:1").
		TryAcquire(ctx, 1, held); err != nil || !won {
		t.Fatalf("seed the leader lock: won=%v err=%v", won, err)
	}

	defer func(d time.Duration) { fencedLeaderWait = d }(fencedLeaderWait)
	fencedLeaderWait = 20 * time.Second

	type result struct {
		n   *Node
		err error
	}
	done := make(chan result, 1)
	addr := testutil.FreeAddr(t)
	go func() {
		n, err := Open(Config{
			NodeID:            "node-a",
			DataDir:           t.TempDir(),
			ObjectStore:       store,
			PeerListenAddr:    addr,
			AdvertisePeerAddr: addr,
		})
		done <- result{n, err}
	}()

	// node-b holds sequence 84, so the fence lets it take over.
	time.Sleep(300 * time.Millisecond)
	if _, won, err := election.NewLock(store, "node-b", "127.0.0.1:2").
		TakeOver(ctx, 2, held, nil); err != nil || !won {
		t.Fatalf("node-b takeover: won=%v err=%v", won, err)
	}

	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("Open after a peer took over: %v", got.err)
		}
		defer func() { _ = got.n.Close() }()
		if role := got.n.loadRole(); role != roleFollower {
			t.Errorf("role=%v, want roleFollower", role)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Open did not return after a peer took the lock")
	}
}
