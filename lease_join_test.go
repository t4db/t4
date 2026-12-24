package t4

import (
	"fmt"
	"testing"
	"time"

	"github.com/t4db/t4/pkg/object"
)

// TestLeaseHoldsWhileFollowerJoins: a leader in slow mode keeps its lease
// while a new follower connects and before it sends its first heartbeat
// (#493). The joining node cannot take over before the lock's ValidUntil, so
// it is no reason to cut the lease back to fastTTL from a renewal that may be
// long past.
func TestLeaseHoldsWhileFollowerJoins(t *testing.T) {
	shared := object.NewMem()
	open := func(i int) *Node {
		addr := freeAddrLocal(t)
		n, err := Open(Config{
			DataDir:             t.TempDir(),
			ObjectStore:         shared,
			NodeID:              fmt.Sprintf("node-%d", i),
			PeerListenAddr:      addr,
			AdvertisePeerAddr:   addr,
			LeaderWatchInterval: 6 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Close() })
		return n
	}
	nodes := []*Node{open(0), open(1)}
	leader := waitForLeaderNodeLocal(t, nodes, 10*time.Second)

	// Wait for a slow renewal more than fastTTL-leaseSafetyMargin old, so
	// that falling back to fastTTL would end the lease at once.
	deadline := time.Now().Add(30 * time.Second)
	for {
		g := leader.lease.Load()
		if g != nil && g.slow && time.Since(g.start) > fastTTL-leaseSafetyMargin+500*time.Millisecond {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("leader never held a slow lease old enough")
		}
		time.Sleep(50 * time.Millisecond)
	}

	done := make(chan struct{})
	go func() { defer close(done); open(2) }()
	stop := time.After(3 * time.Second)
	for {
		select {
		case <-stop:
			<-done
			return
		default:
		}
		if err := leader.checkLease(); err != nil {
			t.Fatalf("leader lost its lease while a follower joined: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}
