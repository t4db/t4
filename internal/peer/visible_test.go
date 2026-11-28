package peer_test

import (
	"testing"
	"time"

	"github.com/t4db/t4/internal/peer"
	"github.com/t4db/t4/internal/wal"
)

// preVisibleLeader serves like a leader that predates Visible declarations:
// it ignores the follower's request for them.
type preVisibleLeader struct{ *peer.Server }

func (o preVisibleLeader) Follow(req *peer.FollowRequest, stream peer.WalStream_FollowServer) error {
	req.Visible = false
	return o.Server.Follow(req, stream)
}

// followVisible follows srv at addr asking for Visible declarations, and
// reports what the client hands to the follower.
func followVisible(t *testing.T, addr string) (applied chan wal.Entry, visible chan int64) {
	t.Helper()
	cli := peer.NewClient(addr, "follower-1", 3, nil, nil, nil)
	applied, visible = make(chan wal.Entry, 8), make(chan int64, 8)
	cli.SetVisibleFn(func(seq int64) error { visible <- seq; return nil })
	go func() {
		_ = cli.Follow(t.Context(), 1, noopWAL, func(entries []wal.Entry) error {
			for _, e := range entries {
				applied <- e
			}
			return nil
		})
	}()
	time.Sleep(100 * time.Millisecond)
	return applied, visible
}

// A follower asking for Visible declarations applies nothing on Commit;
// it learns what is committed from the declarations (#442).
func TestFollowerAppliesOnVisible(t *testing.T) {
	srv := peer.NewServer(1000, 0, nil)
	srv.SetStartRev(1, 0)
	applied, visible := followVisible(t, startServer(t, srv))
	select {
	case v := <-visible:
		if v != 0 {
			t.Fatalf("first declaration %d, want 0", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no Visible declaration first on the stream")
	}
	srv.Broadcast(makeEntry(1))
	srv.BroadcastCommit(1, 1)
	select {
	case e := <-applied:
		t.Fatalf("entry %d applied on Commit", e.Revision)
	case <-time.After(200 * time.Millisecond):
	}
	srv.BroadcastVisible(1)
	select {
	case v := <-visible:
		if v != 1 {
			t.Fatalf("declared %d, want 1", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Visible declaration not delivered")
	}
}

// With a leader that never declares, the follower applies on Commit as
// before: a rolling upgrade may run new followers under an old leader.
func TestFollowerOfOldLeaderAppliesOnCommit(t *testing.T) {
	srv := peer.NewServer(1000, 0, nil)
	applied, visible := followVisible(t, startServer(t, preVisibleLeader{srv}))
	srv.Broadcast(makeEntry(1))
	srv.BroadcastCommit(1, 1)
	select {
	case e := <-applied:
		if e.Revision != 1 {
			t.Fatalf("applied %d", e.Revision)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("follower of an old leader did not apply on Commit")
	}
	select {
	case v := <-visible:
		t.Fatalf("declaration %d from a leader that sends none", v)
	default:
	}
}
