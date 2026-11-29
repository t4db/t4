package t4

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/t4db/t4/pkg/object"
)

// TestClusterMembership: nodes join as learners and become voters, a node
// gone for memberTimeout is removed and rejoins on restart, every node holds
// the same record, and the record survives failover.
func TestClusterMembership(t *testing.T) {
	oldTick, oldTimeout := membershipTick, memberTimeout
	membershipTick, memberTimeout = 50*time.Millisecond, 2*time.Second
	t.Cleanup(func() { membershipTick, memberTimeout = oldTick, oldTimeout })

	store := object.NewMem()
	// Dirs first: cleanups run last-in first-out, and Windows cannot remove
	// a dir whose files the nodes still hold open.
	dirs := make([]string, 4)
	addrs := make([]string, 4)
	for i := range dirs {
		dirs[i], addrs[i] = t.TempDir(), freeAddrLocal(t)
	}
	nodes := make([]*Node, 4)
	open := func(i int) {
		t.Helper()
		n, err := Open(Config{
			DataDir:            dirs[i],
			ObjectStore:        store,
			NodeID:             fmt.Sprintf("m%d", i),
			PeerListenAddr:     addrs[i],
			FollowerMaxRetries: 2,
		})
		if err != nil {
			t.Fatalf("open m%d: %v", i, err)
		}
		nodes[i] = n
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close()
			}
		}
	})
	ids := func(ms []Member) []string {
		var out []string
		for _, m := range ms {
			out = append(out, m.ID)
		}
		slices.Sort(out)
		return out
	}
	// waitVoters waits until every open node reports exactly these voters
	// and no learners.
	waitVoters := func(want ...string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for {
			ok := true
			var last Membership
			for _, n := range nodes {
				if n == nil {
					continue
				}
				m, err := n.Members()
				if err != nil || !slices.Equal(ids(m.Voters), want) || len(m.Learners) > 0 {
					ok, last = false, m
					break
				}
			}
			if ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("voters never became %v; last %+v", want, last)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	for i := range 3 {
		open(i)
	}
	waitVoters("m0", "m1", "m2")
	if m, _ := nodes[1].Members(); m.Voters[slices.IndexFunc(m.Voters, func(m Member) bool { return m.ID == "m1" })].Addr != addrs[1] {
		t.Fatalf("m1 recorded with address %+v, want %s", m.Voters, addrs[1])
	}

	open(3)
	waitVoters("m0", "m1", "m2", "m3")

	// A follower gone for memberTimeout is removed, and rejoins on restart.
	f := 3
	if nodes[3].IsLeader() {
		f = 2
	}
	_ = nodes[f].Close()
	nodes[f] = nil
	rest := slices.DeleteFunc([]string{"m0", "m1", "m2", "m3"}, func(id string) bool { return id == fmt.Sprintf("m%d", f) })
	waitVoters(rest...)
	open(f)
	waitVoters("m0", "m1", "m2", "m3")

	// The record survives failover; the old leader is then removed.
	var li int
	for i, n := range nodes {
		if n.IsLeader() {
			li = i
		}
	}
	_ = nodes[li].Close()
	nodes[li] = nil
	nl := waitForLeaderNodeLocal(t, slices.DeleteFunc(slices.Clone(nodes), func(n *Node) bool { return n == nil }), 30*time.Second)
	if m, err := nl.Members(); err != nil || len(m.Voters) != 4 {
		t.Fatalf("new leader's membership %+v (%v), want the four voters it inherited", m, err)
	}
	rest = slices.DeleteFunc([]string{"m0", "m1", "m2", "m3"}, func(id string) bool { return id == fmt.Sprintf("m%d", li) })
	waitVoters(rest...)
}
