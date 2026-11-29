package t4

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/t4db/t4/pkg/object"
)

// memberCluster opens nodes m0..m<size-1> on one object store, each keeping
// its data dir and address across restarts.
type memberCluster struct {
	t     *testing.T
	store object.Store
	mode  FollowerWaitMode
	dirs  []string
	addrs []string
	nodes []*Node
}

func newMemberCluster(t *testing.T, size int, mode FollowerWaitMode) *memberCluster {
	oldTick, oldTimeout := membershipTick, memberTimeout
	membershipTick, memberTimeout = 50*time.Millisecond, 2*time.Second
	t.Cleanup(func() { membershipTick, memberTimeout = oldTick, oldTimeout })
	c := &memberCluster{t: t, store: object.NewMem(), mode: mode, nodes: make([]*Node, size)}
	// Dirs first: cleanups run last-in first-out, and Windows cannot remove
	// a dir whose files the nodes still hold open.
	for range size {
		c.dirs = append(c.dirs, t.TempDir())
		c.addrs = append(c.addrs, freeAddrLocal(t))
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n != nil {
				_ = n.Close()
			}
		}
	})
	return c
}

func (c *memberCluster) open(i int) {
	c.t.Helper()
	n, err := Open(Config{
		DataDir:            c.dirs[i],
		ObjectStore:        c.store,
		NodeID:             fmt.Sprintf("m%d", i),
		PeerListenAddr:     c.addrs[i],
		FollowerMaxRetries: 2,
		FollowerWaitMode:   c.mode,
	})
	if err != nil {
		c.t.Fatalf("open m%d: %v", i, err)
	}
	c.nodes[i] = n
}

func (c *memberCluster) close(i int) {
	_ = c.nodes[i].Close()
	c.nodes[i] = nil
}

func (c *memberCluster) leader() int {
	for i, n := range c.nodes {
		if n != nil && n.IsLeader() {
			return i
		}
	}
	return -1
}

func (c *memberCluster) openNodes() []*Node {
	return slices.DeleteFunc(slices.Clone(c.nodes), func(n *Node) bool { return n == nil })
}

// waitVoters waits until every open node reports exactly these voters and no
// learners.
func (c *memberCluster) waitVoters(want ...string) {
	c.t.Helper()
	ids := func(ms []Member) []string {
		var out []string
		for _, m := range ms {
			out = append(out, m.ID)
		}
		slices.Sort(out)
		return out
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		ok := true
		var last Membership
		for _, n := range c.openNodes() {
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
			c.t.Fatalf("voters never became %v; last %+v", want, last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func without(ids []string, i int) []string {
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return id == fmt.Sprintf("m%d", i) })
}

// TestClusterMembership: nodes join as learners and become voters, a node
// gone for memberTimeout is removed and rejoins on restart, every node holds
// the same record, and the record survives failover.
func TestClusterMembership(t *testing.T) {
	all := []string{"m0", "m1", "m2", "m3"}
	c := newMemberCluster(t, 4, "")
	for i := range 3 {
		c.open(i)
	}
	c.waitVoters(all[:3]...)
	if m, _ := c.nodes[1].Members(); m.Voters[slices.IndexFunc(m.Voters, func(m Member) bool { return m.ID == "m1" })].Addr != c.addrs[1] {
		t.Fatalf("m1 recorded with address %+v, want %s", m.Voters, c.addrs[1])
	}

	c.open(3)
	c.waitVoters(all...)

	// A follower gone for memberTimeout is removed, and rejoins on restart.
	f := 3
	if c.leader() == 3 {
		f = 2
	}
	c.close(f)
	c.waitVoters(without(all, f)...)
	c.open(f)
	c.waitVoters(all...)

	// The record survives failover; the old leader is then removed.
	li := c.leader()
	c.close(li)
	nl := waitForLeaderNodeLocal(t, c.openNodes(), 30*time.Second)
	if m, err := nl.Members(); err != nil || len(m.Voters) != 4 {
		t.Fatalf("new leader's membership %+v (%v), want the four voters it inherited", m, err)
	}
	c.waitVoters(without(all, li)...)
}

// TestMajorityCommit: in majority mode a forming cluster acknowledges as in
// quorum mode; once three voters are recorded, a write waits for a majority
// of them, a non-voter's ACK does not count, and the write commits once a
// voter is back.
func TestMajorityCommit(t *testing.T) {
	c := newMemberCluster(t, 4, FollowerWaitMajority)
	c.open(0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := c.nodes[0].Put(ctx, "/forming", []byte("v"), 0); err != nil {
		t.Fatalf("lone leader of a forming cluster: %v", err)
	}
	c.open(1)
	c.open(2)
	c.waitVoters("m0", "m1", "m2")

	// Both followers gone, and a new node that is not a voter connected: the
	// membership cannot change without a majority, and its ACKs do not count.
	c.close(1)
	c.close(2)
	c.open(3)
	short, cancelShort := context.WithTimeout(t.Context(), time.Second)
	defer cancelShort()
	if _, err := c.nodes[0].Put(short, "/blocked", []byte("v"), 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("write without a voter majority returned %v, want it to wait", err)
	}

	c.open(1)
	deadline := time.Now().Add(20 * time.Second)
	for {
		kv, err := c.nodes[1].Get("/blocked")
		if err == nil && kv != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queued write never committed once a voter returned (%v)", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
