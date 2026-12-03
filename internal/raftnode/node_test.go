package raftnode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"

	"github.com/t4db/t4/internal/peer"
)

var quiet = &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)}

// member is one node of a test cluster, with what it applied.
type member struct {
	id   uint64
	addr string
	dir  string
	lis  net.Listener
	srv  *grpc.Server
	node atomic.Pointer[Node]

	mu      sync.Mutex
	data    []string // non-empty entries applied, in order
	applied uint64
}

func (m *member) StepRaft(ctx context.Context, data []byte) error {
	n := m.node.Load()
	if n == nil {
		return errors.New("not started")
	}
	return n.StepRaft(ctx, data)
}

func (m *member) apply(ents []*pb.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range ents {
		if e.GetIndex() != m.applied+1 {
			return fmt.Errorf("applied %d after %d", e.GetIndex(), m.applied)
		}
		m.applied = e.GetIndex()
		if len(e.GetData()) > 0 {
			m.data = append(m.data, string(e.GetData()))
		}
	}
	return nil
}

func (m *member) state() (uint64, []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applied, slices.Clone(m.data)
}

type cluster struct {
	t       *testing.T
	members []*member
	peers   map[uint64]string
}

func newCluster(t *testing.T, size int) *cluster {
	c := &cluster{t: t, peers: map[uint64]string{}}
	for i := range size {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		m := &member{id: ID(fmt.Sprintf("n%d", i)), addr: lis.Addr().String(), dir: t.TempDir(), lis: lis}
		c.members = append(c.members, m)
		c.peers[m.id] = m.addr
	}
	for _, m := range c.members {
		c.serve(m)
		c.start(m)
	}
	t.Cleanup(func() {
		for _, m := range c.members {
			c.stop(m)
		}
	})
	return c
}

func (c *cluster) serve(m *member) {
	if m.lis == nil {
		lis, err := net.Listen("tcp", m.addr)
		if err != nil {
			c.t.Fatal(err)
		}
		m.lis = lis
	}
	m.srv = grpc.NewServer(grpc.ForceServerCodec(peer.Codec{}))
	peer.RegisterRaftServer(m.srv, m)
	go func() { _ = m.srv.Serve(m.lis) }()
}

func (c *cluster) start(m *member) {
	applied, _ := m.state()
	n, err := Start(Config{
		ID: m.id, Peers: c.peers, Dir: m.dir, Applied: applied,
		Tick: 10 * time.Millisecond, Apply: m.apply, Logger: quiet,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	m.node.Store(n)
}

func (c *cluster) stop(m *member) {
	if n := m.node.Swap(nil); n != nil {
		n.Stop()
		if err := n.Err(); err != nil {
			c.t.Errorf("node %x stopped with %v", m.id, err)
		}
	}
	if m.srv != nil {
		m.srv.Stop()
		m.srv, m.lis = nil, nil
	}
}

// leader waits until the running members agree on a leader and returns it.
func (c *cluster) leader() *member {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var lead uint64
		agree := true
		for _, m := range c.members {
			n := m.node.Load()
			if n == nil {
				continue
			}
			if l := n.Leader(); l == 0 || (lead != 0 && l != lead) {
				agree = false
			} else {
				lead = l
			}
		}
		if agree && lead != 0 {
			for _, m := range c.members {
				if m.id == lead && m.node.Load() != nil {
					return m
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no leader")
	return nil
}

// propose commits each value through the given member, retrying while
// there is no leader.
func (c *cluster) propose(via *member, values ...string) {
	c.t.Helper()
	for _, v := range values {
		deadline := time.Now().Add(10 * time.Second)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			err := via.node.Load().Propose(ctx, []byte(v))
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				c.t.Fatalf("propose %s: %v", v, err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// waitApplied waits until every listed member applied want, in some order
// that is the same on all of them.
func (c *cluster) waitApplied(want []string, ms ...*member) {
	c.t.Helper()
	sorted := slices.Sorted(slices.Values(want))
	deadline := time.Now().Add(10 * time.Second)
	var first []string
	for _, m := range ms {
		for {
			_, got := m.state()
			if slices.Equal(slices.Sorted(slices.Values(got)), sorted) {
				if first == nil {
					first = got
				} else if !slices.Equal(got, first) {
					c.t.Fatalf("node %x applied %v, another node %v", m.id, got, first)
				}
				break
			}
			if time.Now().After(deadline) {
				c.t.Fatalf("node %x applied %v, want %v", m.id, got, want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func values(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	return out
}

func TestClusterCommitsInOrder(t *testing.T) {
	c := newCluster(t, 3)
	c.leader()
	var want []string
	for i := range 3 {
		vs := values(fmt.Sprintf("m%d-", i), 30)
		c.propose(c.leader(), vs...)
		want = append(want, vs...)
	}
	c.waitApplied(want, c.members...)
	for _, m := range c.members {
		if m != c.leader() {
			if err := m.node.Load().Propose(context.Background(), []byte("x")); !errors.Is(err, raft.ErrProposalDropped) {
				t.Fatalf("a follower's proposal: %v, want it dropped", err)
			}
		}
	}
}

func TestLeaderFailoverAndRestart(t *testing.T) {
	c := newCluster(t, 3)
	old := c.leader()
	before := values("a", 20)
	c.propose(old, before...)
	c.waitApplied(before, c.members...)

	c.stop(old)
	lead := c.leader()
	if lead == old {
		t.Fatal("the stopped node is still the leader")
	}
	after := values("b", 20)
	c.propose(lead, after...)
	all := append(slices.Clone(before), after...)
	var rest []*member
	for _, m := range c.members {
		if m != old {
			rest = append(rest, m)
		}
	}
	c.waitApplied(all, rest...)

	// The old leader comes back from its Raft log, applies only what it
	// had not, and catches up.
	c.serve(old)
	c.start(old)
	c.waitApplied(all, old)
	more := values("c", 5)
	c.propose(c.leader(), more...)
	c.waitApplied(append(all, more...), c.members...)
}

func TestMinorityCannotCommit(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.leader()
	c.propose(lead, "x")
	c.waitApplied([]string{"x"}, c.members...)

	var left *member
	for _, m := range c.members {
		if m == lead {
			continue
		}
		if left == nil {
			left = m
			continue
		}
		c.stop(m)
	}
	c.stop(lead)
	// Alone, the node may accept a proposal while it still believes in a
	// leader, but nothing commits.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_ = left.node.Load().Propose(ctx, []byte("y"))
	cancel()
	time.Sleep(time.Second)
	if _, got := left.state(); !slices.Equal(got, []string{"x"}) {
		t.Fatalf("a lone node applied %v", got)
	}
	if l := left.node.Load().Leader(); l != 0 {
		t.Fatalf("a lone node follows %x", l)
	}
}
