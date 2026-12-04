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
	restore func([]byte, uint64) error
}

func (m *member) StepRaft(ctx context.Context, data []byte) error {
	n := m.node.Load()
	if n == nil {
		return errors.New("not started")
	}
	return n.StepRaft(ctx, data)
}

func (m *member) JoinRaft(context.Context, *peer.RaftJoinRequest) error {
	return errors.New("not used")
}

func (m *member) apply(ents []*pb.Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range ents {
		// A restart hands the log back from its start.
		if e.GetIndex() <= m.applied {
			continue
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
	// founders are the voters a new cluster starts with.
	founders []Member
}

// newCluster starts size nodes, the first founders of them founding the
// cluster and the rest started empty, to be added.
func newCluster(t *testing.T, size, founders int) *cluster {
	c := &cluster{t: t}
	for i := range size {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		m := &member{id: uint64(i + 1), addr: lis.Addr().String(), dir: t.TempDir(), lis: lis}
		c.members = append(c.members, m)
		if i < founders {
			c.founders = append(c.founders, Member{ID: m.id, Name: fmt.Sprintf("n%d", i), Addr: m.addr})
		}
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
	m.srv = grpc.NewServer(append(peer.ServerOptions(), grpc.ForceServerCodec(peer.Codec{}))...)
	peer.RegisterRaftServer(m.srv, m)
	go func() { _ = m.srv.Serve(m.lis) }()
}

func (c *cluster) start(m *member) {
	addrs := map[uint64]string{}
	var bootstrap []Member
	for _, f := range c.founders {
		addrs[f.ID] = f.Addr
		if f.ID == m.id {
			bootstrap = c.founders
		}
	}
	applied, _ := m.state()
	n, err := Start(Config{
		ID: m.id, Bootstrap: bootstrap, Addrs: addrs, Dir: m.dir, Applied: applied,
		Tick: 10 * time.Millisecond, Apply: m.apply, Logger: quiet,
		Restore: func(data []byte, index uint64) error {
			if m.restore == nil {
				return errors.New("no restore")
			}
			return m.restore(data, index)
		},
		SnapshotData: func() []byte { return []byte("checkpoint") },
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

// leader waits until a running member leads and returns it.
func (c *cluster) leader() *member {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, m := range c.members {
			if n := m.node.Load(); n != nil && n.Status().RaftState == raft.StateLeader {
				return m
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
	c := newCluster(t, 3, 3)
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
	c := newCluster(t, 3, 3)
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
	c := newCluster(t, 3, 3)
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

// waitMembership waits until every running member among voters and
// learners, given by index into c.members, has applied them.
func (c *cluster) waitMembership(voters, learners []int) {
	c.t.Helper()
	ids := func(idx []int) []uint64 {
		var out []uint64
		for _, i := range idx {
			out = append(out, c.members[i].id)
		}
		slices.Sort(out)
		return out
	}
	of := func(ms []Member) []uint64 {
		var out []uint64
		for _, m := range ms {
			out = append(out, m.ID)
		}
		slices.Sort(out)
		return out
	}
	wantV, wantL := ids(voters), ids(learners)
	deadline := time.Now().Add(10 * time.Second)
	for _, i := range append(slices.Clone(voters), learners...) {
		m := c.members[i]
		n := m.node.Load()
		if n == nil {
			continue
		}
		for {
			got := n.Membership()
			if slices.Equal(of(got.Voters), wantV) && slices.Equal(of(got.Learners), wantL) {
				break
			}
			if time.Now().After(deadline) {
				c.t.Fatalf("node %x has voters %v learners %v, want %v %v", m.id, of(got.Voters), of(got.Learners), wantV, wantL)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// change proposes cc through the leader until every member applied want.
func (c *cluster) change(cc *pb.ConfChange, voters, learners []int) {
	c.t.Helper()
	if err := c.leader().node.Load().ProposeMembership(context.Background(), cc); err != nil {
		c.t.Fatal(err)
	}
	c.waitMembership(voters, learners)
}

// TestMembershipGrowsFromOneNode: a cluster founded by one node takes in two
// empty ones as learners, then voters, and survives losing its founder.
func TestMembershipGrowsFromOneNode(t *testing.T) {
	c := newCluster(t, 3, 1)
	c.waitMembership([]int{0}, nil)
	c.propose(c.leader(), "a")

	m1 := Member{ID: c.members[1].id, Name: "n1", Addr: c.members[1].addr}
	m2 := Member{ID: c.members[2].id, Name: "n2", Addr: c.members[2].addr}
	c.change(&pb.ConfChange{Type: pb.ConfChangeType_ConfChangeAddLearnerNode.Enum(), NodeId: &m1.ID, Context: m1.Context()}, []int{0}, []int{1})
	c.change(&pb.ConfChange{Type: pb.ConfChangeType_ConfChangeAddLearnerNode.Enum(), NodeId: &m2.ID, Context: m2.Context()}, []int{0}, []int{1, 2})
	c.waitApplied([]string{"a"}, c.members...)
	c.change(&pb.ConfChange{Type: pb.ConfChangeType_ConfChangeAddNode.Enum(), NodeId: &m1.ID}, []int{0, 1}, []int{2})
	c.change(&pb.ConfChange{Type: pb.ConfChangeType_ConfChangeAddNode.Enum(), NodeId: &m2.ID}, []int{0, 1, 2}, nil)
	if got := c.members[2].node.Load().Membership().Voters; !slices.ContainsFunc(got, func(m Member) bool { return m.Addr == c.members[0].addr && m.Name == "n0" }) {
		t.Fatalf("a joiner does not know the founder: %+v", got)
	}

	c.stop(c.members[0])
	lead := c.leader()
	c.propose(lead, "b")
	c.waitApplied([]string{"a", "b"}, c.members[1], c.members[2])

	// The founder restarts from its log, membership included.
	c.serve(c.members[0])
	c.start(c.members[0])
	c.waitMembership([]int{0, 1, 2}, nil)
	c.waitApplied([]string{"a", "b"}, c.members...)

	// A removed node stops counting.
	c.change(&pb.ConfChange{Type: pb.ConfChangeType_ConfChangeRemoveNode.Enum(), NodeId: &m2.ID}, []int{0, 1}, nil)
	c.stop(c.members[2])
	c.propose(c.leader(), "c")
	c.waitApplied([]string{"a", "b", "c"}, c.members[0], c.members[1])
}

// TestReadIndex: a read index on any node returns once that node applied
// what was committed before the call; a node without a majority gets none.
func TestReadIndex(t *testing.T) {
	c := newCluster(t, 3, 3)
	lead := c.leader()
	// A follower that knows no leader yet drops a read index request.
	for _, m := range c.members {
		for deadline := time.Now().Add(10 * time.Second); m.node.Load().Leader() != lead.id; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%x never learned the leader", m.id)
			}
		}
	}
	for i := range 20 {
		v := fmt.Sprintf("v%d", i)
		// Leadership may move (readIndexRetrying), and only a leader takes
		// proposals.
		lead := c.leader()
		c.propose(lead, v)
		// Wait for the leader to apply it: then it is committed.
		c.waitAppliedPrefix(lead, v)
		for _, m := range c.members {
			if err := readIndexRetrying(m.node.Load()); err != nil {
				t.Fatalf("read index on %x: %v", m.id, err)
			}
			if _, got := m.state(); !slices.Contains(got, v) {
				t.Fatalf("%x passed a read index without %s: %v", m.id, v, got)
			}
		}
	}

	// Concurrent reads share rounds.
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := readIndexRetrying(c.members[1].node.Load()); err != nil {
				t.Errorf("concurrent read index: %v", err)
			}
		}()
	}
	wg.Wait()

	c.stop(c.members[1])
	c.stop(c.members[2])
	if err := c.members[0].node.Load().ReadIndex(context.Background()); !errors.Is(err, ErrReadTimeout) {
		t.Fatalf("read index without a majority: %v", err)
	}
}

// readIndexRetrying retries a read index no leader confirmed: with a 100 ms
// election timeout a loaded test machine changes leaders now and then.
func readIndexRetrying(n *Node) error {
	for deadline := time.Now().Add(10 * time.Second); ; {
		err := n.ReadIndex(context.Background())
		if !errors.Is(err, ErrReadTimeout) || time.Now().After(deadline) {
			return err
		}
	}
}

// waitAppliedPrefix waits until m applied v.
func (c *cluster) waitAppliedPrefix(m *member, v string) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, got := m.state(); slices.Contains(got, v) {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("%x never applied %s", m.id, v)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestSnapshotCatchUp: a node behind a compacted log restores from the
// snapshot's data, then applies the rest; the membership comes with it.
func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, 3, 3)
	lead := c.leader()
	c.propose(lead, "a", "b")
	c.waitApplied([]string{"a", "b"}, c.members...)
	behind := c.members[(slices.Index(c.members, lead)+1)%3]
	c.stop(behind)
	c.propose(lead, "c", "d")
	for _, m := range c.members {
		if m == behind {
			continue
		}
		c.waitAppliedPrefix(m, "d")
		idx, _ := m.state()
		if ok, err := m.node.Load().Compact(idx, []byte("checkpoint")); err != nil || !ok {
			t.Fatalf("compact %x at %d: %v %v", m.id, idx, ok, err)
		}
	}
	// The restore takes the state from a node that has it.
	behind.restore = func(data []byte, index uint64) error {
		if string(data) != "checkpoint" {
			return fmt.Errorf("snapshot data %q", data)
		}
		idx, vals := lead.state()
		if idx < index {
			return fmt.Errorf("source at %d, snapshot at %d", idx, index)
		}
		behind.mu.Lock()
		behind.applied, behind.data = idx, vals
		behind.mu.Unlock()
		return nil
	}
	c.serve(behind)
	c.start(behind)
	c.propose(c.leader(), "e")
	c.waitApplied([]string{"a", "b", "c", "d", "e"}, c.members...)
	if got := behind.node.Load().Membership().Voters; len(got) != 3 || slices.ContainsFunc(got, func(m Member) bool { return m.Addr == "" }) {
		t.Fatalf("membership after a snapshot: %+v", got)
	}
}

// TestSnapshotForNewMember: a member added after the log was compacted
// gets a snapshot that has it in the membership, which the one Compact
// kept does not.
func TestSnapshotForNewMember(t *testing.T) {
	c := newCluster(t, 4, 3)
	founders, joiner := c.members[:3], c.members[3]
	lead := c.leader()
	c.propose(lead, "a", "b")
	c.waitApplied([]string{"a", "b"}, founders...)
	for _, m := range founders {
		idx, _ := m.state()
		if ok, err := m.node.Load().Compact(idx, []byte("checkpoint")); err != nil || !ok {
			t.Fatalf("compact %x at %d: %v %v", m.id, idx, ok, err)
		}
	}
	joiner.restore = func(data []byte, index uint64) error {
		_, vals := lead.state()
		idx := lead.node.Load().Applied() // counts the membership changes too
		if string(data) != "checkpoint" || idx < index {
			return fmt.Errorf("snapshot %q at %d, source at %d", data, index, idx)
		}
		joiner.mu.Lock()
		joiner.applied, joiner.data = idx, vals
		joiner.mu.Unlock()
		return nil
	}
	j := Member{ID: joiner.id, Name: "n3", Addr: joiner.addr}
	c.change(&pb.ConfChange{Type: pb.ConfChangeType_ConfChangeAddLearnerNode.Enum(), NodeId: &j.ID, Context: j.Context()}, []int{0, 1, 2}, []int{3})
	c.propose(c.leader(), "c")
	c.waitApplied([]string{"a", "b", "c"}, c.members...)
}
