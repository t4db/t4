// Package raftnode runs Raft mode's consensus: etcd's Raft library, its log
// in internal/raftlog, and the peer.Raft stream between nodes. It hands
// committed entries to the caller in order and knows nothing of what they
// hold. Membership is in the log: the first entries of a new cluster add its
// founding voters, and later changes are proposed by the caller.
package raftnode

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"

	"github.com/t4db/t4/internal/raftlog"
)

// Member is a node of the cluster as its membership changes record it.
type Member struct {
	ID   uint64 `json:"-"`
	Name string `json:"name"`
	Addr string `json:"addr"`
}

// Context encodes m for a membership change.
func (m Member) Context() []byte {
	b, _ := json.Marshal(m)
	return b
}

// Membership is the cluster's voters and learners.
type Membership struct {
	Voters   []Member
	Learners []Member
}

// Config configures a Node.
type Config struct {
	// ID is this node's Raft ID; see LoadID.
	ID uint64
	// Bootstrap, on a first start (an empty Raft log), founds a new
	// cluster with these voters, this node among them. Empty, the node
	// starts with no membership and waits for a leader to add it.
	Bootstrap []Member
	// Addrs seeds peer addresses before the log names them.
	Addrs map[uint64]string
	// Dir holds the Raft log.
	Dir string
	// Tick is the Raft tick; default 100 ms.
	Tick time.Duration
	// ElectionTicks is the election timeout in ticks; default 10.
	ElectionTicks int
	// Apply receives committed entries, other than membership changes, in
	// log order, empty ones included (a new leader's first entry). On a
	// restart it receives them again from the start of the log; the caller
	// skips what it already applied. An error stops the node.
	Apply func([]*pb.Entry) error
	// OnLeader, if set, is told the leader and term whenever the leader
	// this node knows of changes (0 for none), before the entries of the
	// same Ready are applied. It runs on the Ready loop and must not block.
	OnLeader func(lead, term uint64)
	// OnMembership, if set, is told the membership after each change is
	// applied. It runs on the Ready loop and must not block.
	OnMembership func(Membership)
	// ClientTLS secures connections to peers; nil means plaintext.
	ClientTLS credentials.TransportCredentials
	// Logger receives the Raft library's logs; nil means its default.
	Logger raft.Logger
}

// LoadID returns the Raft ID of the node whose Raft log is in dir, and
// whether that log is empty. A node gets a random ID the first time, so
// one that comes back without its log is a new member, as in etcd: as the
// old one it would vote again in terms it voted in, and hold less than the
// leader believes.
func LoadID(dir string) (id uint64, fresh bool, err error) {
	s, err := raftlog.Open(dir)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = s.Close() }()
	if id, err = s.ID(); err != nil {
		return 0, false, err
	}
	for id == 0 {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return 0, false, err
		}
		id = binary.BigEndian.Uint64(b[:])
		if id != 0 {
			if err := s.SetID(id); err != nil {
				return 0, false, err
			}
		}
	}
	return id, s.Empty(), nil
}

// Node is one member of a Raft mode cluster.
type Node struct {
	cfg   Config
	raft  raft.Node
	store *raftlog.Storage
	tr    *transport

	leader atomic.Uint64

	mu      sync.Mutex
	conf    *pb.ConfState
	members map[uint64]Member

	// Read index (ReadIndex): requests gather in readNext while a round is
	// out; readWait holds each round's answer channel by request ID.
	readMu   sync.Mutex
	readNext *readRound
	reading  bool
	readSeq  uint64
	readWait map[uint64]chan uint64

	// applied is the index of the last entry handed to Apply or applied as a
	// membership change; appliedC is closed and replaced when it moves.
	appliedMu sync.Mutex
	applied   uint64
	appliedC  chan struct{}

	stopOnce sync.Once
	stopc    chan struct{}
	done     chan struct{}
	err      error // set before done closes
}

// Start opens the Raft log in cfg.Dir and starts the node.
func Start(cfg Config) (*Node, error) {
	if cfg.ID == 0 {
		return nil, errors.New("raftnode: ID is 0")
	}
	if cfg.Apply == nil {
		return nil, errors.New("raftnode: no Apply")
	}
	if len(cfg.Bootstrap) > 0 && !slices.ContainsFunc(cfg.Bootstrap, func(m Member) bool { return m.ID == cfg.ID }) {
		return nil, fmt.Errorf("raftnode: bootstrap voters do not include %x", cfg.ID)
	}
	if cfg.Tick == 0 {
		cfg.Tick = 100 * time.Millisecond
	}
	if cfg.ElectionTicks == 0 {
		cfg.ElectionTicks = 10
	}
	store, err := raftlog.Open(cfg.Dir)
	if err != nil {
		return nil, err
	}
	rc := &raft.Config{
		ID:                        cfg.ID,
		ElectionTick:              cfg.ElectionTicks,
		HeartbeatTick:             1,
		Storage:                   store,
		MaxSizePerMsg:             1 << 20,
		MaxInflightMsgs:           256,
		MaxUncommittedEntriesSize: 1 << 30,
		CheckQuorum:               true,
		PreVote:                   true,
		// A proposal carries what its leader prepared on its own state, so
		// one made on a node that is no longer leader must fail there, not
		// reach the new leader.
		DisableProposalForwarding: true,
		StepDownOnRemoval:         true,
		ReadOnlyOption:            raft.ReadOnlySafe,
		Logger:                    cfg.Logger,
	}
	n := &Node{
		cfg:     cfg,
		store:   store,
		conf:     &pb.ConfState{},
		members:  map[uint64]Member{},
		readWait: map[uint64]chan uint64{},
		appliedC: make(chan struct{}),
		stopc:   make(chan struct{}),
		done:    make(chan struct{}),
	}
	// The membership a restart starts from is the snapshot's; the changes
	// after it come back through the Ready loop, applied again.
	_, cs, _ := store.InitialState()
	n.conf = cs
	if snap, err := store.Snapshot(); err == nil {
		n.applied = snap.GetMetadata().GetIndex()
	}
	if store.Empty() && len(cfg.Bootstrap) > 0 {
		peers := make([]raft.Peer, len(cfg.Bootstrap))
		for i, m := range cfg.Bootstrap {
			peers[i] = raft.Peer{ID: m.ID, Context: m.Context()}
		}
		n.raft = raft.StartNode(rc, peers)
	} else {
		n.raft = raft.RestartNode(rc)
	}
	n.tr = newTransport(cfg.ID, cfg.ClientTLS, n.raft)
	for id, addr := range cfg.Addrs {
		n.tr.setAddr(id, addr)
	}
	go n.run()
	return n, nil
}

func (n *Node) run() {
	defer close(n.done)
	ticker := time.NewTicker(n.cfg.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.raft.Tick()
		case rd := <-n.raft.Ready():
			if err := n.handle(rd); err != nil {
				n.err = err
				return
			}
			n.raft.Advance()
		case <-n.stopc:
			return
		}
	}
}

// handle persists, sends and applies one Ready, in that order: a message may
// promise what the log holds, so the log is synced first.
func (n *Node) handle(rd raft.Ready) error {
	if err := n.store.Save(rd.HardState, rd.Entries, rd.Snapshot); err != nil {
		return err
	}
	if rd.SoftState != nil && rd.Lead != n.leader.Swap(rd.Lead) && n.cfg.OnLeader != nil {
		n.cfg.OnLeader(rd.Lead, n.raft.Status().GetTerm())
	}
	n.tr.send(rd.Messages)
	n.answerReads(rd.ReadStates)
	if !raft.IsEmptySnap(rd.Snapshot) {
		// shortcut: no snapshots until a node can restore a checkpoint (design phase 6).
		return fmt.Errorf("raftnode: snapshot at %d received; restoring one is not implemented", rd.Snapshot.GetMetadata().GetIndex())
	}
	var normal []*pb.Entry
	flush := func() error {
		if len(normal) == 0 {
			return nil
		}
		err := n.cfg.Apply(normal)
		normal = nil
		if err != nil {
			return fmt.Errorf("raftnode: apply: %w", err)
		}
		return nil
	}
	for _, e := range rd.CommittedEntries {
		switch e.GetType() {
		case pb.EntryType_EntryNormal:
			normal = append(normal, e)
		case pb.EntryType_EntryConfChange:
			if err := flush(); err != nil {
				return err
			}
			cc := &pb.ConfChange{}
			if err := proto.Unmarshal(e.GetData(), cc); err != nil {
				return fmt.Errorf("raftnode: decode membership change %d: %w", e.GetIndex(), err)
			}
			n.applyConfChange(cc)
		default:
			return fmt.Errorf("raftnode: entry %d has type %v, which this node does not propose", e.GetIndex(), e.GetType())
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if k := len(rd.CommittedEntries); k > 0 {
		n.setApplied(rd.CommittedEntries[k-1].GetIndex())
	}
	return nil
}

func (n *Node) setApplied(i uint64) {
	n.appliedMu.Lock()
	defer n.appliedMu.Unlock()
	n.applied = i
	close(n.appliedC)
	n.appliedC = make(chan struct{})
}

// ErrReadTimeout reports a read index no leader confirmed in time: there is
// none, or this node cannot reach a majority.
var ErrReadTimeout = errors.New("raftnode: no leader confirmed a read index")

// readRound is one read index request, shared by the reads that gathered
// before it went out.
type readRound struct {
	done  chan struct{}
	index uint64
	err   error
}

// ReadIndex returns once this node has applied every entry committed when
// the call was made, as a leader confirmed with a heartbeat round: a read
// of local state after it is linearizable. Concurrent calls share a round;
// one made while a round is out waits for the next, which starts after it.
func (n *Node) ReadIndex(ctx context.Context) error {
	n.readMu.Lock()
	r := n.readNext
	if r == nil {
		r = &readRound{done: make(chan struct{})}
		n.readNext = r
		if !n.reading {
			n.reading = true
			go n.readLoop()
		}
	}
	n.readMu.Unlock()
	select {
	case <-r.done:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return raft.ErrStopped
	}
	if r.err != nil {
		return r.err
	}
	for {
		n.appliedMu.Lock()
		applied, ch := n.applied, n.appliedC
		n.appliedMu.Unlock()
		if applied >= r.index {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-n.done:
			return raft.ErrStopped
		}
	}
}

func (n *Node) readLoop() {
	for {
		n.readMu.Lock()
		r := n.readNext
		n.readNext = nil
		if r == nil {
			n.reading = false
			n.readMu.Unlock()
			return
		}
		n.readSeq++
		id := n.readSeq
		ch := make(chan uint64, 1)
		n.readWait[id] = ch
		n.readMu.Unlock()

		r.index, r.err = n.readRound(id, ch)
		n.readMu.Lock()
		delete(n.readWait, id)
		n.readMu.Unlock()
		close(r.done)
	}
}

func (n *Node) readRound(id uint64, ch chan uint64) (uint64, error) {
	// Two election timeouts: a leader steps down after one without a
	// majority, and a new one is elected in about another.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Duration(n.cfg.ElectionTicks)*n.cfg.Tick)
	defer cancel()
	// A follower without a leader drops the request: only the timeout ends it.
	if err := n.raft.ReadIndex(ctx, binary.BigEndian.AppendUint64(nil, id)); err != nil {
		return 0, err
	}
	select {
	case i := <-ch:
		return i, nil
	case <-ctx.Done():
		return 0, ErrReadTimeout
	case <-n.done:
		return 0, raft.ErrStopped
	}
}

func (n *Node) answerReads(states []raft.ReadState) {
	if len(states) == 0 {
		return
	}
	n.readMu.Lock()
	defer n.readMu.Unlock()
	for _, rs := range states {
		if len(rs.RequestCtx) != 8 {
			continue
		}
		if ch, ok := n.readWait[binary.BigEndian.Uint64(rs.RequestCtx)]; ok {
			select {
			case ch <- rs.Index:
			default:
			}
		}
	}
}

// ElectionTimeout is how long a follower waits for the leader before an
// election.
func (n *Node) ElectionTimeout() time.Duration {
	return time.Duration(n.cfg.ElectionTicks) * n.cfg.Tick
}

func (n *Node) applyConfChange(cc *pb.ConfChange) {
	cs := n.raft.ApplyConfChange(cc)
	id := cc.GetNodeId()
	n.mu.Lock()
	n.conf = cs
	switch cc.GetType() {
	case pb.ConfChangeType_ConfChangeAddNode, pb.ConfChangeType_ConfChangeAddLearnerNode:
		// A promotion carries no context: the member keeps its address.
		if m := (Member{}); len(cc.GetContext()) > 0 && json.Unmarshal(cc.GetContext(), &m) == nil {
			m.ID = id
			n.members[id] = m
			if id != n.cfg.ID {
				n.tr.setAddr(id, m.Addr)
			}
		}
	case pb.ConfChangeType_ConfChangeRemoveNode:
		delete(n.members, id)
		if id != n.cfg.ID {
			n.tr.remove(id)
		}
	}
	n.mu.Unlock()
	if n.cfg.OnMembership != nil {
		n.cfg.OnMembership(n.Membership())
	}
}

// Membership returns the membership this node has applied.
func (n *Node) Membership() Membership {
	n.mu.Lock()
	defer n.mu.Unlock()
	member := func(id uint64) Member {
		if m, ok := n.members[id]; ok {
			return m
		}
		return Member{ID: id}
	}
	var m Membership
	for _, id := range n.conf.GetVoters() {
		m.Voters = append(m.Voters, member(id))
	}
	for _, id := range n.conf.GetLearners() {
		m.Learners = append(m.Learners, member(id))
	}
	return m
}

// Propose asks the cluster to commit data. It returns once this node, as
// leader, has it in its log, or an error if this node is not the leader;
// commit shows up in Apply.
func (n *Node) Propose(ctx context.Context, data []byte) error {
	return n.raft.Propose(ctx, data)
}

// ProposeMembership proposes one membership change. Raft runs one at a
// time: while one is pending, the next is dropped without an error, so the
// caller checks Membership for the outcome.
func (n *Node) ProposeMembership(ctx context.Context, cc *pb.ConfChange) error {
	return n.raft.ProposeConfChange(ctx, cc)
}

// StepRaft takes a message from a peer (peer.RaftHandler).
func (n *Node) StepRaft(ctx context.Context, data []byte) error {
	m := &pb.Message{}
	if err := proto.Unmarshal(data, m); err != nil {
		return fmt.Errorf("raftnode: decode message: %w", err)
	}
	if m.GetTo() != n.cfg.ID {
		return fmt.Errorf("raftnode: message for %x reached %x", m.GetTo(), n.cfg.ID)
	}
	err := n.raft.Step(ctx, m)
	if errors.Is(err, raft.ErrStopped) {
		return nil
	}
	return err
}

// Leader returns the Raft ID of the leader this node knows of, or 0.
func (n *Node) Leader() uint64 { return n.leader.Load() }

// Status returns the Raft library's view of this node.
func (n *Node) Status() raft.Status { return n.raft.Status() }

// Done is closed when the node stops, by Stop or on an error; Err says which.
func (n *Node) Done() <-chan struct{} { return n.done }

// Err returns the error that stopped the node, after Done is closed.
func (n *Node) Err() error {
	<-n.done
	return n.err
}

// Stop stops the node and closes the Raft log.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopc)
		<-n.done
		n.raft.Stop()
		n.tr.stop()
		_ = n.store.Close()
	})
}
