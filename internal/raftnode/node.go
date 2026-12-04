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
	"math"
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
	// Applied is the index the caller's state covers. A log that starts past
	// it, as after a crash between saving a leader's snapshot and
	// restoring it, is restored (Restore) before the node starts.
	Applied uint64
	// Restore brings the caller's state to at least index from a snapshot
	// the leader sent, carrying data as Compact was given it. It is retried
	// until it succeeds or the node stops; meanwhile the node takes part
	// in nothing.
	Restore func(data []byte, index uint64) error
	// SnapshotData, if set, describes the caller's state as of the last
	// entry Apply received, as Restore takes it. A leader sends a node it
	// cannot catch up from its log a snapshot of what it applied, with that
	// data, not the one Compact kept: membership may have changed since,
	// and the node may not be in the older one. It runs on the Ready loop
	// after Apply, while this node leads.
	SnapshotData func() []byte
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
	// sendSnap is the snapshot of the last entries applied while leading
	// (SnapshotData); snapStorage hands it to the Raft library to send.
	sendSnap atomic.Pointer[pb.Snapshot]

	mu      sync.Mutex
	conf    *pb.ConfState
	members map[uint64]Member
	confAt  uint64 // index of the last membership change applied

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

	// closeMu orders Compact, which writes the log, before Stop closes it.
	closeMu  sync.Mutex
	closed   bool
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
		cfg:      cfg,
		store:    store,
		conf:     &pb.ConfState{},
		members:  map[uint64]Member{},
		readWait: map[uint64]chan uint64{},
		appliedC: make(chan struct{}),
		stopc:    make(chan struct{}),
		done:     make(chan struct{}),
	}
	rc.Storage = snapStorage{store, n}
	// The membership a restart starts from is the snapshot's; the changes
	// after it come back through the Ready loop, applied again.
	_, cs, _ := store.InitialState()
	n.conf = cs
	snap, err := store.Snapshot()
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	n.applied = snap.GetMetadata().GetIndex()
	n.confAt = n.applied
	sd, err := decodeSnapshot(snap.GetData())
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	for _, m := range sd.Members {
		n.members[m.ID] = Member(m)
	}
	if n.applied > cfg.Applied {
		if cfg.Restore == nil {
			_ = store.Close()
			return nil, fmt.Errorf("raftnode: the log starts after %d, past the applied %d, and no Restore", n.applied, cfg.Applied)
		}
		if err := cfg.Restore(sd.App, n.applied); err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("raftnode: restore snapshot at %d: %w", n.applied, err)
		}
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
	for id, m := range n.members {
		n.tr.setAddr(id, m.Addr)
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
		if err := n.installSnapshot(rd.Snapshot); err != nil {
			return err
		}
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
			n.applyConfChange(e, cc)
		default:
			return fmt.Errorf("raftnode: entry %d has type %v, which this node does not propose", e.GetIndex(), e.GetType())
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if k := len(rd.CommittedEntries); k > 0 {
		last := rd.CommittedEntries[k-1]
		n.setApplied(last.GetIndex())
		if n.cfg.SnapshotData != nil && n.leader.Load() == n.cfg.ID {
			if err := n.keepSendSnap(last.GetIndex(), last.GetTerm()); err != nil {
				return err
			}
		}
	}
	return nil
}

// keepSendSnap makes the state as of index, just applied, the snapshot this
// leader sends.
func (n *Node) keepSendSnap(index, term uint64) error {
	n.mu.Lock()
	sd := snapshotData{App: n.cfg.SnapshotData()}
	for _, m := range n.members {
		sd.Members = append(sd.Members, snapshotMember(m))
	}
	cs := proto.Clone(n.conf).(*pb.ConfState)
	n.mu.Unlock()
	b, err := json.Marshal(sd)
	if err != nil {
		return err
	}
	n.sendSnap.Store(&pb.Snapshot{Data: b, Metadata: &pb.SnapshotMetadata{ConfState: cs, Index: &index, Term: &term}})
	return nil
}

// snapStorage is the log as the Raft library sees it: a snapshot it asks
// for to send is the leader's latest (keepSendSnap) when that is newer
// than the one the log starts after.
type snapStorage struct {
	*raftlog.Storage
	n *Node
}

func (s snapStorage) Snapshot() (*pb.Snapshot, error) {
	snap, err := s.Storage.Snapshot()
	if err != nil || s.n == nil {
		return snap, err
	}
	if fresh := s.n.sendSnap.Load(); fresh != nil && fresh.GetMetadata().GetIndex() > snap.GetMetadata().GetIndex() {
		return fresh, nil
	}
	return snap, nil
}

func (n *Node) setApplied(i uint64) {
	n.appliedMu.Lock()
	defer n.appliedMu.Unlock()
	n.applied = i
	close(n.appliedC)
	n.appliedC = make(chan struct{})
}

// snapshotData is what a snapshot carries: the membership as of its index,
// which the log before it no longer holds, and the caller's data.
type snapshotData struct {
	Members []snapshotMember `json:"members"`
	App     []byte           `json:"app"`
}

type snapshotMember struct {
	ID   uint64 `json:"id"`
	Name string `json:"name"`
	Addr string `json:"addr"`
}

func decodeSnapshot(b []byte) (snapshotData, error) {
	var sd snapshotData
	if len(b) == 0 {
		return sd, nil
	}
	if err := json.Unmarshal(b, &sd); err != nil {
		return sd, fmt.Errorf("raftnode: decode snapshot: %w", err)
	}
	return sd, nil
}

// installSnapshot brings this node to a snapshot the leader sent: the
// caller restores its state, then the membership is the snapshot's.
func (n *Node) installSnapshot(snap *pb.Snapshot) error {
	index := snap.GetMetadata().GetIndex()
	sd, err := decodeSnapshot(snap.GetData())
	if err != nil {
		return err
	}
	if n.cfg.Restore == nil {
		return fmt.Errorf("raftnode: snapshot at %d received and no Restore", index)
	}
	for {
		err := n.cfg.Restore(sd.App, index)
		if err == nil {
			break
		}
		if n.cfg.Logger != nil {
			n.cfg.Logger.Warningf("raftnode: restore snapshot at %d: %v; retrying", index, err)
		}
		select {
		case <-n.stopc:
			return fmt.Errorf("raftnode: stopped while restoring snapshot at %d: %w", index, err)
		case <-time.After(time.Second):
		}
	}
	n.mu.Lock()
	n.conf = snap.GetMetadata().GetConfState()
	n.confAt = index
	old := n.members
	n.members = map[uint64]Member{}
	for _, m := range sd.Members {
		n.members[m.ID] = Member(m)
		n.tr.setAddr(m.ID, m.Addr)
	}
	for id := range old {
		if _, ok := n.members[id]; !ok {
			n.tr.remove(id)
		}
	}
	n.mu.Unlock()
	n.setApplied(index)
	if n.cfg.OnMembership != nil {
		n.cfg.OnMembership(n.Membership())
	}
	return nil
}

// Compact drops the Raft log up to and including index, which the caller's
// state covers in a form data describes (Restore receives it on a node
// that needs it). It reports false, doing nothing, when the log already
// starts past index, index is not applied yet, or a membership change
// came after it: the snapshot must hold the membership as of index.
func (n *Node) Compact(index uint64, data []byte) (bool, error) {
	n.appliedMu.Lock()
	applied := n.applied
	n.appliedMu.Unlock()
	n.mu.Lock()
	if index > applied || n.confAt > index {
		n.mu.Unlock()
		return false, nil
	}
	sd := snapshotData{App: data}
	for _, m := range n.members {
		sd.Members = append(sd.Members, snapshotMember(m))
	}
	cs := proto.Clone(n.conf).(*pb.ConfState)
	n.mu.Unlock()
	b, err := json.Marshal(sd)
	if err != nil {
		return false, err
	}
	n.closeMu.Lock()
	defer n.closeMu.Unlock()
	if n.closed {
		return false, raft.ErrStopped
	}
	if err := n.store.Compact(index, cs, b); err != nil {
		if errors.Is(err, raft.ErrCompacted) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// Snapshot returns the index the log starts after and the data Compact or
// a leader's snapshot gave for it; 0 and nil before any.
func (n *Node) Snapshot() (uint64, []byte, error) {
	snap, err := n.store.Snapshot()
	if err != nil {
		return 0, nil, err
	}
	sd, err := decodeSnapshot(snap.GetData())
	return snap.GetMetadata().GetIndex(), sd.App, err
}

// Entries returns the log entries in [lo, hi), all of them unless
// compacted (raft.ErrCompacted).
func (n *Node) Entries(lo, hi uint64) ([]*pb.Entry, error) {
	return n.store.Entries(lo, hi, math.MaxUint64)
}

// Applied is the index of the last entry this node applied.
func (n *Node) Applied() uint64 {
	n.appliedMu.Lock()
	defer n.appliedMu.Unlock()
	return n.applied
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

func (n *Node) applyConfChange(e *pb.Entry, cc *pb.ConfChange) {
	cs := n.raft.ApplyConfChange(cc)
	id := cc.GetNodeId()
	n.mu.Lock()
	n.conf = cs
	n.confAt = e.GetIndex()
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
		n.closeMu.Lock()
		n.closed = true
		_ = n.store.Close()
		n.closeMu.Unlock()
	})
}
