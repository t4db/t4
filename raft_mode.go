package t4

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"path/filepath"
	"sync"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/t4db/t4/internal/peer"
	"github.com/t4db/t4/internal/raftnode"
	"github.com/t4db/t4/internal/wal"
	"github.com/t4db/t4/pkg/object"
)

// Raft mode (docs/design/raft-mode.md): the Raft log orders writes, and
// every node applies the committed ones to Pebble.
//
// The leader prepares writes as in lock mode, assigning revisions and
// evaluating conditions on its own state plus the writes it has in flight
// (writes.go). Each Raft entry carries the sequence that state ends at, and
// every node skips an entry whose sequence is not the one it has applied:
// that entry was prepared on a state that never came to be, such as a write
// of a deposed leader or one queued behind a proposal Raft dropped. Skipping
// is decided by the log alone, so every node skips the same entries. The
// leader then stops taking writes until all it has in flight is finished,
// and starts again from what is applied (raftRearm).

// raftState is a Node's Raft mode state.
type raftState struct {
	node  *raftnode.Node
	id    uint64
	store object.Store // holds the cluster record (raft_membership.go)

	// applied is the Raft index of the last entry applied to Pebble; a
	// restart hands entries back from the start of the log. Ready loop only.
	applied uint64

	recordMu sync.Mutex // serializes raftWriteRecord

	// applyMu is held by apply, and by a checkpoint while it pins a copy,
	// so the copy matches the revision, sequence and Raft index read with
	// it.
	applyMu sync.Mutex
	// checkpointed is the sequence of the last checkpoint this node wrote
	// or found already there. Checkpoint loop only.
	checkpointed int64

	leaderMu   sync.Mutex
	leaderAddr string // where n.leaderCli points; guarded by leaderMu

	mu        sync.Mutex
	proposals map[uint64]*raftProposal // this node's, by proposal ID
	nextID    uint64

	rearmMu sync.Mutex // serializes raftRearm

	// started is closed once node is set: the node's callbacks can run
	// before raftnode.Start returns.
	started chan struct{}
}

// raftProposal is a batch of writes this node proposed, waiting to be
// applied.
type raftProposal struct {
	term  uint64 // the leader term it was prepared in
	batch []*writeReq
}

// errRaftStale reports a write skipped at apply: it was prepared on a state
// the log did not reach, so no node applied it.
var errRaftStale = fmt.Errorf("%w: leadership changed before the write was committed", ErrNoLeader)

// checkRaftConfig validates a Raft mode Config.
func checkRaftConfig(cfg *Config) error {
	if cfg.ObjectStore == nil {
		return errors.New("t4: Raft mode needs ObjectStore: members find each other through it")
	}
	if cfg.PeerListenAddr == "" {
		return errors.New("t4: Raft mode needs PeerListenAddr")
	}
	if cfg.WAL == nil {
		cfg.WAL = raftWAL{}
	}
	return nil
}

// raftWAL stands in for the T4 WAL in Raft mode until object storage
// arrives: the Raft log is the durable copy of every write.
type raftWAL struct{}

func (raftWAL) Open(string, uint64, int64) error                { return nil }
func (raftWAL) ReplayLocal(wal.RecoveryStore, int64) error      { return nil }
func (raftWAL) Append(*wal.Entry) error                         { return nil }
func (raftWAL) AppendBatch(context.Context, []*wal.Entry) error { return nil }
func (raftWAL) SealAndFlush(int64) error                        { return nil }
func (raftWAL) Close() error                                    { return nil }

// startRaft starts the peer server and the Raft node, founding the
// cluster or joining it (raft_membership.go). The node starts as a
// follower; it takes writes once it is elected and has applied its term's
// first entry (raftElected).
func (n *Node) startRaft(store object.Store) error {
	dir := filepath.Join(n.cfg.DataDir, "raft")
	id, fresh, err := raftnode.LoadID(dir)
	if err != nil {
		return err
	}
	r := &raftState{
		id:        id,
		store:     store,
		proposals: map[uint64]*raftProposal{},
		nextID:    uint64(time.Now().UnixNano()),
		started:   make(chan struct{}),
	}
	if fresh {
		if err := n.raftStartFromCheckpoint(); err != nil {
			return err
		}
	}
	db := n.db.Load()
	applied, err := db.RaftApplied()
	if err != nil {
		return err
	}
	r.applied = applied
	// The state the log starts on: empty, or a checkpoint with no Raft
	// entries applied yet, as a converted lock mode cluster's (see below).
	baseSeq := db.LastSequence()
	n.raft = r

	self := n.raftSelf()
	var bootstrap []raftnode.Member
	addrs := map[uint64]string{}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rec, err := readRaftCluster(ctx, store)
	if err != nil {
		return err
	}
	if fresh {
		var founder bool
		if rec, founder, err = raftFound(ctx, store, self); err != nil {
			return err
		}
		if founder {
			bootstrap = []raftnode.Member{self}
			n.log.Infof("t4: founding Raft cluster as %s", n.cfg.NodeID)
		}
	}
	if rec != nil {
		for _, m := range rec.Members {
			addrs[m.ID] = m.Addr
		}
	}

	lis, err := net.Listen("tcp", n.cfg.PeerListenAddr)
	if err != nil {
		return fmt.Errorf("t4: peer listen %s: %w", n.cfg.PeerListenAddr, err)
	}
	opts := append([]grpc.ServerOption{grpc.ForceServerCodec(peer.Codec{})}, peer.ServerOptions()...)
	if n.cfg.PeerServerTLS != nil {
		opts = append(opts, grpc.Creds(n.cfg.PeerServerTLS))
	}
	srv := grpc.NewServer(opts...)
	peerSrv := peer.NewServer(n.cfg.PeerBufferSize, n.cfg.PeerBufferBytes, n.log)
	peerSrv.SetForwardHandler(n)
	peer.RegisterWalStreamServer(srv, peerSrv)
	peer.RegisterRaftServer(srv, raftHandler{n})

	rn, err := raftnode.Start(raftnode.Config{
		ID:           r.id,
		Bootstrap:    bootstrap,
		Addrs:        addrs,
		Dir:          dir,
		Applied:      applied,
		Restore:      n.raftRestore,
		SnapshotData: n.raftSnapshotData,
		Apply:        n.raftApply,
		OnLeader:     n.raftLeaderChanged,
		OnMembership: n.raftMembershipChanged,
		ClientTLS:    n.cfg.PeerClientTLS,
		Logger:       raftLogger{n.log},
	})
	if err != nil {
		_ = lis.Close()
		return err
	}
	r.node = rn
	close(r.started)
	// Only a node with a log of its own applies its first entry here; a
	// fresh joiner gets a snapshot past it once a leader adds it.
	if applied == 0 && baseSeq > 0 && (!fresh || len(bootstrap) > 0) {
		if err := n.raftCompactBase(rn, baseSeq); err != nil {
			rn.Stop()
			_ = lis.Close()
			return err
		}
	}
	n.mu.Lock()
	n.peerLis, n.peerGRPC = lis, srv
	n.mu.Unlock()
	n.storeRole(roleFollower)
	go func() { _ = srv.Serve(lis) }()
	go func() {
		<-rn.Done()
		if err := rn.Err(); err != nil {
			n.log.Errorf("t4: Raft stopped, stopping the node: %v", err)
			n.stop(fmt.Errorf("t4: raft: %w", err))
		}
	}()
	n.bgWg.Add(4)
	go func() { defer n.bgWg.Done(); n.raftJoinLoop(n.bgCtx) }()
	go func() { defer n.bgWg.Done(); n.raftMembershipLoop(n.bgCtx) }()
	go func() { defer n.bgWg.Done(); n.raftUploadLoop(n.bgCtx) }()
	go func() { defer n.bgWg.Done(); n.raftCheckpointLoop(n.bgCtx) }()
	n.log.Infof("t4: Raft mode: node %s (%x), applied through %d", n.cfg.NodeID, r.id, applied)
	return nil
}

// stopRaft stops the Raft node and fails every write still waiting on it.
func (n *Node) stopRaft() {
	n.raft.node.Stop()
	n.raftFail(func(*raftProposal) bool { return true }, ErrClosed)
}

// raftHandler takes Raft messages from the peer server; the Raft node may
// not exist yet when the first arrive.
type raftHandler struct{ n *Node }

func (h raftHandler) StepRaft(ctx context.Context, data []byte) error {
	r := h.n.raft
	if r == nil {
		return status.Error(codes.Unavailable, "t4: raft not started")
	}
	select {
	case <-r.started:
	default:
		return status.Error(codes.Unavailable, "t4: raft not started")
	}
	return r.node.StepRaft(ctx, data)
}

func (h raftHandler) JoinRaft(ctx context.Context, req *peer.RaftJoinRequest) error {
	r := h.n.raft
	if r == nil {
		return status.Error(codes.Unavailable, "t4: raft not started")
	}
	select {
	case <-r.started:
	default:
		return status.Error(codes.Unavailable, "t4: raft not started")
	}
	return h.n.raftJoin(ctx, req)
}

// raftRead is a linearizable read's sync step in Raft mode: once it
// returns, this node has applied everything committed when it was called.
func (n *Node) raftRead(ctx context.Context) error {
	switch err := n.raft.node.ReadIndex(ctx); {
	case err == nil:
		return nil
	case errors.Is(err, raftnode.ErrReadTimeout):
		return fmt.Errorf("%w: %v", ErrNoLeader, err)
	case errors.Is(err, raft.ErrStopped):
		return ErrClosed
	default:
		return err
	}
}

// raftConfirm confirms, in Raft mode, that this node still leads, for what
// it answers from memory alone: lease renewals. It is a no-op in lock mode,
// where checkLease does it.
func (n *Node) raftConfirm(ctx context.Context) error {
	if n.raft == nil {
		return nil
	}
	if err := n.raftRead(ctx); err != nil {
		return err
	}
	if n.loadRole() != roleLeader {
		return fmt.Errorf("%w: no longer the Raft leader", ErrNoLeader)
	}
	return nil
}

// raftForwardCheck refuses a forwarded request on a node that is not the
// Raft leader, or not yet ready to be one; the sender gets ErrNoLeader.
func (n *Node) raftForwardCheck() error {
	if n.raft != nil && n.loadRole() != roleLeader {
		return status.Error(codes.Unavailable, "t4: not the Raft leader")
	}
	return nil
}

// raftCommitLoop proposes the writes queued by the write path, one Raft
// entry per batch. Raft mode's counterpart of commitLoop: writes are
// finished when applied (raftApply), not here.
func (n *Node) raftCommitLoop(ctx context.Context) {
	defer func() {
		n.closed.Store(true)
		n.failQueuedWrites()
	}()
	r := n.raft
	for {
		var batch []*writeReq
		select {
		case req := <-n.writeC:
			batch = append(batch, req)
		case <-ctx.Done():
			return
		}
	drain:
		for {
			select {
			case req := <-n.writeC:
				batch = append(batch, req)
			default:
				break drain
			}
		}

		n.mu.Lock()
		base, term := n.proposedSeq, n.term
		n.proposedSeq += int64(len(batch))
		n.mu.Unlock()
		r.mu.Lock()
		id := r.nextID
		r.nextID++
		r.proposals[id] = &raftProposal{term: term, batch: batch}
		r.mu.Unlock()

		if err := r.node.Propose(ctx, encodeRaftBatch(r.id, id, base, batch)); err != nil {
			n.raftFail(func(p *raftProposal) bool { return p == r.proposals[id] }, fmt.Errorf("%w: %v", ErrNoLeader, err))
			if ctx.Err() != nil {
				return
			}
			// The writes queued behind this batch assumed it, so they will
			// be skipped.
			if n.raftDemote() {
				go n.raftRearm(term)
			}
		}
	}
}

// raftApply applies committed Raft entries, on every node, in log order.
func (n *Node) raftApply(ents []*pb.Entry) error {
	r := n.raft
	<-r.started
	r.applyMu.Lock()
	defer r.applyMu.Unlock()
	for _, re := range ents {
		if re.GetIndex() <= r.applied {
			continue // applied before a restart
		}
		if len(re.GetData()) == 0 {
			n.raftElected(re.GetTerm())
			continue
		}
		proposer, id, base, entries, err := decodeRaftBatch(re.GetData())
		if err != nil {
			return fmt.Errorf("t4: raft entry %d: %w", re.GetIndex(), err)
		}
		db := n.db.Load()
		var result error
		if base != db.LastSequence() {
			result = errRaftStale
		} else {
			for i := range entries {
				entries[i].ID = base + int64(i) + 1
				entries[i].Term = re.GetTerm()
			}
			if err := checkRaftRevisions(entries, db.CurrentRevision()); err != nil {
				return fmt.Errorf("t4: raft entry %d: %w", re.GetIndex(), err)
			}
			if err := db.ApplyRaft(entries, re.GetIndex()); err != nil {
				return err
			}
			r.applied = re.GetIndex()
			n.maybeRecordRevisionSample(entries)
		}
		if proposer != r.id {
			continue
		}
		n.raftFail(func(p *raftProposal) bool { return p == r.proposals[id] }, result)
		// A batch of this leader's own was skipped: those queued behind it
		// will be too.
		if result != nil && n.raftDemote() {
			go n.raftRearm(re.GetTerm())
		}
	}
	return nil
}

// checkRaftRevisions checks that entries prepared on the state they are
// applied to consume revisions from cur+1 on, in order. A failure means
// the sequence check in raftApply let through an entry it should not have.
func checkRaftRevisions(entries []wal.Entry, cur int64) error {
	for i := range entries {
		e := &entries[i]
		switch e.Op {
		case wal.OpCreate, wal.OpUpdate, wal.OpDelete:
			if e.Revision != cur+1 {
				return fmt.Errorf("revision %d after %d", e.Revision, cur)
			}
			cur++
		case wal.OpTxn:
			// A txn that writes data takes the next revision; one that
			// does not carries the current one.
			switch e.Revision {
			case cur + 1:
				cur++
			case cur:
			default:
				return fmt.Errorf("txn revision %d after %d", e.Revision, cur)
			}
		}
	}
	return nil
}

// raftElected handles a new leader's first entry, at term. Every earlier
// entry is applied, so a proposal of an earlier term this node has not seen
// applied never will be. If this node is that leader, it takes writes once
// what it still has queued is finished.
func (n *Node) raftElected(term uint64) {
	r := n.raft
	st := r.node.Status()
	if st.Lead != r.id || st.GetTerm() != term {
		return
	}
	n.raftFail(func(p *raftProposal) bool { return p.term < term }, errRaftStale)
	go n.raftRearm(term)
}

// raftLeaderChanged is raftnode's OnLeader: a node that is no longer the
// leader stops taking writes, and forwards them to the new one.
func (n *Node) raftLeaderChanged(lead, term uint64) {
	r := n.raft
	<-r.started
	n.log.Infof("t4: raft leader is %x at term %d", lead, term)
	if lead != r.id {
		n.raftDemote()
		// Whether a write in flight commits is now up to the next leader.
		n.raftFail(func(*raftProposal) bool { return true }, fmt.Errorf("%w: leadership lost while the write was in flight", ErrTimeout))
	}
	n.raftSetLeaderClient(lead)
	n.updateMetrics()
}

// raftSetLeaderClient points write forwarding at lead's address, once the
// membership names it: a joiner can hear from the leader before it has
// applied the change that added the leader.
func (n *Node) raftSetLeaderClient(lead uint64) {
	r := n.raft
	addr := ""
	if lead != r.id {
		mem := r.node.Membership()
		for _, m := range append(mem.Voters, mem.Learners...) {
			if m.ID == lead {
				addr = m.Addr
			}
		}
	}
	r.leaderMu.Lock()
	defer r.leaderMu.Unlock()
	if addr == r.leaderAddr {
		return
	}
	r.leaderAddr = addr
	var cli *peer.Client
	if addr != "" {
		cli = peer.NewClient(addr, n.cfg.NodeID, n.cfg.FollowerMaxRetries, n.cfg.PeerClientTLS, n.log, n.cfg.TracerProvider)
	}
	if old := n.leaderCli.Swap(cli); old != nil {
		old.Close()
	}
}

// raftDemote stops this node taking writes until raftRearm; it reports
// whether the node was taking them.
func (n *Node) raftDemote() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.loadRole() != roleLeader {
		return false
	}
	n.storeRole(roleFollower)
	return true
}

// raftRearm makes this node, the leader of term, take writes again: once
// every write queued so far is finished, it prepares the next ones on what
// is applied.
func (n *Node) raftRearm(term uint64) {
	r := n.raft
	r.rearmMu.Lock()
	defer r.rearmMu.Unlock()
	n.fenceMu.Lock()
	n.waitQueued()
	st := r.node.Status()
	if n.closed.Load() || st.Lead != r.id || st.GetTerm() != term {
		// Lost meanwhile; the next election rearms.
		n.fenceMu.Unlock()
		return
	}
	db := n.db.Load()
	// As etcd does on promotion: a lease renewed by the previous leader
	// may have been renewed until that leader stepped down, at most an
	// election timeout ago, so every lease counts as renewed that far ahead.
	n.renewals.startTerm(time.Now().Add(r.node.ElectionTimeout()))
	n.mu.Lock()
	n.term = term
	n.nextRev = db.CurrentRevision()
	n.proposedSeq = db.LastSequence()
	n.storeRole(roleLeader)
	n.mu.Unlock()
	n.fenceMu.Unlock()
	n.updateMetrics()
	n.log.Infof("t4: raft leader at term %d, taking writes from revision %d", term, db.CurrentRevision())
	if db.LastSequence() == 0 {
		if err := n.initMetaAtGenesis(n.bgCtx); err != nil && !errors.Is(err, ErrClosed) {
			n.log.Warnf("t4: enable meta keyspace: %v", err)
		}
	}
}

// raftFail removes the proposals match selects and finishes their writes
// with err; nil means they were applied.
func (n *Node) raftFail(match func(*raftProposal) bool, err error) {
	r := n.raft
	r.mu.Lock()
	var done []*raftProposal
	for id, p := range maps.All(r.proposals) {
		if match(p) {
			done = append(done, p)
			delete(r.proposals, id)
		}
	}
	r.mu.Unlock()
	for _, p := range done {
		n.clearPendingBatch(p.batch, err)
		for _, req := range p.batch {
			n.finish(req, err)
		}
	}
}

// raftBatchFormat versions the encoding of a Raft entry's data:
//
//	[format   : uint8 ]
//	[proposer : uint64]  Raft ID of the leader that prepared it
//	[id       : uint64]  its proposal ID there
//	[base     : int64 ]  the sequence its entries follow
//	[entries  ]          WAL frames (wal.AppendEntry), sequences unset
const (
	raftBatchFormat = 1
	raftBatchHeader = 1 + 8 + 8 + 8
)

func encodeRaftBatch(proposer, id uint64, base int64, batch []*writeReq) []byte {
	b := make([]byte, raftBatchHeader, raftBatchHeader+128*len(batch))
	b[0] = raftBatchFormat
	binary.BigEndian.PutUint64(b[1:], proposer)
	binary.BigEndian.PutUint64(b[9:], id)
	binary.BigEndian.PutUint64(b[17:], uint64(base))
	buf := bytes.NewBuffer(b)
	for _, req := range batch {
		_ = wal.AppendEntry(buf, &req.entry) // a bytes.Buffer does not fail
	}
	return buf.Bytes()
}

func decodeRaftBatch(data []byte) (proposer, id uint64, base int64, entries []wal.Entry, err error) {
	if len(data) < raftBatchHeader || data[0] != raftBatchFormat {
		return 0, 0, 0, nil, fmt.Errorf("not a T4 batch (format %d, %d bytes)", data[0], len(data))
	}
	proposer = binary.BigEndian.Uint64(data[1:])
	id = binary.BigEndian.Uint64(data[9:])
	base = int64(binary.BigEndian.Uint64(data[17:]))
	r := bytes.NewReader(data[raftBatchHeader:])
	for r.Len() > 0 {
		e, err := wal.ReadEntry(r)
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		if err != nil {
			return 0, 0, 0, nil, fmt.Errorf("decode entry %d: %w", len(entries), err)
		}
		entries = append(entries, *e)
	}
	return proposer, id, base, entries, nil
}

// raftLogger adapts a Logger to the Raft library's.
type raftLogger struct{ Logger }

func (l raftLogger) Debug(v ...interface{})   { l.Logger.Debugf("raft: %s", fmt.Sprint(v...)) }
func (l raftLogger) Info(v ...interface{})    { l.Logger.Infof("raft: %s", fmt.Sprint(v...)) }
func (l raftLogger) Warning(v ...interface{}) { l.Warnf("raft: %s", fmt.Sprint(v...)) }
func (l raftLogger) Error(v ...interface{})   { l.Logger.Errorf("raft: %s", fmt.Sprint(v...)) }
func (l raftLogger) Warningf(format string, v ...interface{}) {
	l.Warnf("raft: "+format, v...)
}
func (l raftLogger) Fatal(v ...interface{}) { panic(fmt.Sprint(v...)) }
func (l raftLogger) Fatalf(format string, v ...interface{}) {
	panic(fmt.Sprintf(format, v...))
}
func (l raftLogger) Panic(v ...interface{}) { panic(fmt.Sprint(v...)) }
func (l raftLogger) Panicf(format string, v ...interface{}) {
	panic(fmt.Sprintf(format, v...))
}
func (l raftLogger) Debugf(format string, v ...interface{}) { l.Logger.Debugf("raft: "+format, v...) }
func (l raftLogger) Infof(format string, v ...interface{})  { l.Logger.Infof("raft: "+format, v...) }
func (l raftLogger) Errorf(format string, v ...interface{}) { l.Logger.Errorf("raft: "+format, v...) }
