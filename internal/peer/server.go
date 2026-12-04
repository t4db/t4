package peer

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/t4db/t4/internal/metrics"
	"github.com/t4db/t4/internal/wal"
)

// ServerOptions returns the transport settings for the peer gRPC server.
//
// Keepalive: heartbeats keep a healthy connection busy, so pings go out only
// when the follower has gone quiet. They catch the case heartbeats cannot: a
// Follow loop blocked in Send because a partitioned follower stopped reading,
// where only closing the connection unblocks it.
//
// ConnectionTimeout bounds the handshake of a new connection. The default of
// 120 s lets a connection that never completes it, as through a partition,
// hold up Server.Stop, and with it a leader stepping down, for two minutes.
// 10 s leaves room for a TLS handshake over a slow link.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    time.Second, // gRPC's minimum
			Timeout: HeartbeatTimeout,
		}),
		// Raft mode's transport pings every 10 s (raftnode) to find a
		// stream stuck on a dead connection; gRPC's default refuses pings
		// more often than every 5 minutes.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.ConnectionTimeout(10 * time.Second),
	}
}

// errFollowerSilent ends a follower's stream when it stopped sending
// heartbeats; the disconnect then releases writes waiting for its ACK.
var errFollowerSilent = status.Error(codes.Unavailable, "follower heartbeat timeout")

// AckProgressTimeout is how long a follower may go without ACKing further
// while it has entries outstanding. Its heartbeats show that it is connected,
// not that it is keeping up: a follower whose disk stalls keeps repeating its
// last ACK. Dropping it releases writes waiting for it.
const AckProgressTimeout = 5 * time.Second

// errFollowerStalled ends the stream of a follower that stopped ACKing.
var errFollowerStalled = status.Error(codes.Unavailable, "follower stopped acknowledging")

// member is what the leader knows about a follower of its term, kept after
// the follower's stream ends.
type member struct {
	connected  bool
	heartbeats bool      // the current or last stream exchanges heartbeats
	lastHeard  time.Time // last heartbeat or ACK on the current stream; zero until the first
	departedAt time.Time // when the last stream ended; zero while connected
	graceful   bool      // the last stream ended with a GoodBye
	baseSeq    int64     // the follower had every entry up to this when its stream opened
	lastAck    int64     // highest sequence ACKed, kept after the stream ends
	visible    bool      // the current stream receives Visible messages
	// promised is the Sent stamp of the latest heartbeat the follower
	// promised on (see PromiseTTL); zero if none. It is kept across the
	// follower's streams, as the promise is the node's, and is atomic so
	// that PromiseSet reads it without the server lock.
	promised *atomic.Int64
}

type WaitMode string

const (
	WaitNone   WaitMode = "none"
	WaitQuorum WaitMode = "quorum"
	WaitAll    WaitMode = "all"
)

// Server is the leader-side WAL streaming + write-forwarding server.
//
// It maintains:
//   - A bounded ring buffer of recent entries for follower catch-up.
//   - A map of per-follower channels for live fan-out.
//   - followerAckRevs tracking each follower's last ACK'd revision (quorum commit).
//   - A ForwardHandler that processes write RPCs forwarded by followers.
//   - A DisconnectC channel that receives a notification whenever any follower
//     disconnects unexpectedly. Graceful disconnects (preceded by a GoodBye RPC)
//     do not signal DisconnectC because there is no split-brain risk from a
//     follower that voluntarily shut down.
//
// Thread safety: Broadcast and Follow both hold mu.
type Server struct {
	// uploaded reports the sequence object storage holds every entry up to;
	// heartbeats carry it to followers (SetUploadedSource).
	uploaded atomic.Pointer[func() (int64, bool)]
	// heartbeatEvery is how often this leader sends heartbeats; 0 means
	// HeartbeatInterval. Promises on them last PromiseTTLOf it.
	heartbeatEvery atomic.Int64

	mu              sync.Mutex
	buf             *entryBuffer
	pending         []*wal.Entry
	followers       map[string]chan *WalEntryMsg
	followerAckRevs map[string]int64 // last ACK'd sequence per follower
	maxBroadcastRev int64            // highest sequence sent via Broadcast
	forwardHandler  ForwardHandler

	// minFollowerFormat is the lowest WAL format (FollowRequest.WALFormat) a
	// follower must read to be served, so no follower receives entries it
	// would misapply.
	minFollowerFormat int

	// ackNotify is a buffered-1 channel. A non-blocking send is made whenever
	// any follower ACKs an entry or disconnects, waking WaitForFollowers.
	ackNotify chan struct{}

	// startRev is the first sequence this leader will ever write — i.e.
	// db.LastSequence()+1 at the moment becomeLeader ran.  A follower that
	// connects with FromRevision < startRev has missed entries that are only
	// in S3 (never in this leader's ring buffer) and must re-sync from S3
	// before it can consume the live stream.
	startRev int64
	// prevTerm is the term of the entry at startRev-1: the log this leader
	// inherited ends there, and a follower at that point must match it.
	prevTerm uint64
	// visibleSeq is the highest sequence declared committed (BroadcastVisible).
	visibleSeq int64

	// gracefulGoodbyes tracks followers that sent a GoodBye RPC before
	// disconnecting. Their stream disconnect will not trigger DisconnectC.
	gracefulGoodbyes map[string]struct{}

	// shutdownC is closed by BroadcastShutdown to signal all active Follow
	// loops that the leader is shutting down gracefully.
	shutdownC chan struct{}

	// DisconnectC receives a struct{} whenever any follower disconnects
	// unexpectedly (i.e., without a prior GoodBye). The leader uses this to
	// immediately fence writes and check the S3 lock. Capacity 1 so sends
	// never block and rapid-fire disconnects coalesce into a single check.
	DisconnectC chan struct{}

	// term is the leader's term, carried by heartbeats so that followers
	// know whose liveness they are tracking.
	term uint64

	// members tracks every follower that has streamed from this leader.
	members map[string]*member

	// epoch is what heartbeat Sent stamps count from: a monotonic clock
	// reading, so stamps never compare with another node's clock.
	epoch time.Time

	// lastVersionWarnNano throttles the forward wire version warning: a
	// legacy follower sends one forward per write, and the warning says the
	// same thing every time.
	lastVersionWarnNano atomic.Int64

	log peerLogger
}

// NewServer creates a Server with a ring buffer of capacity cap.
func NewServer(cap, maxBytes int, log peerLogger) *Server {
	if log == nil {
		log = stdlibPeerLogger{}
	}
	return &Server{
		buf:              newEntryBuffer(cap, maxBytes),
		followers:        make(map[string]chan *WalEntryMsg),
		followerAckRevs:  make(map[string]int64),
		ackNotify:        make(chan struct{}, 1),
		gracefulGoodbyes: make(map[string]struct{}),
		shutdownC:        make(chan struct{}),
		DisconnectC:      make(chan struct{}, 1),
		members:          make(map[string]*member),
		epoch:            time.Now(),
		log:              log,
	}
}

// SetHeartbeatInterval sets how often this leader sends heartbeats, at most
// HeartbeatInterval, and with it how long followers' promises last.
func (s *Server) SetHeartbeatInterval(d time.Duration) {
	s.heartbeatEvery.Store(int64(d))
}

func (s *Server) heartbeatInterval() time.Duration {
	return cmp.Or(time.Duration(s.heartbeatEvery.Load()), HeartbeatInterval)
}

// ConnectedFollowers returns the number of followers currently streaming
// from this leader.
func (s *Server) ConnectedFollowers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.followers)
}

// SetStartRev records the first sequence this leader owns — callers pass
// db.LastSequence()+1 immediately after becomeLeader completes its S3
// replay.  Followers that connect with FromRevision < startRev are missing
// entries that will never appear in the ring buffer; they must re-sync.
func (s *Server) SetStartRev(rev int64, prevTerm uint64) {
	s.mu.Lock()
	s.startRev, s.prevTerm = rev, prevTerm
	s.visibleSeq = max(s.visibleSeq, rev-1) // the inherited log is committed
	s.mu.Unlock()
}

// BroadcastVisible declares every entry up to seq committed: acknowledged as
// the leader's policy requires and covered by the election fence. Followers
// that asked for it apply up to seq only then (#442).
func (s *Server) BroadcastVisible(seq int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seq <= s.visibleSeq {
		return
	}
	s.visibleSeq = seq
	msg := &WalEntryMsg{Visible: true, CommitRevision: seq}
	for id, ch := range s.followers {
		if m := s.members[id]; m == nil || !m.visible {
			continue
		}
		select {
		case ch <- msg:
		default:
			s.log.Warnf("peer: follower %q too slow for visible signal — disconnecting to force resync at seq=%d", id, seq)
			close(ch)
			delete(s.followers, id)
		}
	}
}

// checkContinuesLog refuses a follower whose log does not continue this
// leader's at FromRevision-1 (#441). Every entry this leader wrote, from
// startRev on, has its term, and the log it inherited ends at startRev-1
// with prevTerm; below that the follower resyncs from object storage, where
// replay checks its boundary the same way. A follower with a newer term than
// this leader's means this leader was deposed: it must not make the follower
// discard anything. A prevTerm of zero (a store too old to record it) is not
// checked. Called with s.mu held.
func (s *Server) checkContinuesLog(req *FollowRequest) error {
	p := req.FromRevision - 1
	switch {
	case p <= 0 || s.startRev == 0:
		return nil
	case req.Proto < 1:
		if p >= s.startRev-1 {
			s.log.Warnf("peer: follower %q predates divergence checks; its log is not verified", req.NodeID)
			metrics.FollowerResyncsTotal.WithLabelValues("unverified_legacy").Inc()
		}
		return nil
	case req.LastTerm > s.term:
		s.log.Warnf("peer: follower %q has term %d, newer than this leader's %d — leader is stale", req.NodeID, req.LastTerm, s.term)
		return errLeaderStale
	case p >= s.startRev && req.LastTerm != s.term,
		p == s.startRev-1 && s.prevTerm != 0 && req.LastTerm != s.prevTerm:
		s.log.Warnf("peer: follower %q diverged: entry %d has term %d, not this leader's log (start=%d prevTerm=%d term=%d)",
			req.NodeID, p, req.LastTerm, s.startRev, s.prevTerm, s.term)
		metrics.FollowerResyncsTotal.WithLabelValues("diverged").Inc()
		return DivergedError(s.term)
	}
	return nil
}

// SetUploadedSource sets what heartbeats report as UploadedSeq.
func (s *Server) SetUploadedSource(f func() (int64, bool)) { s.uploaded.Store(&f) }

// heartbeat builds a heartbeat; stamped ones carry Sent, which counts from
// epoch and starts at 1, as zero means unstamped.
func (s *Server) heartbeat(term uint64, stamped bool) *WalEntryMsg {
	m := &WalEntryMsg{Heartbeat: true, Term: term}
	if stamped {
		m.Sent = int64(time.Since(s.epoch)) + 1
	}
	if f := s.uploaded.Load(); f != nil {
		if seq, ok := (*f)(); ok {
			m.UploadedSeq = seq
		}
	}
	return m
}

// Promised returns when this leader sent the latest heartbeat that follower
// id promised on, or the zero time if it never promised. The promise holds
// until PromiseTTL after that: the follower counts from when it received the
// heartbeat, which is later.
func (s *Server) Promised(id string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.members[id]; m != nil && m.promised != nil {
		return s.sentAt(m.promised.Load())
	}
	return time.Time{}
}

// sentAt turns a Sent stamp into the time it was sent; zero stays zero.
func (s *Server) sentAt(stamp int64) time.Time {
	if stamp == 0 {
		return time.Time{}
	}
	return s.epoch.Add(time.Duration(stamp - 1))
}

// PromiseSet is a set of followers whose promises a leader's lease depends
// on. Hold reads their promises without taking the server lock, as it runs
// on every acknowledged write and linearizable read.
type PromiseSet struct {
	srv    *Server
	ids    []string
	stamps []*atomic.Int64
}

// Promises returns the PromiseSet of ids. A follower this server does not
// know never holds.
func (s *Server) Promises(ids []string) *PromiseSet {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := &PromiseSet{srv: s, ids: ids, stamps: make([]*atomic.Int64, len(ids))}
	for i, id := range ids {
		if m := s.members[id]; m != nil && m.promised != nil {
			p.stamps[i] = m.promised
		} else {
			p.stamps[i] = new(atomic.Int64)
		}
	}
	return p
}

// IDs returns the followers in p.
func (p *PromiseSet) IDs() []string { return p.ids }

// Hold reports whether every follower in p has a promise running at now.
func (p *PromiseSet) Hold(now time.Time) bool {
	for _, st := range p.stamps {
		v := st.Load()
		if v == 0 || !now.Before(p.srv.sentAt(v).Add(PromiseTTLOf(p.srv.heartbeatInterval()))) {
			return false
		}
	}
	return true
}

// InSync returns, sorted, the followers that may be listed as in sync with
// this leader at now. A follower in listed stays while its latest promise is
// younger than evictAfter. Any other joins once it is connected, has a
// promise running and has ACKed seq: listing it costs a lock write, so it
// should be caught up.
func (s *Server) InSync(now time.Time, listed []string, seq int64, evictAfter time.Duration) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for id, m := range s.members {
		if m.promised == nil || m.promised.Load() == 0 {
			continue
		}
		age := now.Sub(s.sentAt(m.promised.Load()))
		keep := slices.Contains(listed, id) && age < evictAfter
		join := m.connected && age < PromiseTTLOf(s.heartbeatInterval()) && s.followerAckRevs[id] >= seq
		if keep || join {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// SetTerm records the leader's term, which heartbeats carry.
func (s *Server) SetTerm(term uint64) {
	s.mu.Lock()
	s.term = term
	s.mu.Unlock()
}

// SlowSafe reports whether every follower that may still consider this
// leader its own is demonstrably hearing it: each connected follower
// exchanges heartbeats and was heard within recent, and no follower's stream
// ended without a GoodBye within departedWindow. Followers only send while they hear the
// leader, so while SlowSafe holds none of them can be about to take over.
func (s *Server) SlowSafe(now time.Time, recent, departedWindow time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.members {
		if m.connected {
			if !m.heartbeats || m.lastHeard.IsZero() || now.Sub(m.lastHeard) > recent {
				return false
			}
		} else if !m.graceful && now.Sub(m.departedAt) < departedWindow {
			return false
		}
	}
	return true
}

// MaxSeqWithout returns the highest sequence that a follower of this leader
// may hold without holding seq: the ACK of each connected follower that has
// not ACKed seq, and the last ACK of each follower whose stream ended. It
// returns -1 if every follower that ever streamed has ACKed seq.
func (s *Server) MaxSeqWithout(seq int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	max := int64(-1)
	for id, m := range s.members {
		has := m.lastAck
		if m.baseSeq > has {
			has = m.baseSeq
		}
		if m.connected {
			if ack := s.followerAckRevs[id]; ack > has {
				has = ack
			}
			if has >= seq {
				continue
			}
		}
		if has > max {
			max = has
		}
	}
	return max
}

// WaitForAll waits until every follower connected at call time has ACKed seq
// or disconnected, or until timeout. It reports whether they all did.
func (s *Server) WaitForAll(ctx context.Context, seq int64, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		s.mu.Lock()
		done := true
		for id := range s.followers {
			if s.followerAckRevs[id] < seq {
				done = false
				break
			}
		}
		s.mu.Unlock()
		if done {
			return true
		}
		select {
		case <-s.ackNotify:
		case <-timer.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// SetForwardHandler registers the handler that processes forwarded writes.
// Must be called before the gRPC server starts accepting connections.
func (s *Server) SetForwardHandler(h ForwardHandler) {
	s.mu.Lock()
	s.forwardHandler = h
	s.mu.Unlock()
}

// Broadcast appends e to the buffer and fans it out to all connected followers.
// Called by the leader after every successful appendAndApply.
func (s *Server) Broadcast(e *wal.Entry) {
	s.mu.Lock()
	s.pending = append(s.pending, e)
	var toKick []string
	for id, ch := range s.followers {
		select {
		case ch <- EntryToMsg(e):
		default:
			// Channel full: close it so Follow returns an error and the follower
			// reconnects from its WAL tail, re-fetching the gap
			// from the ring buffer. Silently dropping the entry and continuing
			// would leave the follower with a permanent hole.
			s.log.Warnf("peer: follower %q too slow — disconnecting to force resync at seq=%d", id, e.Sequence())
			toKick = append(toKick, id)
		}
	}
	for _, id := range toKick {
		close(s.followers[id])
		delete(s.followers, id)
	}
	s.mu.Unlock()
}

// BroadcastCommit tells followers that all entries up to rev are now
// committed by the leader and may be made visible locally.
func (s *Server) BroadcastCommit(startRev, rev int64) {
	s.mu.Lock()
	// Move only the committed revision range into the replay buffer.
	keep := s.pending[:0]
	for _, e := range s.pending {
		switch {
		case e.Sequence() < startRev:
			// An older uncommitted entry was superseded by a later committed
			// range. Drop it so reconnect snapshots never replay aborted writes.
		case e.Sequence() <= rev:
			s.buf.push(e)
			if e.Sequence() > s.maxBroadcastRev {
				s.maxBroadcastRev = e.Sequence()
			}
		default:
			keep = append(keep, e)
		}
	}
	s.pending = keep
	var toKick []string
	msg := &WalEntryMsg{Commit: true, CommitStartRevision: startRev, CommitRevision: rev}
	for id, ch := range s.followers {
		select {
		case ch <- msg:
		default:
			s.log.Warnf("peer: follower %q too slow for commit signal — disconnecting to force resync at rev=%d", id, rev)
			toKick = append(toKick, id)
		}
	}
	for _, id := range toKick {
		close(s.followers[id])
		delete(s.followers, id)
	}
	s.mu.Unlock()
}

// notifyACK wakes any goroutine waiting in WaitForFollowers.
func (s *Server) notifyACK() {
	select {
	case s.ackNotify <- struct{}{}:
	default:
	}
}

// WaitForFollowers blocks until enough followers connected at call time have
// ACK'd a revision >= rev according to mode, or until all remaining candidates
// disconnect. New followers that connect after this call are not included.
//
// Returns ctx.Err() if the context is cancelled before quorum is reached.
// Returns nil immediately if no followers are connected.
//
// This is called by the commitLoop after WAL.AppendBatch and before db.Apply
// to implement quorum commit: the leader only commits to Pebble once a majority
// has the entry durably in their WAL.
func (s *Server) WaitForFollowers(ctx context.Context, rev int64, mode WaitMode) error {
	// Snapshot which followers must ACK this revision.
	s.mu.Lock()
	if len(s.followers) == 0 {
		s.mu.Unlock()
		return nil
	}
	target := requiredFollowerACKs(len(s.followers), mode)
	required := make(map[string]struct{}, len(s.followers))
	for id := range s.followers {
		required[id] = struct{}{}
	}
	s.mu.Unlock()
	if target == 0 {
		return nil
	}

	for {
		s.mu.Lock()
		acked := 0
		pending := 0
		for id := range required {
			if _, connected := s.followers[id]; connected {
				if s.followerAckRevs[id] >= rev {
					acked++
					if acked >= target {
						s.mu.Unlock()
						return nil
					}
				} else {
					pending++
				}
			}
			// If the follower disconnected, it's no longer required.
		}
		s.mu.Unlock()

		if acked >= target || pending == 0 {
			return nil
		}
		select {
		case <-s.ackNotify:
			// Something changed — re-check.
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// ReplicationSatisfiable reports whether the followers connected right now
// could meet mode's ACK target. When it returns false a committed write is
// durable only where the leader itself puts it: nothing is replicated, so
// WaitForFollowers will return without having proven anything.
//
// WaitNone is always satisfiable — the operator has explicitly opted out of
// replication durability, and it is not this call's job to override that.
func (s *Server) ReplicationSatisfiable(mode WaitMode) bool {
	if mode == WaitNone {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return requiredFollowerACKs(len(s.followers), mode) > 0
}

func requiredFollowerACKs(connected int, mode WaitMode) int {
	switch mode {
	case WaitNone:
		return 0
	case WaitAll:
		return connected
	case WaitQuorum, "":
		// Majority of the current cluster, counting the leader as already durable.
		return (connected + 1) / 2
	default:
		return (connected + 1) / 2
	}
}

// MinFollowerAppliedRev returns the minimum ACK'd sequence across all currently
// connected followers. Used by the leader to determine the safe WAL GC boundary:
// WAL segments are only deleted once all connected followers have applied them.
//
// Returns math.MaxInt64 if no followers are connected (leader can GC freely).
func (s *Server) MinFollowerAppliedRev() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.followers) == 0 {
		return math.MaxInt64
	}
	min := int64(math.MaxInt64)
	for id := range s.followers {
		if rev := s.followerAckRevs[id]; rev < min {
			min = rev
		}
	}
	return min
}

func (s *Server) Follow(req *FollowRequest, stream WalStream_FollowServer) error {
	// Atomically snapshot the buffer and register the live channel.
	// Holding the lock here means Broadcast also blocks, so entries that arrive
	// during "snapshot + register" will be in the channel — no gap.
	s.mu.Lock()
	if req.WALFormat < s.minFollowerFormat {
		required := s.minFollowerFormat
		s.mu.Unlock()
		s.log.Warnf("peer: refusing follower %q: it reads WAL format %d, this database requires %d — upgrade the node",
			req.NodeID, req.WALFormat, required)
		return status.Errorf(codes.FailedPrecondition,
			"wal_format_unsupported: follower reads WAL format %d, leader requires %d", req.WALFormat, required)
	}
	if err := s.checkContinuesLog(req); err != nil {
		s.mu.Unlock()
		return err
	}
	// A follower whose FromRevision is below startRev has missed entries that
	// were committed by a prior leader and replayed from S3 by this leader —
	// those entries are in Pebble but will never appear in the ring buffer.
	// The follower must re-sync from S3 before it can consume the live stream.
	if s.startRev > 0 && req.FromRevision < s.startRev {
		s.mu.Unlock()
		s.log.Warnf("peer: follower %q needs resync (fromRev=%d < leaderStartRev=%d)",
			req.NodeID, req.FromRevision, s.startRev)
		metrics.FollowerResyncsTotal.WithLabelValues("behind_leader_start").Inc()
		return ErrResyncRequired
	}
	snapshot, ok := s.buf.since(req.FromRevision)
	if !ok {
		s.mu.Unlock()
		metrics.FollowerResyncsTotal.WithLabelValues("ring_buffer_miss").Inc()
		return ErrResyncRequired
	}
	ch := make(chan *WalEntryMsg, 512)
	s.followers[req.NodeID] = ch
	m := s.members[req.NodeID]
	if m == nil {
		m = &member{}
		s.members[req.NodeID] = m
	}
	if m.promised == nil {
		m.promised = new(atomic.Int64)
	}
	*m = member{connected: true, heartbeats: req.Heartbeats, baseSeq: req.FromRevision - 1, lastAck: m.lastAck, visible: req.Visible, promised: m.promised}
	term, visible := s.term, s.visibleSeq
	var maxSent int64
	if len(snapshot) > 0 {
		maxSent = snapshot[len(snapshot)-1].Sequence()
	} else {
		maxSent = req.FromRevision - 1
	}
	s.mu.Unlock()

	defer func() {
		owned := false
		graceful := false
		s.mu.Lock()
		if cur, ok := s.followers[req.NodeID]; ok && cur == ch {
			owned = true
			if ack := s.followerAckRevs[req.NodeID]; ack > m.lastAck {
				m.lastAck = ack
			}
			m.connected = false
			m.departedAt = time.Now()
			delete(s.followers, req.NodeID)
			delete(s.followerAckRevs, req.NodeID)
			if _, ok := s.gracefulGoodbyes[req.NodeID]; ok {
				delete(s.gracefulGoodbyes, req.NodeID)
				graceful = true
			}
			// A follower that said goodbye is shutting down and will not
			// take over, so it does not hold the leader in fast mode; it
			// still counts for the election fence.
			m.graceful = graceful
			// Only trigger split-brain fencing for unexpected disconnects.
			// A graceful GoodBye means the follower is shutting down intentionally
			// and will not attempt a TakeOver.
			if !graceful {
				select {
				case s.DisconnectC <- struct{}{}:
				default:
				}
			}
		}
		s.mu.Unlock()
		if owned {
			// Remove the lag metric so disconnected followers don't linger in dashboards.
			metrics.FollowerLag.DeleteLabelValues(req.NodeID)
			// Wake WaitForFollowers: this follower is no longer required.
			s.notifyACK()
		}
	}()

	s.log.Infof("peer: follower %q connected (fromRev=%d, walFormat=%d, snapshot=%d entries)", req.NodeID, req.FromRevision, req.WALFormat, len(snapshot))

	var lastHeard atomic.Int64 // unix nanos of the follower's last message
	lastHeard.Store(time.Now().UnixNano())

	// Spawn a goroutine to read ACK messages from the follower on the bidi
	// stream. The main goroutine continues sending WalEntryMsgs concurrently.
	// gRPC allows one goroutine to Send and another to Recv on the same stream.
	go func() {
		for {
			ack := new(AckMsg)
			if err := stream.RecvMsg(ack); err != nil {
				return // stream closed or context done
			}
			now := time.Now()
			lastHeard.Store(now.UnixNano())
			s.mu.Lock()
			if cur, ok := s.followers[req.NodeID]; !ok || cur != ch {
				s.mu.Unlock()
				return
			}
			m.lastHeard = now
			// A stamp from the future is not one this leader sent.
			if p := ack.Promise; req.Promises && p > 0 && p <= int64(now.Sub(s.epoch))+1 && p > m.promised.Load() {
				m.promised.Store(p) // under s.mu, so no other stream races it
			}
			if ack.Revision > s.followerAckRevs[req.NodeID] {
				s.followerAckRevs[req.NodeID] = ack.Revision
			}
			lag := s.maxBroadcastRev - s.followerAckRevs[req.NodeID]
			if lag < 0 {
				lag = 0
			}
			s.mu.Unlock()
			metrics.FollowerLag.WithLabelValues(req.NodeID).Set(float64(lag))
			s.notifyACK()
		}
	}()

	// A follower that asked for heartbeats gets one at once, which tells it
	// this leader sends them, and then one every HeartbeatInterval. It
	// repeats its latest ACK as often, so silence means it is gone. The
	// ticker also drives the ACK progress check for every follower.
	tick := time.NewTicker(s.heartbeatInterval())
	defer tick.Stop()
	// First on the stream, so the follower knows this leader sends them.
	if req.Visible {
		if err := stream.Send(&WalEntryMsg{Visible: true, CommitRevision: visible}); err != nil {
			return err
		}
	}
	if req.Heartbeats {
		if err := stream.Send(s.heartbeat(term, req.Promises)); err != nil {
			return err
		}
	}
	ackSeen, lastProgress := int64(-1), time.Now()

	for _, e := range snapshot {
		if err := stream.Send(EntryToMsg(e)); err != nil {
			return err
		}
	}
	if len(snapshot) > 0 {
		if err := stream.Send(&WalEntryMsg{
			Commit:              true,
			CommitStartRevision: snapshot[0].Sequence(),
			CommitRevision:      snapshot[len(snapshot)-1].Sequence(),
		}); err != nil {
			return err
		}
	}

	for {
		select {
		case msg, ok := <-ch:
			if !ok {
				// Channel was closed by Broadcast because the follower was too
				// slow. Return a retriable error so the client reconnects and
				// re-fetches the missed entries from the ring buffer.
				return fmt.Errorf("follower stream closed: too slow, reconnect required")
			}
			// Invariant: entry messages are produced by EntryToMsg and must
			// carry a non-zero sequence ID.
			entry := !msg.Commit && !msg.Visible
			if entry && msg.ID <= maxSent {
				continue
			}
			if entry {
				maxSent = msg.ID
			}
			if err := stream.Send(msg); err != nil {
				return err
			}
		case now := <-tick.C:
			s.mu.Lock()
			ack := s.followerAckRevs[req.NodeID]
			s.mu.Unlock()
			if ack > ackSeen || ack >= maxSent {
				ackSeen, lastProgress = ack, now
			} else if stalled := now.Sub(lastProgress); stalled > AckProgressTimeout {
				s.log.Warnf("peer: follower %q made no ACK progress for %v (acked=%d, sent=%d) — closing its stream",
					req.NodeID, stalled.Round(time.Millisecond), ack, maxSent)
				return errFollowerStalled
			}
			if !req.Heartbeats {
				continue
			}
			if silent := now.Sub(time.Unix(0, lastHeard.Load())); silent > HeartbeatTimeout {
				s.log.Warnf("peer: no heartbeat from follower %q for %v — closing its stream", req.NodeID, silent.Round(time.Millisecond))
				return errFollowerSilent
			}
			if err := stream.Send(s.heartbeat(term, req.Promises)); err != nil {
				return err
			}
		case <-s.shutdownC:
			// Leader is shutting down gracefully. Send a shutdown signal to the
			// follower so it starts a TakeOver immediately.
			msg := &WalEntryMsg{Shutdown: true}
			_ = stream.Send(msg) // best-effort; follower will also detect stream close
			s.log.Infof("peer: sent shutdown signal to follower %q", req.NodeID)
			return nil
		case <-stream.Context().Done():
			s.log.Infof("peer: follower %q disconnected", req.NodeID)
			return stream.Context().Err()
		}
	}
}

// SetMinFollowerWALFormat makes Follow refuse followers that report a WAL
// format below v. It must be set before the server accepts connections.
func (s *Server) SetMinFollowerWALFormat(v int) {
	s.mu.Lock()
	s.minFollowerFormat = v
	s.mu.Unlock()
}

// GoodBye implements WalStreamServer. Called by a follower before graceful
// shutdown. Recording the nodeID here prevents the subsequent stream disconnect
// from triggering split-brain fencing machinery.
func (s *Server) GoodBye(_ context.Context, req *GoodByeRequest) (*GoodByeResponse, error) {
	s.mu.Lock()
	s.gracefulGoodbyes[req.NodeID] = struct{}{}
	s.mu.Unlock()
	s.log.Infof("peer: follower %q sent goodbye (graceful shutdown)", req.NodeID)
	return &GoodByeResponse{}, nil
}

// BroadcastShutdown sends a shutdown signal to all connected followers so they
// start a TakeOver election immediately without waiting for retry exhaustion.
// Called by the leader during graceful shutdown, before stopping the gRPC server.
func (s *Server) BroadcastShutdown() {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.shutdownC:
		// already closed
	default:
		close(s.shutdownC)
		s.log.Infof("peer: broadcasting shutdown to %d follower(s)", len(s.followers))
	}
}
func (s *Server) Forward(ctx context.Context, req *ForwardRequest) (*ForwardResponse, error) {
	// Validate before handler lookup/dispatch: a legacy sender's key may
	// already have lost bytes, and the leader cannot recover them, so a
	// forward that carries key material fails closed. One that carries none
	// has nothing to corrupt and is served, which keeps a follower waiting
	// its turn in a rolling upgrade reading linearizably.
	if req == nil {
		return nil, status.Error(codes.FailedPrecondition, "forward_wire_version_unsupported: missing request")
	}
	// The stamp must be a version this binary understands and must be at
	// least what the request's own contents need: a forward carrying nested
	// txn ops under an older stamp would otherwise be applied with a branch
	// missing.
	if req.carriesKey() && (!wireVersionUnderstood(req.WireVersion) || req.WireVersion < req.requiredWireVersion()) {
		s.warnForwardVersion(ctx, req.WireVersion)
		return nil, status.Errorf(codes.FailedPrecondition, "forward_wire_version_unsupported: received %d, require %d", req.WireVersion, req.requiredWireVersion())
	}
	s.mu.Lock()
	h := s.forwardHandler
	s.mu.Unlock()
	if h == nil {
		return nil, status.Error(codes.Unavailable, "leader not ready")
	}
	return h.HandleForward(ctx, req)
}

// warnForwardVersion names the follower a refused forward came from, at most
// once a minute. Mirrors the wal_format_unsupported warning: what an operator
// needs is the node to upgrade, not one line per rejected write.
func (s *Server) warnForwardVersion(ctx context.Context, version uint8) {
	now := time.Now().UnixNano()
	last := s.lastVersionWarnNano.Load()
	if now-last < int64(time.Minute) || !s.lastVersionWarnNano.CompareAndSwap(last, now) {
		return
	}
	from := "a follower"
	if p, ok := grpcpeer.FromContext(ctx); ok {
		from = p.Addr.String()
	}
	s.log.Warnf("peer: refusing forwarded writes from %s: it speaks forward wire version %d, this leader requires %d — upgrade the node",
		from, version, forwardWireVersion)
}

// ── entry ring buffer ─────────────────────────────────────────────────────────

// entryBuffer retains recent WAL entries so a follower that reconnects can be
// caught up from memory instead of resyncing.
//
// It is bounded by entry count and by bytes. The count alone says nothing
// about the memory held: entries carry their values, so the same 10 000-entry
// buffer is 40 MB of 4 KiB objects or 10 GB of 1 MiB ones, and a transaction
// counts as one entry however many values it carries. The byte budget is what
// actually bounds the leader's footprint; the count keeps the catch-up window
// from growing without end when entries are small.
type entryBuffer struct {
	entries  []*wal.Entry
	cap      int
	maxBytes int
	bytes    int
}

func newEntryBuffer(cap, maxBytes int) *entryBuffer {
	return &entryBuffer{cap: cap, maxBytes: maxBytes}
}

func (b *entryBuffer) push(e *wal.Entry) {
	b.entries = append(b.entries, e)
	b.bytes += e.MemSize()
	// Drop from the front until both bounds hold, always keeping the newest
	// entry: a follower asking for one larger than the whole budget is better
	// served by a resync than by a buffer that cannot hold anything.
	for len(b.entries) > 1 && (len(b.entries) > b.cap || (b.maxBytes > 0 && b.bytes > b.maxBytes)) {
		b.bytes -= b.entries[0].MemSize()
		// Clear the slot before dropping it: re-slicing forward leaves the
		// vacated pointers in the backing array, which would keep the entries
		// they point at alive until the array is reallocated.
		b.entries[0] = nil
		b.entries = b.entries[1:]
	}
}

func (b *entryBuffer) since(fromRev int64) ([]*wal.Entry, bool) {
	// fromRev is the next WAL sequence requested by the follower; the name is
	// retained to match the FollowRequest wire field.
	if len(b.entries) == 0 {
		return nil, true
	}
	minRev := b.entries[0].Sequence()
	if fromRev < minRev {
		return nil, false
	}
	for i, e := range b.entries {
		if e.Sequence() >= fromRev {
			out := make([]*wal.Entry, len(b.entries)-i)
			copy(out, b.entries[i:])
			return out, true
		}
	}
	return nil, true
}
