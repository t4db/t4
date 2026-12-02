package peer

import (
	"cmp"
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/t4db/t4/internal/wal"
)

// FollowerRetryInterval is the backoff between consecutive stream reconnect
// attempts. Exported so the leader's watchLoop can use the same value when
// computing how long to poll S3 after a follower disconnect.
const FollowerRetryInterval = 2 * time.Second

// A follower that lost an election dials the winner before the winner serves.
// Toward a leader not yet heard, the first quickRetries attempts come after
// firstRetryInterval, doubling (1.5 s in all), and don't count toward
// maxRetries, so a leader that never answers is given up on no sooner.
const (
	firstRetryInterval = 100 * time.Millisecond
	quickRetries       = 4
)

// LeaderLivenessTTL is the maximum age of a lock record's LastSeenNano for
// which a follower will back off from attempting TakeOver. The leader refreshes
// LastSeenNano at most every FollowerRetryInterval while it has connected
// followers, so a record younger than this means the leader was alive recently.
// Using 3× the touch interval gives tolerance for timing jitter and S3 latency.
const LeaderLivenessTTL = 3 * FollowerRetryInterval // 6 seconds

// HeartbeatInterval is how often the leader and each follower send each other
// a heartbeat on the Follow stream when both support it, unless set shorter
// (Server.SetHeartbeatInterval, Client.SetHeartbeatInterval). Several fit in
// a PromiseTTL, so one late heartbeat does not let a promise run out. Nodes
// of earlier releases assume it, so no leader may use a longer one.
const HeartbeatInterval = 250 * time.Millisecond

// HeartbeatTimeout is how long either side of a Follow stream waits without
// hearing anything from the other before it gives up on the stream. It
// catches partitions that drop packets without breaking the connection. It
// stays at the 2 s of earlier releases, whose heartbeats are 500 ms apart.
const HeartbeatTimeout = 2 * time.Second

// PromiseTTL is how long a follower promises, with each ACK, not to take
// over after receiving the leader heartbeat the ACK names. The leader counts
// the same promise from when it sent that heartbeat, so the promise it relies
// on ends first (docs/design/fast-takeover.md).
const PromiseTTL = 4 * HeartbeatInterval

// PromiseTTLOf returns the PromiseTTL of a leader sending heartbeats every
// heartbeat.
func PromiseTTLOf(heartbeat time.Duration) time.Duration { return 4 * heartbeat }

// errLeaderSilent ends a Follow attempt when the leader stopped sending
// heartbeats; the follower retries like after any other stream failure.
var errLeaderSilent = status.Error(codes.Unavailable, "leader heartbeat timeout")

// Client is the follower-side peer client.
//
// It maintains a single persistent gRPC ClientConn to the leader that is
// shared by both the WAL stream (Follow) and write forwarding (ForwardWrite).
// gRPC multiplexes both over a single HTTP/2 connection.
type Client struct {
	leaderAddr string
	nodeID     string
	maxRetries int                              // consecutive failures before ErrLeaderUnreachable (0 = unlimited)
	tlsCreds   credentials.TransportCredentials // nil = plaintext
	tp         trace.TracerProvider             // nil = inherit the global provider

	connMu sync.Mutex
	conn   *grpc.ClientConn // lazily initialised; nil after Close

	// leaderGone, if set, is consulted after each failed Follow attempt; see
	// SetLeaderGoneCheck.
	leaderGone func(context.Context) bool

	// takeoverAfter, if set, ends Follow once the leader has not been heard
	// for this long; see SetTakeoverAfter. Atomic: followOnce's watchdog can
	// still be reading it when the next Follow call sets it.
	takeoverAfter atomic.Int64 // time.Duration
	heartbeat     atomic.Int64 // time.Duration; 0 means HeartbeatInterval

	// leaderHeartbeats is set once the leader has sent a heartbeat. From
	// then on every Follow attempt expects them from the start, so an
	// attempt on a dead connection times out instead of hanging.
	leaderHeartbeats atomic.Bool

	// heardTerm and heardNano record the leader's term and when (local
	// clock) this follower last received a heartbeat from it.
	heardTerm atomic.Uint64
	heardNano atomic.Int64

	// promised is when this follower received the latest heartbeat it
	// promised on, from the leader of term heardTerm. Unlike heardNano it
	// keeps the monotonic reading: a wall-clock jump must not end a promise.
	promised atomic.Pointer[time.Time]

	// uploadedSeq is the last UploadedSeq the leader's heartbeats carried.
	uploadedSeq atomic.Int64

	// lastTerm returns the term of the follower's last WAL entry, sent with
	// each FollowRequest (SetLastTermFn).
	lastTerm atomic.Pointer[func() uint64]

	// visible receives the leader's Visible declarations (SetVisibleFn).
	visible atomic.Pointer[func(int64) error]

	log peerLogger
}

// NewClient creates a Client that will connect to leaderAddr.
// maxRetries is the number of consecutive connection failures before Follow
// returns ErrLeaderUnreachable. Use 0 for unlimited retries.
// tlsCreds may be nil for plaintext (only safe on a trusted network).
// tp propagates trace context on forwarded writes so a client span connects
// through to the leader's commit spans. A nil tp installs no stats handler:
// otelgrpc tags every RPC whether or not anything is sampled, and a follower
// forwards every write through this client. Pass otel.GetTracerProvider()
// explicitly to inherit the global provider.
func NewClient(leaderAddr, nodeID string, maxRetries int, tlsCreds credentials.TransportCredentials, log peerLogger, tp trace.TracerProvider) *Client {
	if log == nil {
		log = stdlibPeerLogger{}
	}
	return &Client{leaderAddr: leaderAddr, nodeID: nodeID, maxRetries: maxRetries, tlsCreds: tlsCreds, tp: tp, log: log}
}

// LastHeard returns the term of the leader this client last received a
// heartbeat from and when. term is 0 if it never received one.
func (c *Client) LastHeard() (term uint64, at time.Time) {
	nano := c.heardNano.Load()
	if nano == 0 {
		return 0, time.Time{}
	}
	return c.heardTerm.Load(), time.Unix(0, nano)
}

// SetLastHeard seeds LastHeard, for a client that replaces another one
// following the same leader.
func (c *Client) SetLastHeard(term uint64, at time.Time) {
	c.heardTerm.Store(term)
	c.heardNano.Store(at.UnixNano())
}

// Promised returns when this follower received the latest leader heartbeat
// it promised on, or the zero time if it never promised. It must not take
// over from that leader's term (LastHeard) within PromiseTTL of it.
func (c *Client) Promised() time.Time {
	if at := c.promised.Load(); at != nil {
		return *at
	}
	return time.Time{}
}

// SetPromised records a promise made on a heartbeat received at at, and
// seeds a client that replaces another one, as SetLastHeard does.
func (c *Client) SetPromised(at time.Time) {
	for {
		cur := c.promised.Load()
		if at.IsZero() || cur != nil && !at.After(*cur) || c.promised.CompareAndSwap(cur, &at) {
			return
		}
	}
}

// SetLastTermFn sets how the client reads the term of the last entry in the
// follower's WAL, which lets the leader check that the follower's log
// continues its own. It must describe the entry at the fromRev-1 the client
// asks from: the follower writes a batch to its WAL before it asks for more.
func (c *Client) SetLastTermFn(f func() uint64) { c.lastTerm.Store(&f) }

// SetVisibleFn makes the client ask the leader for Visible declarations
// and pass them to f: the follower then applies a batch once it is declared
// committed rather than on its Commit message, which precedes the leader's
// ACK wait (#442). With a leader that does not send them, batches are still
// applied on Commit through applyFn.
func (c *Client) SetVisibleFn(f func(seq int64) error) { c.visible.Store(&f) }

// UploadedSeq returns the sequence up to which the leader last reported
// object storage holds every entry, or 0 if it has not.
func (c *Client) UploadedSeq() int64 { return c.uploadedSeq.Load() }

// SetLeaderGoneCheck installs a check that Follow runs after each failed
// attempt. When it reports that the leader has left for good, Follow returns
// ErrLeaderShutdown at once instead of retrying a dead address. Must not be
// called while Follow runs.
func (c *Client) SetLeaderGoneCheck(f func(context.Context) bool) {
	c.leaderGone = f
}

// SetTakeoverAfter makes Follow return ErrLeaderUnreachable once a failed
// attempt finds the leader unheard for d, however few attempts that took. The
// caller decides with d when a takeover may succeed, rather than counting
// reconnect attempts toward it. Without a heartbeat ever heard, maxRetries
// alone decides.
func (c *Client) SetTakeoverAfter(d time.Duration) {
	c.takeoverAfter.Store(int64(d))
}

// SetHeartbeatInterval sets how often this follower sends heartbeats and
// checks that the leader is still heard.
func (c *Client) SetHeartbeatInterval(d time.Duration) {
	c.heartbeat.Store(int64(d))
}

func (c *Client) heartbeatInterval() time.Duration {
	return cmp.Or(time.Duration(c.heartbeat.Load()), HeartbeatInterval)
}

// Close releases the underlying gRPC connection.
func (c *Client) Close() {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

// resetConn drops the shared connection so the next call dials afresh. Used
// when the connection has gone silent: gRPC may not notice that it is dead.
func (c *Client) resetConn() {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}

// getConn returns the shared persistent ClientConn, creating it on first use.
func (c *Client) getConn() (*grpc.ClientConn, error) {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	if c.conn != nil {
		return c.conn, nil
	}
	creds := c.tlsCreds
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		// A txn entry is not bounded by size (a range delete expands on the
		// leader), and one the follower cannot receive stalls it for good.
		grpc.WithDefaultCallOptions(grpc.ForceCodec(Codec{}), grpc.MaxCallRecvMsgSize(math.MaxInt32)),
	}
	if c.tp != nil {
		dialOpts = append(dialOpts, grpc.WithStatsHandler(
			otelgrpc.NewClientHandler(otelgrpc.WithTracerProvider(c.tp))))
	}
	conn, err := grpc.NewClient(c.leaderAddr, dialOpts...)
	if err != nil {
		return nil, err
	}
	c.conn = conn
	return conn, nil
}

// Follow streams WAL entries from the leader starting at fromRev. Despite the
// historical name, fromRev is the next WAL sequence to request. The leader
// may send entry messages ahead of its own local WAL fsync; followers stage
// those entries in memory and only make them durable/visible after a matching
// commit message arrives. On commit, the follower appends the committed batch
// to its WAL, ACKs the highest committed sequence back to the leader, then
// applies the batch locally.
//
// Follow reconnects on transient errors. It returns:
//   - ctx.Err() on context cancellation.
//   - ErrResyncRequired when the leader's buffer no longer covers fromRev.
//   - ErrLeaderUnreachable after maxRetries consecutive connection failures.
//   - ErrLeaderShutdown when the leader sent a graceful shutdown signal.
//   - an error wrapping wal.ErrUnknownOp when the leader sent an entry this
//     binary cannot apply (the leader runs a newer, incompatible release).
func (c *Client) Follow(ctx context.Context, fromRev int64, walFn func([]wal.Entry) error, applyFn func([]wal.Entry) error) error {
	consecutiveFailures, quick := 0, 0
	for {
		nextSeq, err := c.followOnce(ctx, fromRev, walFn, applyFn)

		if ctx.Err() != nil {
			return ctx.Err()
		}
		if IsResyncRequired(err) {
			c.log.Errorf("peer: leader requires resync from rev=%d: %v", fromRev, err)
			return err
		}
		if IsLeaderStale(err) {
			return err // the caller finds the current leader
		}
		// Not transient: retrying would eventually surface as
		// ErrLeaderUnreachable and trigger a takeover attempt by a node that
		// cannot understand the leader's WAL.
		if errors.Is(err, wal.ErrUnknownOp) {
			return err
		}
		// Leader is shutting down: skip retry wait and signal caller to elect now.
		if IsLeaderShutdown(err) {
			c.log.Infof("peer: leader sent graceful shutdown — starting election immediately")
			return err
		}

		_, heard := c.LastHeard()
		quickRetry := false
		switch {
		case nextSeq > fromRev:
			consecutiveFailures = 0
		case heard.IsZero() && quick < quickRetries:
			quick++
			quickRetry = true
		default:
			consecutiveFailures++
		}
		fromRev = nextSeq

		if consecutiveFailures > 0 && c.leaderGone != nil && c.leaderGone(ctx) {
			c.log.Infof("peer: leader %s has left — starting election immediately", c.leaderAddr)
			return ErrLeaderShutdown
		}

		if c.maxRetries > 0 && consecutiveFailures >= c.maxRetries {
			c.log.Debugf("peer: leader unreachable after %d attempts", consecutiveFailures)
			return ErrLeaderUnreachable
		}
		wait := FollowerRetryInterval
		if quickRetry {
			wait = firstRetryInterval << (quick - 1)
			// A fresh connection: gRPC would fail the attempt fast while it
			// backs off from the last failed dial, a full second at first.
			c.resetConn()
		}
		takeoverAfter := time.Duration(c.takeoverAfter.Load())
		// Even after a stream that made progress: the watchdog may have ended
		// it because the leader went unheard for takeoverAfter.
		if takeoverAfter > 0 && !heard.IsZero() {
			left := takeoverAfter - time.Since(heard)
			if left <= 0 {
				c.log.Debugf("peer: leader unheard for %v after %d attempts", time.Since(heard).Round(time.Millisecond), consecutiveFailures)
				return ErrLeaderUnreachable
			}
			// Retry no later than the moment a takeover may succeed.
			wait = min(wait, left)
		}

		c.log.Debugf("peer: stream error (attempt %d): %v", consecutiveFailures, err)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// followOnce makes one streaming attempt using the shared connection.
// walFn must durably append a committed batch to the follower's local WAL.
// applyFn updates follower local state after the ACK has been sent.
// Returns the next fromRev (highest committed sequence + 1) on any error.
func (c *Client) followOnce(ctx context.Context, fromRev int64, walFn func([]wal.Entry) error, applyFn func([]wal.Entry) error) (int64, error) {
	conn, err := c.getConn()
	if err != nil {
		return fromRev, err
	}

	// Cancel the stream context on return so the receiver goroutine below
	// exits cleanly when followOnce returns for any reason.
	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()

	// msgC buffers entry and commit messages received from the stream.
	msgC := make(chan *WalEntryMsg, 512)

	// Once this leader is known to send heartbeats, a watchdog cancels the
	// attempt when it goes silent. It runs from before the stream opens:
	// on a dead connection opening the stream can block too.
	var lastRecv atomic.Int64 // unix nanos of the last message from the leader; 0 until the first
	streamStart := time.Now()
	var silentFor atomic.Int64 // how long the leader was unheard when the watchdog fired; 0 until then
	go func() {
		t := time.NewTicker(c.heartbeatInterval())
		defer t.Stop()
		for {
			select {
			case <-t.C:
				// Buffered messages mean the leader was heard; the main
				// loop below just has not caught up with them yet.
				ref := streamStart
				if heard := lastRecv.Load(); heard != 0 {
					ref = time.Unix(0, heard)
				}
				if c.leaderHeartbeats.Load() && len(msgC) == 0 && time.Since(ref) > HeartbeatTimeout {
					silentFor.Store(int64(time.Since(ref)))
					streamCancel()
					return
				}
				// A reconnect attempt that has not reached the leader by the
				// takeover delay ends there, so Follow can give up on time.
				takeoverAfter := time.Duration(c.takeoverAfter.Load())
				if _, at := c.LastHeard(); takeoverAfter > 0 && !at.IsZero() && len(msgC) == 0 &&
					time.Since(at) >= takeoverAfter {
					silentFor.Store(int64(time.Since(at)))
					streamCancel()
					return
				}
			case <-streamCtx.Done():
				return
			}
		}
	}()
	// silenced turns an error caused by the watchdog into errLeaderSilent
	// and drops the connection, which gRPC may not know is dead.
	silenced := func(err error) error {
		if silentFor.Load() == 0 || ctx.Err() != nil {
			return err
		}
		c.log.Warnf("peer: no heartbeat from leader %s for %v — reconnecting", c.leaderAddr,
			time.Duration(silentFor.Load()).Round(time.Millisecond))
		c.resetConn()
		return errLeaderSilent
	}

	req := &FollowRequest{
		FromRevision: fromRev,
		NodeID:       c.nodeID,
		Heartbeats:   true,
		WALFormat:    wal.WALFormatVersion,
		Promises:     true,
	}
	// Terms start at 1: zero means a store too old to record its last term,
	// which the leader cannot verify and must not take for divergence.
	if f := c.lastTerm.Load(); f != nil {
		if t := (*f)(); t > 0 {
			req.LastTerm, req.Proto = t, 1
		}
	}
	visibleFn := c.visible.Load()
	req.Visible = visibleFn != nil
	stream, err := NewWalStreamClient(conn).Follow(streamCtx, req)
	if err != nil {
		return fromRev, silenced(err)
	}

	c.log.Infof("peer: connected to leader %s (fromRev=%d)", c.leaderAddr, fromRev)

	// ACKs double as this follower's heartbeats: every HeartbeatInterval it
	// repeats its latest ACK, which the leader treats as a no-op. It sends
	// them only while it hears the leader, so the leader hearing this
	// follower proves the follower heard it less than HeartbeatTimeout
	// earlier; the leader's lease relies on that. Each ACK also promises on
	// the latest stamped heartbeat (PromiseTTL), recorded before it is sent.
	// gRPC forbids concurrent sends on one stream, hence sendMu.
	var sendMu sync.Mutex
	var ackedSeq atomic.Int64
	ackedSeq.Store(fromRev - 1)
	var stamp atomic.Pointer[heartbeatStamp] // latest stamped heartbeat on this stream
	// answerC asks for an ACK at once: a stamped heartbeat is answered when
	// it arrives, so the promise the leader holds is as fresh as it can be.
	answerC := make(chan struct{}, 1)
	sendAck := func(seq int64) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		var promise int64
		if hb := stamp.Load(); hb != nil {
			promise = hb.sent
			c.SetPromised(hb.at)
		}
		return stream.SendAck(seq, promise)
	}
	go func() {
		t := time.NewTicker(c.heartbeatInterval())
		defer t.Stop()
		for {
			select {
			case <-t.C:
				heard := lastRecv.Load()
				if heard == 0 || time.Since(time.Unix(0, heard)) >= HeartbeatTimeout {
					continue
				}
				if err := sendAck(ackedSeq.Load()); err != nil {
					return
				}
			case <-answerC:
				if err := sendAck(ackedSeq.Load()); err != nil {
					return
				}
			case <-streamCtx.Done():
				return
			}
		}
	}()

	recvErrC := make(chan error, 1)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				recvErrC <- err
				return
			}
			lastRecv.Store(time.Now().UnixNano())
			if msg.Shutdown {
				recvErrC <- ErrLeaderShutdown
				return
			}
			if msg.Heartbeat {
				c.leaderHeartbeats.Store(true)
				c.heardTerm.Store(msg.Term)
				now := time.Now()
				c.heardNano.Store(now.UnixNano())
				if msg.Sent > 0 {
					stamp.Store(&heartbeatStamp{sent: msg.Sent, at: now})
					select {
					case answerC <- struct{}{}:
					default:
					}
				}
				if msg.UploadedSeq > 0 {
					c.uploadedSeq.Store(msg.UploadedSeq)
				}
				continue
			}
			select {
			case msgC <- msg:
			case <-streamCtx.Done():
				recvErrC <- streamCtx.Err()
				return
			}
		}
	}()

	var staged []wal.Entry
	// A leader that sends Visible declarations sends one first; until then
	// (and with an older leader, for good) a batch is applied on its Commit.
	visibleMode, first := false, true
	for {
		// Block until at least one message or an error.
		var msg *WalEntryMsg
		select {
		case msg = <-msgC:
		case err := <-recvErrC:
			return fromRev, silenced(err)
		}

		// Drain any additional messages already buffered so we can process
		// one or more commit notifications in a single pass.
		msgs := []*WalEntryMsg{msg}
	drain:
		for {
			select {
			case msg = <-msgC:
				msgs = append(msgs, msg)
			default:
				break drain
			}
		}

		for _, msg := range msgs {
			if first {
				first = false
				visibleMode = msg.Visible && visibleFn != nil
			}
			if msg.Visible {
				if visibleMode {
					if err := (*visibleFn)(msg.CommitRevision); err != nil {
						return fromRev, err
					}
				}
				continue
			}
			if !msg.Commit {
				e := MsgToEntry(msg)
				// Reject before staging so an op this binary cannot apply never
				// reaches the local WAL.
				if err := wal.ValidateEntry(&e); err != nil {
					return fromRev, err
				}
				staged = append(staged, e)
				continue
			}
			startRev := msg.CommitStartRevision
			if startRev == 0 {
				startRev = msg.CommitRevision
			}
			if msg.CommitRevision < fromRev {
				continue
			}
			drop := 0
			for drop < len(staged) && staged[drop].Sequence() < startRev {
				drop++
			}
			if drop > 0 {
				staged = staged[drop:]
			}

			cut := 0
			for cut < len(staged) && staged[cut].Sequence() <= msg.CommitRevision {
				cut++
			}
			if cut == 0 || staged[0].Sequence() != startRev || staged[cut-1].Sequence() != msg.CommitRevision {
				return fromRev, ErrResyncRequired
			}
			batch := staged[:cut]
			batchStartRev := startRev
			if batch[0].Sequence() != batchStartRev {
				return fromRev, ErrResyncRequired
			}
			for i, e := range batch {
				if e.Sequence() != batchStartRev+int64(i) {
					return fromRev, ErrResyncRequired
				}
			}
			if err := walFn(batch); err != nil {
				return batchStartRev, err
			}
			if batch[len(batch)-1].Sequence()+1 > fromRev {
				fromRev = batch[len(batch)-1].Sequence() + 1
			}
			if err := sendAck(batch[len(batch)-1].Sequence()); err != nil {
				return fromRev, silenced(err)
			}
			ackedSeq.Store(batch[len(batch)-1].Sequence())
			if !visibleMode {
				if err := applyFn(batch); err != nil {
					return fromRev, err
				}
			}
			staged = staged[cut:]
		}
	}
}

// GoodBye notifies the leader that this follower is shutting down gracefully.
// The leader will skip split-brain fencing when this follower's stream closes.
// Best-effort: errors are logged but not returned.
func (c *Client) GoodBye(ctx context.Context) {
	conn, err := c.getConn()
	if err != nil {
		c.log.Warnf("peer: goodbye: connect: %v", err)
		return
	}
	if _, err := NewWalStreamClient(conn).GoodBye(ctx, &GoodByeRequest{NodeID: c.nodeID}); err != nil {
		c.log.Warnf("peer: goodbye: rpc: %v", err)
	}
}

// ForwardWrite sends a write operation to the leader and returns its response.
// This is a unary RPC over the same connection as the WAL stream.
func (c *Client) ForwardWrite(ctx context.Context, req *ForwardRequest) (*ForwardResponse, error) {
	conn, err := c.getConn()
	if err != nil {
		return nil, err
	}
	return NewWalStreamClient(conn).Forward(ctx, req)
}

// heartbeatStamp is a stamped leader heartbeat as a follower received it.
type heartbeatStamp struct {
	sent int64     // the leader's Sent stamp
	at   time.Time // when it arrived
}
