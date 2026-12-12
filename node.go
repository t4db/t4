package t4

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/t4db/t4/internal/checkpoint"
	"github.com/t4db/t4/internal/election"
	"github.com/t4db/t4/internal/metrics"
	"github.com/t4db/t4/internal/peer"
	istore "github.com/t4db/t4/internal/store"
	"github.com/t4db/t4/internal/wal"
	"github.com/t4db/t4/pkg/object"
)

// Sentinel errors.
var (
	ErrKeyExists      = errors.New("t4: key already exists")
	ErrNotLeader      = errors.New("t4: this node is not the leader; writes are rejected")
	ErrNoLeader       = errors.New("t4: no leader")
	ErrClosed         = errors.New("t4: node is closed")
	ErrCompacted      = istore.ErrCompacted
	ErrFutureRevision = istore.ErrFutureRevision
	// ErrTimeout is returned for a write forwarded to the leader that ended
	// without the leader's answer although its caller did not give up: the
	// leader may or may not have applied it.
	ErrTimeout = errors.New("t4: request timed out")
	// ErrMetaDisabled is returned by meta keyspace writes before the cluster
	// has been upgraded to a WAL format that supports them.
	ErrMetaDisabled = errors.New("t4: meta keyspace is not enabled for this database")

	// ErrTxnGuard is returned by Node.Txn when one of the request's Guards
	// does not hold. Nothing was written.
	ErrTxnGuard = errors.New("t4: txn guard does not hold")

	// ErrTxnTooDeep is returned by Node.Txn when TxnNested ops nest deeper
	// than MaxTxnDepth. Nothing was written.
	ErrTxnTooDeep = errors.New("t4: too many operations in txn request")
)

// TxnCondTarget identifies which field of a key's metadata is compared.
type TxnCondTarget uint8

const (
	TxnCondMod     TxnCondTarget = iota // compare ModRevision
	TxnCondVersion                      // compare Version (write count; 0 = does not exist)
	TxnCondCreate                       // compare CreateRevision
	TxnCondValue                        // compare Value bytes
	TxnCondLease                        // compare Lease ID
	// TxnCondMetaExists compares whether Key exists in the meta keyspace,
	// using Version: 1 if it exists, 0 if it does not.
	TxnCondMetaExists
)

// TxnCondResult is the comparison operator for a TxnCondition.
type TxnCondResult uint8

const (
	TxnCondEqual    TxnCondResult = iota
	TxnCondNotEqual               //nolint:deadcode
	TxnCondGreater
	TxnCondLess
)

// TxnCondition is one predicate in a transaction's If clause.
// All conditions in a TxnRequest are evaluated atomically under the write
// lock; no revision can change between evaluating the first and last condition.
type TxnCondition struct {
	Key    string
	Target TxnCondTarget
	Result TxnCondResult
	// Exactly one of the following is used, depending on Target:
	ModRevision    int64
	CreateRevision int64
	Version        int64 // number of writes to key; 0 means key does not exist
	Value          []byte
	Lease          int64
}

// TxnOpType identifies the kind of operation within a transaction branch.
type TxnOpType uint8

const (
	TxnPut        TxnOpType = iota // upsert
	TxnDelete                      // unconditional delete
	TxnMetaPut                     // set a meta keyspace key (see Node.MetaPut)
	TxnMetaDelete                  // delete a meta keyspace key (see Node.MetaDelete)
	// TxnDeleteLease deletes every key attached to Lease when the txn
	// commits, as etcd's lease revoke does. Key is unused. The keys are found
	// under the write lock, so a key attached by a concurrent write is
	// deleted with the others, and one a concurrent write detached is not.
	TxnDeleteLease
	// TxnNested evaluates the transaction in Txn and applies the ops of
	// whichever of its branches its own Conditions select, as etcd's
	// RequestOp_RequestTxn does. Key, Value and Lease are unused.
	//
	// The nested conditions are evaluated in the same atomic step as the
	// enclosing transaction's, against the same state, so a nested
	// compare-and-set is as atomic as a top-level one. Nesting is bounded by
	// MaxTxnDepth.
	TxnNested
)

// TxnOp is one write operation in a transaction's Then or Else branch.
type TxnOp struct {
	Type  TxnOpType
	Key   string
	Value []byte
	Lease int64
	// RangeEnd, with Type TxnDelete, deletes every key in [Key, RangeEnd)
	// instead of the single key Key. A RangeEnd of "\x00" means no upper
	// bound, as in etcd. Empty is a single-key delete.
	//
	// The keys are found under the write lock, like TxnDeleteLease's, so a
	// key a concurrent write adds to the range is deleted with the others
	// and one it removes is not. A range matching more than 65535 keys is
	// refused rather than held under that lock: use Node.Delete range by
	// range, or DeleteRange on the etcd API, which commits in batches.
	RangeEnd string
	// Txn is the nested transaction evaluated when Type is TxnNested, and is
	// nil for every other type.
	Txn *TxnRequest
}

// MaxTxnDepth is the deepest a TxnNested chain may go before Node.Txn
// refuses the transaction with ErrTxnTooDeep. A top-level transaction is
// depth 0.
//
// etcd has no depth setting of its own: its request check passes the
// remaining op budget down into each nested transaction, and since a nested
// transaction is itself an op, the budget falls by at least one per level —
// so depth there is bounded by --max-txn-ops, 128 by default. This matches
// that bound, which means any nesting etcd accepts out of the box T4 accepts
// too. It is deliberately not configurable: clients cannot negotiate it, so
// a setting would make compatibility depend on a flag, and the limit exists
// to bound recursion rather than to be tuned.
const MaxTxnDepth = 128

// TxnRequest is the input to Node.Txn.
// If all Conditions are met the Success ops are applied atomically; otherwise
// the Failure ops are applied atomically (may be empty for a read-only else).
type TxnRequest struct {
	// Guards must all hold for the txn to run at all. If one does not, it
	// writes nothing and Node.Txn returns ErrTxnGuard. They are evaluated in
	// the same atomic step as Conditions.
	Guards     []TxnCondition
	Conditions []TxnCondition
	Success    []TxnOp
	Failure    []TxnOp
}

// TxnResponse is returned by Node.Txn.
type TxnResponse struct {
	Succeeded   bool                // true if all Conditions were satisfied
	Revision    int64               // revision assigned to the write, or current revision if no-op
	DeletedKeys map[string]struct{} // set of keys actually removed by the txn's write ops
	// Nested holds one result per TxnNested op in the branch that was taken,
	// in the order those ops appear. It is nil when the branch nests nothing.
	Nested []TxnResult
}

// TxnResult is the outcome of one nested transaction.
type TxnResult struct {
	Succeeded bool // true if the nested transaction's own Conditions were satisfied
	// Nested holds the results of the nested transactions within the branch
	// this one took.
	Nested []TxnResult
}

// nodeRole identifies whether the node is leader, follower, or single-node.
type nodeRole int32

const (
	roleSingle   nodeRole = iota // ObjectStore nil or PeerListenAddr empty
	roleLeader                   // elected leader
	roleFollower                 // following a remote leader
)

// Node is the top-level T4 instance.
//
// Single-node mode (PeerListenAddr == ""):
//
//	Writes: WAL.Append (fsync) → store.Apply → notify watchers
//	Background: WAL segments uploaded to S3, periodic checkpoints
//
// Leader mode:
//
//	Same as single-node, plus fan-out to followers via peer gRPC stream.
//	Holds the S3 leader lock; watches it infrequently for supersession.
//
// Follower mode:
//
//	Reads are served locally. Writes are forwarded to the leader via the
//	peer gRPC channel and the response is returned transparently to the caller.
//	After persistent stream failure, attempts a TakeOver election.
//
// writeReq is a single write request sent to the commit loop.
type writeReq struct {
	entry wal.Entry
	done  chan error
	ctx   context.Context

	// Commit-loop phase timings. The commit loop fills these before signalling
	// done; await reads them only after receiving from done, so the channel
	// establishes the happens-before and no lock is needed.
	//
	// These are plain values, never spans. The spans describing them are built
	// in await, which owns the parent span, so no span object crosses the
	// goroutine boundary and none can be left un-ended by a commit-loop path.
	walStart, walEnd       time.Time
	quorumStart, quorumEnd time.Time
	batchSize              int

	// metaToken owns this request's entries in Node.pendingMeta (0 = none).
	metaToken uint64
}

func newWriteReq(ctx context.Context, e wal.Entry) *writeReq {
	return &writeReq{entry: e, done: make(chan error, 1), ctx: ctx}
}

// pendingMeta tracks an in-flight meta write so that meta existence
// conditions evaluated under n.mu see writes not yet applied to Pebble. token
// identifies the write request that owns the entry (writeReq.metaToken).
type pendingMeta struct {
	token   uint64
	deleted bool
}

// pendingKV tracks an in-flight write that has been assigned a revision and
// queued to the commit loop but not yet applied to Pebble. Reads under n.mu
// check this map first so concurrent writes to the same key see each other's
// in-progress state.
type pendingKV struct {
	rev     int64
	deleted bool             // true for pending deletes
	kv      *istore.KeyValue // valid when !deleted
}

type Node struct {
	cfg  Config
	log  Logger
	cp   *checkpoint.Manager
	term uint64

	db  atomic.Pointer[istore.Store]
	wal WALWriter // non-nil on leader/single; non-nil on follower (local WAL, no uploader)

	// renewals holds client lease renewals while this node leads.
	renewals leaseRenewals

	// mu serialises all leader writes for CAS safety and role transitions.
	mu sync.Mutex

	// fenceMu is a read-write mutex used to briefly pause leader writes while
	// the node verifies it is still the elected leader (after a follower
	// disconnects). Write methods hold RLock for their full duration; the
	// watchLoop holds Lock while performing the S3 lock check so that writes
	// are drained and no new ones start until the check completes.
	fenceMu sync.RWMutex

	// nextRev is the last revision assigned to a write. Incremented under mu
	// before the entry is sent to the commit loop. Replaces n.db.Load().CurrentRevision()+1
	// on the write path so that in-flight entries have distinct revisions.
	nextRev int64

	// sharedRev is the highest revision of a batch this leader has sent
	// followers as committed. A follower may apply and serve it before this
	// leader has its ACKs and applies it, so a linearizable read here must
	// wait until this node has applied it too.
	sharedRev atomic.Int64

	// nextSeq is the last WAL/peer-stream identity committed by this node.
	// The commit loop assigns IDs immediately before WAL append and advances it
	// only after successful apply, so canceled requests cannot create holes.
	nextSeq int64

	// pending holds in-flight writes that have been assigned a revision but
	// not yet applied to Pebble. Protected by mu.
	pending map[string]pendingKV

	// batchDone is closed and replaced each time the commit loop resolves a
	// batch, after clearing its pending entries; abortedBatches counts the
	// batches that failed after their revisions were assigned. Both guarded
	// by mu. A transaction whose conditions read a pending entry waits on
	// them for that write's outcome (see awaitObservedWrites).
	batchDone      chan struct{}
	abortedBatches uint64
	// resolvedMetaToken is the highest meta write token whose batch has
	// committed or failed. Tokens are issued in the order writes are queued
	// and batches resolve in that order, so every token up to it is resolved.
	// Guarded by mu.
	resolvedMetaToken uint64
	// metaGenesisDone is closed once Open has fixed the meta mode of a new
	// database (see initMetaAtGenesis). Until then a leader holds back the
	// sequence followers ask for to learn the mode.
	metaGenesisDone chan struct{}
	// pendingMeta holds in-flight meta keyspace writes; metaTokenSeq issues
	// their tokens. Protected by mu.
	pendingMeta  map[string]pendingMeta
	metaTokenSeq uint64

	// writeC is the channel to the commit loop (group-commit WAL + Pebble apply).
	// Only used when the node is leader or single.
	writeC chan *writeReq

	// leader-only
	peerSrv  *peer.Server
	peerLis  net.Listener
	peerGRPC *grpc.Server

	// follower-only (WAL stream); owned exclusively by followLoop after startup.
	peerCli *peer.Client

	// follower-only (write forwarding); updated atomically when leader changes.
	leaderCli atomic.Pointer[peer.Client]

	// flog is the follower's log beyond what it applied (follower_log.go).
	flog followerLog

	// lease is this node's last successful lock write as leader (see
	// lease.go); nil until it first holds the lock.
	lease atomic.Pointer[leaseGrant]
	// leasePeers is the peer server whose followers the lease depends on;
	// nil unless leader.
	leasePeers atomic.Pointer[peer.Server]
	// fenceSeq is the sequence covered by the CommittedRev of this leader's
	// last lock write; termStartSeq the last sequence it held when its term
	// began. fence and fenceReqC coordinate fence moves (see lease.go).
	fenceSeq     atomic.Int64
	termStartSeq atomic.Int64
	fence        fenceState
	fenceReqC    chan struct{}
	// objectStoreComplete is set by the commit loop while object storage
	// holds every write this leader acknowledged; lockObjectStoreComplete is
	// what the lock's ObjectStoreComplete may say: true from any attempt to
	// write true (it may land though the write reports an error), false only
	// once a write of false succeeded. A write is acknowledged only while they
	// agree (docs/design/takeover-fence.md).
	objectStoreComplete     atomic.Bool
	lockObjectStoreComplete atomic.Bool
	// inSync is the followers whose promises the lease depends on: those
	// the lock may list (see lease.go). Sorted; nil while none.
	inSync atomic.Pointer[peer.PromiseSet]

	entriesSinceCheckpoint int64

	// queued counts the writes sent to the commit loop that it has not
	// finished yet (enqueue, finish, waitQueued).
	queued                 sync.WaitGroup
	checkpointTriggerC     chan struct{}         // non-nil when CheckpointEntries > 0; signals entry-count-based checkpoint
	checkpointMu           sync.Mutex            // serializes checkpoints and checkpoint GC; taken before fenceMu
	sstSweepMarks          map[string]struct{}   // SSTs the last sweep found unreferenced; guarded by checkpointMu
	sstSweepTerm           uint64                // term sstSweepMarks was collected under; guarded by checkpointMu
	shutdownWait           time.Duration         // how long graceful shutdown waits for an in-flight checkpoint, and then for queued writes
	sstUploader            *istore.SSTUploader   // non-nil when ObjectStore is set; streams SSTs to S3
	compactSubmitted       int64                 // highest compaction this leader submitted; guarded by mu
	pebbleOpts             []istore.PebbleOption // options every Pebble this node opens uses
	lastRevisionSampleUnix int64                 // unix nano timestamp of newest local revision/time sample
	tracer                 trace.Tracer

	// bgCtx is cancelled by cancelBg — either on Close() or when a lock renewal
	// detects that this node has been superseded as leader. When cancelled with
	// leaderCli still nil, the node is shutting down or has been fenced; reads
	// must return an error instead of serving data from stale local Pebble.
	bgCtx    context.Context
	cancelBg context.CancelFunc

	// stopped is closed once the node stops serving, by Close or on its own
	// (see Done). stopErr says why it stopped on its own; it is written
	// before stopped is closed and never after.
	stopped chan struct{}
	stopErr error

	bgWg   sync.WaitGroup // tracks long-running background goroutines (followLoop, checkpointLoop)
	readMu sync.RWMutex   // held RLock by in-flight reads; Lock taken by Close to drain them

	// The fields below are narrower than a pointer, and they are grouped here
	// for that reason alone rather than by what they do. Scattered among the
	// pointer-width fields they cost 19 bytes of interior padding, which puts
	// Node at 1040 bytes and so in the 1152-byte size class; together they
	// cost 3 and Node fits 1024 exactly. None of them is 64 bits wide, so none
	// needs the alignment a 64-bit atomic would.
	role          atomic.Int32 // stores nodeRole values; use loadRole/storeRole
	metaModeCache atomic.Int32 // caches the meta keyspace mode once known (see metaMode)
	closed        atomic.Bool
	tracing       bool      // Config.TracerProvider was set
	stopOnce      sync.Once // guards the close of stopped
	closeOnce     sync.Once // guards Close
}

func (n *Node) loadRole() nodeRole   { return nodeRole(n.role.Load()) }
func (n *Node) storeRole(r nodeRole) { n.role.Store(int32(r)) }

func (n *Node) observeTerm(term uint64) {
	n.mu.Lock()
	if term > n.term {
		n.term = term
	}
	n.mu.Unlock()
}

func (n *Node) currentTerm() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.term
}

func applyObjectStoreEncryption(cfg *Config) error {
	if cfg.ObjectStoreEncryption == nil {
		return nil
	}
	if cfg.ObjectStoreEncryption.KeyProvider == nil {
		return fmt.Errorf("t4: object store encryption key provider is nil")
	}
	kp := cfg.ObjectStoreEncryption.KeyProvider
	wrap := func(s object.Store) object.Store {
		if s == nil {
			return nil
		}
		return object.NewEncryptedStore(s, kp)
	}
	cfg.ObjectStore = wrap(cfg.ObjectStore)
	cfg.AncestorStore = wrap(cfg.AncestorStore)
	if cfg.BranchPoint != nil {
		cfg.BranchPoint.SourceStore = wrap(cfg.BranchPoint.SourceStore)
	}
	if cfg.RestorePoint != nil && cfg.RestorePoint.Store != nil {
		wrapped := object.NewEncryptedStore(cfg.RestorePoint.Store, kp)
		vs, ok := wrapped.(object.VersionedStore)
		if !ok {
			return fmt.Errorf("t4: encrypted object-store restore source does not support versioned reads")
		}
		cfg.RestorePoint.Store = vs
	}
	return nil
}

// startupObjectStoreProbeTimeout bounds how long a single node with local data
// waits for the object store at startup before starting without it.
const startupObjectStoreProbeTimeout = 15 * time.Second

// conditionalProbeTimeout bounds the conditional-write probe. It is a handful
// of small round trips, and a store slow enough to exceed this leaves the
// question unanswered rather than answered badly.
const conditionalProbeTimeout = 30 * time.Second

// ErrConditionalWritesIgnored is returned by Open when the object store does
// not enforce the conditional writes a cluster's leader election depends on.
// It is returned only for a multi-node configuration, and only when the store
// was observed to ignore or reject a precondition, never when the probe could
// not reach a conclusion.
var ErrConditionalWritesIgnored = errors.New("t4: the object store does not enforce conditional writes")

// checkConditionalWrites refuses a cluster whose object store would not keep
// two leaders apart.
//
// A single node is left running with a warning. It is the only writer of its
// own lock and manifest, so nothing races it for them, and refusing to start
// would take down a working deployment over a guarantee it is not relying on.
// What it does lose is the promise that a WAL segment already in the store is
// never overwritten, which is why this is loud rather than silent.
func checkConditionalWrites(cfg Config, log Logger) error {
	ctx, cancel := context.WithTimeout(context.Background(), conditionalProbeTimeout)
	defer cancel()

	support, err := object.ProbeConditional(ctx, cfg.ObjectStore, cfg.NodeID)
	if err != nil {
		// Unknown, not unsafe: a probe that could not run says nothing about
		// the store, and failing startup on it would make an object-store
		// hiccup an outage.
		log.Warnf("t4: could not check whether the object store enforces conditional writes (%v); "+
			"continuing. A store that accepts If-None-Match or If-Match and ignores them cannot keep "+
			"two leaders apart — see the object-store requirements in the operations guide", err)
		return nil
	}
	// A store that offers no conditional writes is not what this check is for.
	// election.Lock detects that itself and uses its unconditional fallback,
	// and refusing here would stop an embedder's custom Store from running a
	// cluster it has been running all along. Say that the safety the lock
	// normally has is absent, and leave the decision where it was.
	if !support.Offered {
		if cfg.PeerListenAddr != "" {
			log.Warnf("t4: the object store offers no conditional writes (%s), so leader election "+
				"falls back to an unconditional write and a read-back. That narrows the window for "+
				"two leaders rather than closing it — see the object-store requirements in the "+
				"operations guide", support.Detail)
		} else {
			log.Debugf("t4: the object store offers no conditional writes (%s); a single node does "+
				"not need them", support.Detail)
		}
		return nil
	}
	if support.Enforced() {
		return nil
	}

	if cfg.PeerListenAddr != "" {
		return fmt.Errorf("%w: %s. Leader election cannot be made safe on this store: T4 reads the "+
			"lock and writes it back conditionally, so a store that does not refuse the write reports "+
			"a race as a win and two nodes can serve as leader at once. Use a store that enforces "+
			"conditional PUTs, or run a single node (without --peer-listen)",
			ErrConditionalWritesIgnored, support.Detail)
	}
	log.Warnf("t4: the object store does not enforce conditional writes: %s. This single node is the "+
		"only writer of its lock and manifest, so it starts anyway, but a WAL segment already in the "+
		"store may be overwritten, and this store cannot host a multi-node cluster", support.Detail)
	return nil
}

// Open creates and starts a Node.
func Open(cfg Config) (*Node, error) {
	cfg.setDefaults()
	if cfg.LeaderWatchInterval < minLeaderWatchInterval {
		return nil, fmt.Errorf("t4: LeaderWatchInterval %v is below the minimum of %v", cfg.LeaderWatchInterval, minLeaderWatchInterval)
	}
	if cfg.HeartbeatInterval < minHeartbeatInterval || cfg.HeartbeatInterval > heartbeatInterval {
		return nil, fmt.Errorf("t4: HeartbeatInterval %v is outside %v to %v", cfg.HeartbeatInterval, minHeartbeatInterval, heartbeatInterval)
	}

	log := cfg.Logger
	cp := checkpoint.New(log)
	if cfg.PeerListenAddr == "" {
		// Single-node mode: no other node writes the manifest.
		cp.SetSingleWriter()
	}

	// Register all t4 metrics on the configured registerer.
	// When nil, metrics.Register falls back to prometheus.DefaultRegisterer.
	metrics.Register(cfg.MetricsRegisterer)

	if err := applyObjectStoreEncryption(&cfg); err != nil {
		return nil, err
	}

	// Wrap the object store with Prometheus instrumentation so every S3
	// operation is counted and timed without scattering metrics calls
	// throughout the codebase.
	if cfg.ObjectStore != nil {
		cfg.ObjectStore = object.NewInstrumentedStore(cfg.ObjectStore)
	}

	pebbleDir := filepath.Join(cfg.DataDir, "db")
	walDir := filepath.Join(cfg.DataDir, "wal")

	var (
		startRev int64
		term     uint64 = 1
	)
	// inheritedSSTs is populated during BranchPoint restore: maps SST filename
	// to the source store's S3 key.  Applied to the SSTUploader after open.
	var inheritedSSTs map[string]string

	// A single node that already has local data does not need the object
	// store to start: its local data is authoritative, and the object store
	// only receives copies of it. If the store is unreachable, start from
	// local data instead of failing, so that a restart during an object-store
	// outage does not take the node down. WAL segments and checkpoints are
	// uploaded once the store recovers.
	objectStoreDown := false
	if cfg.ObjectStore != nil && cfg.PeerListenAddr == "" && cfg.RestorePoint == nil && cfg.BranchPoint == nil {
		if _, err := os.Stat(pebbleDir); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), startupObjectStoreProbeTimeout)
			_, perr := cp.ReadManifest(ctx, cfg.ObjectStore)
			cancel()
			if perr != nil {
				objectStoreDown = true
				log.Errorf("t4: object store unreachable at startup (%v); starting from local data only. "+
					"Entries the object store holds beyond local data, if any, are not replayed", perr)
			}
		}
	}

	// The leader lock's atomicity rests entirely on the object store enforcing
	// the preconditions T4 sends: election.Lock reads the lock and writes it
	// back with If-None-Match: * or If-Match: <etag>, and treats a write that
	// was not refused as having won the election. Whether a store honors those
	// headers is not something its Go type can answer — an S3 client satisfies
	// object.ConditionalStore whatever the server behind it does — so ask the
	// store before trusting it with the election.
	if cfg.ObjectStore != nil && !objectStoreDown {
		if err := checkConditionalWrites(cfg, log); err != nil {
			return nil, err
		}
	}

	// ── Restore checkpoint ───────────────────────────────────────────────────
	// coveredThrough is the latest checkpoint's sequence, for replayRemote.
	var coveredThrough int64
	switch {
	case cfg.RestorePoint != nil:
		// Point-in-time restore from pinned S3 version IDs. Only applied on
		// first boot; subsequent restarts skip this block because pebbleDir
		// already exists.
		if _, err := os.Stat(pebbleDir); errors.Is(err, os.ErrNotExist) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			rp := cfg.RestorePoint
			if rp.CheckpointArchive.Key != "" {
				checkpointFiles := make(map[string]string, len(rp.CheckpointFiles))
				for i, obj := range rp.CheckpointFiles {
					if obj.Key == "" || obj.VersionID == "" {
						return nil, fmt.Errorf("t4: RestorePoint.CheckpointFiles[%d] has empty Key or VersionID (%+v); pin every referenced object or omit CheckpointFiles entirely", i, obj)
					}
					if existing, dup := checkpointFiles[obj.Key]; dup && existing != obj.VersionID {
						return nil, fmt.Errorf("t4: RestorePoint.CheckpointFiles has conflicting versions for key %q: %q and %q", obj.Key, existing, obj.VersionID)
					}
					checkpointFiles[obj.Key] = obj.VersionID
				}
				t, rev, err := cp.RestoreVersioned(ctx, rp.Store,
					rp.CheckpointArchive.Key, rp.CheckpointArchive.VersionID, checkpointFiles, pebbleDir)
				if err != nil {
					return nil, fmt.Errorf("t4: restore versioned checkpoint: %w", err)
				}
				term, startRev = t, rev
				log.Infof("t4: versioned checkpoint restored (term=%d rev=%d)", term, startRev)
			}
		}
	case cfg.BranchPoint != nil:
		if _, err := os.Stat(pebbleDir); errors.Is(err, os.ErrNotExist) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			bp := cfg.BranchPoint
			t, rev, err := cp.RestoreBranch(ctx, bp.SourceStore, nil, bp.CheckpointKey, pebbleDir)
			if err != nil {
				return nil, fmt.Errorf("t4: restore branch point: %w", err)
			}
			term, startRev = t, rev
			log.Infof("t4: branch checkpoint restored (term=%d rev=%d)", term, startRev)
			// Record the ancestor's SSTs so the uploader does not re-upload
			// them; they will be referenced via AncestorSSTFiles in the index.
			if cfg.ObjectStore != nil {
				if idx, idxErr := cp.ReadCheckpointIndex(ctx, bp.SourceStore, bp.CheckpointKey); idxErr == nil {
					inheritedSSTs = make(map[string]string, len(idx.SSTFiles))
					for _, key := range idx.SSTFiles {
						inheritedSSTs[filepath.Base(key)] = key
					}
				}
			}
		}
	case cfg.ObjectStore != nil && !objectStoreDown:
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		manifest, err := cp.ReadManifest(ctx, cfg.ObjectStore)
		if err != nil {
			return nil, fmt.Errorf("t4: read manifest: %w", err)
		}
		if manifest != nil {
			coveredThrough = manifest.LastSequence
			log.Infof("t4: manifest found (rev=%d)", manifest.Revision)
			if _, err := os.Stat(pebbleDir); errors.Is(err, os.ErrNotExist) {
				// Retry loop: the checkpoint referenced by the manifest may
				// have been GC'd in the window between reading the manifest
				// and downloading it (most commonly when two leaders are
				// concurrently writing checkpoints during a leadership
				// transition). Re-reading the manifest gives us whichever
				// checkpoint the new leader most recently wrote.
				for attempt := 0; ; attempt++ {
					t, rev, rerr := cp.Restore(ctx, cfg.ObjectStore, manifest.CheckpointKey, pebbleDir)
					if rerr == nil {
						term, startRev = t, rev
						log.Infof("t4: checkpoint restored (term=%d rev=%d)", term, startRev)
						break
					}
					if !errors.Is(rerr, object.ErrNotFound) || attempt >= 4 {
						return nil, fmt.Errorf("t4: restore checkpoint: %w", rerr)
					}
					// Checkpoint was GC'd; sleep briefly so the leader can
					// write a new checkpoint and update the manifest before
					// we retry. (With a 400 ms checkpoint interval, 500 ms
					// gives a full interval of headroom.)
					log.Warnf("t4: checkpoint %q not found, re-reading manifest (attempt %d/5)", manifest.CheckpointKey, attempt+1)
					time.Sleep(500 * time.Millisecond)
					manifest, err = cp.ReadManifest(ctx, cfg.ObjectStore)
					if err != nil {
						return nil, fmt.Errorf("t4: read manifest: %w", err)
					}
					if manifest == nil {
						break // manifest disappeared; start fresh without checkpoint
					}
					coveredThrough = manifest.LastSequence
				}
			}
		}
	}

	// ── Open Pebble ──────────────────────────────────────────────────────────
	// Create the SST uploader before opening Pebble so its EventListener is
	// active from the first flush/compaction. Only used when S3 is configured.
	var sstUp *istore.SSTUploader
	var pebbleOpts []istore.PebbleOption
	pebbleOpts = append(pebbleOpts, func(o *pebble.Options) {
		o.Logger = &pebbleLogger{log: log}
	})
	pebbleOpts = append(pebbleOpts, cfg.PebbleOptions...)
	if cfg.ObjectStore != nil {
		sstUp = istore.NewSSTUploader(cfg.ObjectStore, pebbleDir)
		pebbleOpts = append(pebbleOpts, sstUp.PebbleOption())
	}

	db, err := istore.Open(pebbleDir, log, pebbleOpts...)
	if err != nil {
		return nil, fmt.Errorf("t4: open store: %w", err)
	}
	db.SetHistoryRingSize(cfg.HistoryRingSize)
	db.SetInlineValueMax(cfg.InlineValueMax)
	if sstUp != nil {
		if len(inheritedSSTs) > 0 {
			sstUp.SetInherited(inheritedSSTs)
		}
		// With the object store down, SSTs missing from it are uploaded by
		// the next checkpoint instead.
		if !objectStoreDown {
			reconcileCtx, reconcileCancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer reconcileCancel()
			if err := reconcileSSTs(reconcileCtx, sstUp, db); err != nil {
				log.Warnf("t4: SST reconcile: %v", err)
			}
		}
	}
	// Always derive startRev from pebble's actual revision, not the checkpoint
	// header. A Compact entry does not write a pebble log key, so after a
	// restore loadMeta() returns a revision one less than the compact's revision
	// even though the checkpoint header records the compact's (higher) revision.
	// Using the checkpoint header as afterRev would cause replayRemote to skip
	// that compact entry. Local WAL replay (below) may advance pebble further,
	// so we re-read after replay as well.
	startRev = db.CurrentRevision()

	// ── Open WAL ─────────────────────────────────────────────────────────────
	var uploader wal.Uploader
	if cfg.ObjectStore != nil && cfg.PeerListenAddr == "" {
		uploader = makeUploader(cfg.ObjectStore, log)
	}

	opts := []wal.Option{
		wal.WithUploader(uploader),
		wal.WithSegmentMaxSize(cfg.SegmentMaxSize),
		wal.WithSegmentMaxAge(cfg.SegmentMaxAge),
		wal.WithLogger(log),
	}
	if cfg.ObjectStore != nil && *cfg.WALSyncUpload {
		opts = append(opts, wal.WithSyncUpload())
	}
	w := cfg.WAL
	if w == nil {
		w = wal.New(opts...)
	}
	// Seed nextSeq from the persisted lastSeq (set by Apply/Recover from
	// every WAL entry, including Compact). Falling back to startRev (which
	// is a user revision) would reuse sequence numbers after a checkpoint
	// taken post-Compact, breaking peer dedup. Take the max with the local
	// WAL's last sequence in case the local WAL is ahead of Pebble.
	nextSeq := db.LastSequence()
	if maxSeq, merr := wal.MaxSequence(walDir); maxSeq > nextSeq {
		// MaxSequence may return a partial max with an error when one local
		// segment is corrupt. Trust the partial value as a lower bound so the
		// next writer cannot reuse a sequence that was already present in WAL.
		nextSeq = maxSeq
		if merr != nil {
			log.Warnf("t4: scan local WAL sequence: %v", merr)
		}
	} else if merr != nil {
		log.Warnf("t4: scan local WAL sequence: %v", merr)
	}
	if err := w.Open(walDir, term, nextSeq+1); err != nil {
		db.Close()
		return nil, fmt.Errorf("t4: open wal: %w", err)
	}

	// ── Replay local WAL ─────────────────────────────────────────────────────
	// ReplayLocal filters by entry.Sequence(), so pass LastSequence — after a
	// post-compact checkpoint LastSequence > CurrentRevision and entries with
	// Sequence in (CurrentRevision, LastSequence] would otherwise be replayed
	// again (idempotent today, but inconsistent with the seq/rev split).
	//
	// The local WAL may not continue from Pebble: it drops segments once they
	// are uploaded, and Pebble writes without syncing, so a crash can lose
	// entries that now exist only in the object store. Replay stops at such a
	// gap and finishes after the object store replay below has filled it.
	// A cluster node may hold a follower's tail it acknowledged but was not
	// yet told is committed (#442): replay only up to what it applied
	// before, and keep the rest pending for the leader's declaration. A
	// node that becomes leader replays the rest itself.
	replayUpTo := int64(math.MaxInt64)
	if cfg.PeerListenAddr != "" {
		replayUpTo = readVisibleMark(cfg.DataDir)
	}
	pendingTail, localErr := replayLocalUpTo(w, contiguousRecovery{db}, db.LastSequence(), max(replayUpTo, db.LastSequence()))
	localGap := errors.Is(localErr, errReplayGap)
	if localErr != nil && !localGap {
		w.Close()
		db.Close()
		return nil, fmt.Errorf("t4: local WAL replay: %w", localErr)
	}
	// Re-read pebble's revision: local WAL replay may have advanced it.
	startRev = db.CurrentRevision()

	// ── Replay remote WAL (S3) ───────────────────────────────────────────────
	switch {
	case cfg.RestorePoint != nil:
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		if err := replayPinned(ctx, db, cfg.RestorePoint, db.LastSequence(), log); err != nil {
			w.Close()
			db.Close()
			return nil, fmt.Errorf("t4: pinned WAL replay: %w", err)
		}
	case cfg.BranchPoint != nil:
		// Branch nodes use their own ObjectStore for WAL replay after bootstrap.
		if cfg.ObjectStore != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			// Its own object store's manifest is not read here: accept missing
			// boundary entries, still refuse a different term at one.
			if err := replayRemote(ctx, db, cfg.ObjectStore, db.LastSequence(), db.LastSequence(), log); err != nil {
				w.Close()
				db.Close()
				return nil, fmt.Errorf("t4: branch WAL replay: %w", err)
			}
		}
	case cfg.ObjectStore != nil && !objectStoreDown:
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		// Close the GC race: the leader checkpoints periodically (e.g. every
		// 400 ms in tests) and immediately GCs WAL segments covered by each
		// checkpoint. A bootstrapping node that started replaying WAL entries
		// from S3 can find mid-flight that some earlier segments were deleted
		// while it was reading later ones. The node then applies the later
		// segments (advancing currentRev past the gap) and later connects to
		// the leader with a fromRev that skips the missing range — those keys
		// are permanently absent.
		//
		// The fix: after each replayRemote call, re-read the manifest. If the
		// checkpoint advanced past startRevBeforeReplay, a GC could have
		// deleted segments we needed. Restore from the fresher checkpoint and
		// replay again. Repeat until the checkpoint no longer advances between
		// the start and end of replayRemote (meaning no GC occurred during the
		// replay). The loop converges quickly: in the worst case it runs once
		// per checkpoint interval that fires during replay.
		for range 10 { // cap at 10 iterations; converges in 1-2 on any real cluster
			startRevBeforeReplay := db.CurrentRevision()
			replayErr := replayRemote(ctx, db, cfg.ObjectStore, db.LastSequence(), coveredThrough, log)
			// A local log that diverged from object storage (#441) is not
			// repaired here, with no leader to say which history won: the node
			// starts on what it has, and the leader refuses its stream until it
			// resyncs (followLoop). It must not stack the remote entries on it.
			if div := (*divergedError)(nil); errors.As(replayErr, &div) || errors.Is(replayErr, errBoundaryUnverified) {
				log.Warnf("t4: %v — not replaying object storage; the leader will make this node resync", replayErr)
				break
			}

			// Always check manifest after replay, even on error: if a WAL
			// segment was GCed mid-read replayRemote returns ErrNotFound, but
			// that same GC event means a fresh checkpoint exists.  Re-restoring
			// from that checkpoint is the correct recovery; returning the error
			// directly would cause Open() to fail unnecessarily.
			freshManifest, merr := cp.ReadManifest(ctx, cfg.ObjectStore)
			if freshManifest != nil {
				coveredThrough = freshManifest.LastSequence
			}

			if replayErr != nil {
				// If the checkpoint has not advanced there is no recovery path —
				// this is a genuine storage error.
				if merr != nil || freshManifest == nil || freshManifest.Revision <= startRevBeforeReplay {
					w.Close()
					db.Close()
					return nil, fmt.Errorf("t4: remote WAL replay: %w", replayErr)
				}
				log.Infof("t4: WAL replay error (%v), checkpoint advanced (%d→%d) — re-restoring to close GC gap",
					replayErr, startRevBeforeReplay, freshManifest.Revision)
			} else if merr != nil || freshManifest == nil || freshManifest.Revision <= db.CurrentRevision() {
				// Replay succeeded and the DB is at or ahead of the latest
				// checkpoint — no GC gap, done.  Using db.CurrentRevision()
				// (not startRevBeforeReplay) is important: when the last WAL
				// entry was an OpCompact, replayRemote advances currentRev but
				// does not write a log key, so startRevBeforeReplay stays at
				// the pre-compact value even after a successful replay.
				break
			} else {
				// Replay succeeded but checkpoint advanced — silent GC holes possible.
				log.Infof("t4: checkpoint advanced during WAL replay (%d→%d); re-restoring to close GC gap",
					startRevBeforeReplay, freshManifest.Revision)
			}
			db.Close()
			if rerr := os.RemoveAll(pebbleDir); rerr != nil {
				w.Close()
				return nil, fmt.Errorf("t4: remove stale pebble dir: %w", rerr)
			}
			var newTerm uint64
			var newRev int64
			manifest := freshManifest
			for attempt := range 5 {
				newTerm, newRev, err = cp.Restore(ctx, cfg.ObjectStore, manifest.CheckpointKey, pebbleDir)
				if err == nil {
					break
				}
				if !errors.Is(err, object.ErrNotFound) || attempt >= 4 {
					w.Close()
					return nil, fmt.Errorf("t4: re-restore checkpoint: %w", err)
				}
				time.Sleep(500 * time.Millisecond)
				manifest, err = cp.ReadManifest(ctx, cfg.ObjectStore)
				if err != nil || manifest == nil {
					w.Close()
					return nil, fmt.Errorf("t4: re-read manifest after GC: %w", err)
				}
				coveredThrough = manifest.LastSequence
			}
			_ = newRev // term drives WAL open; startRev is read from Pebble below
			if sstUp != nil {
				sstUp.Reset()
			}
			freshDB, rerr := istore.Open(pebbleDir, log, pebbleOpts...)
			if rerr != nil {
				w.Close()
				return nil, fmt.Errorf("t4: reopen store after GC-gap fix: %w", rerr)
			}
			freshDB.SetHistoryRingSize(cfg.HistoryRingSize)
			freshDB.SetInlineValueMax(cfg.InlineValueMax)
			if sstUp != nil {
				reconcileCtx, reconcileCancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer reconcileCancel()
				if err := reconcileSSTs(reconcileCtx, sstUp, freshDB); err != nil {
					log.Warnf("t4: SST reconcile after GC-gap fix: %v", err)
				}
			}
			w.Close()
			reopenSeq := freshDB.LastSequence()
			if maxSeq, merr := wal.MaxSequence(walDir); maxSeq > reopenSeq {
				// See the startup scan above: a partial max is still a lower
				// bound that prevents WAL sequence reuse.
				reopenSeq = maxSeq
				if merr != nil {
					log.Warnf("t4: scan local WAL sequence after GC-gap fix: %v", merr)
				}
			} else if merr != nil {
				log.Warnf("t4: scan local WAL sequence after GC-gap fix: %v", merr)
			}
			if rerr := w.Open(walDir, newTerm, reopenSeq+1); rerr != nil {
				freshDB.Close()
				return nil, fmt.Errorf("t4: reopen wal after GC-gap fix: %w", rerr)
			}
			db, term, startRev, nextSeq = freshDB, newTerm, freshDB.CurrentRevision(), reopenSeq
			log.Infof("t4: checkpoint refreshed to rev=%d (term=%d)", startRev, term)
		}
	}

	if localGap {
		var err error
		if pendingTail, err = replayLocalUpTo(w, contiguousRecovery{db}, db.LastSequence(), max(replayUpTo, db.LastSequence())); err != nil {
			_ = w.Close()
			_ = db.Close()
			return nil, fmt.Errorf("t4: local WAL replay after object store replay: %w", err)
		}
	}

	// Refresh nextSeq from the persisted lastSeq after every replay path
	// (local WAL, branch, restore-point, and remote S3) has run. Any path
	// that advances db.LastSequence() past the value computed before replay
	// must not let the next live write reuse an already-applied sequence.
	if ls := db.LastSequence(); ls > nextSeq {
		nextSeq = ls
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	n := &Node{
		flog: followerLog{pending: pendingTail.Entries,
			walLast: istore.Position{Term: pendingTail.LastTerm, Seq: pendingTail.LastSeq}},
		cfg:         cfg,
		term:        term,
		wal:         w,
		bgCtx:       bgCtx,
		cancelBg:    bgCancel,
		stopped:     make(chan struct{}),
		nextRev:     db.CurrentRevision(),
		nextSeq:     nextSeq,
		pending:     make(map[string]pendingKV),
		pendingMeta: make(map[string]pendingMeta),
		writeC:      make(chan *writeReq, 1024),
		sstUploader: sstUp,
		pebbleOpts:  pebbleOpts,
		fenceReqC:   make(chan struct{}, 1),

		metaGenesisDone: make(chan struct{}),
	}
	n.fence.done = make(chan struct{})
	n.log = log
	n.cp = cp
	n.db.Store(db)
	if cfg.NodeID != "" {
		if err := db.SetNodeID(cfg.NodeID); err != nil {
			bgCancel()
			_ = w.Close()
			_ = db.Close()
			return nil, fmt.Errorf("t4: load leader-known position: %w", err)
		}
	}
	n.initRevisionSampler()
	// A nil provider means tracing is off, as for the etcd gRPC layer and the
	// peer client; the global provider is not picked up implicitly.
	tp := cfg.TracerProvider
	n.tracing = tp != nil
	if tp == nil {
		tp = noop.NewTracerProvider()
	}
	n.tracer = tp.Tracer("github.com/t4db/t4")
	if cfg.CheckpointEntries > 0 {
		n.checkpointTriggerC = make(chan struct{}, 1)
	}
	n.shutdownWait = shutdownWait

	if starter, ok := w.(interface{ Start(context.Context) }); ok {
		starter.Start(bgCtx)
	}

	// ── Determine role ───────────────────────────────────────────────────────
	if cfg.PeerListenAddr == "" || cfg.ObjectStore == nil {
		n.renewals.startTerm(time.Now())
		n.storeRole(roleSingle)
	} else {
		if err := n.electAndStart(bgCtx); err != nil {
			bgCancel()
			w.Close()
			db.Close()
			return nil, err
		}
	}

	// ── Background jobs ──────────────────────────────────────────────────────
	if n.loadRole() != roleFollower {
		n.bgWg.Add(1)
		go func() { defer n.bgWg.Done(); n.commitLoop(bgCtx) }()
		if err := n.initMetaAtGenesis(bgCtx); err != nil {
			close(n.metaGenesisDone)
			_ = n.Close()
			return nil, err
		}
	}
	close(n.metaGenesisDone)
	if n.loadRole() != roleFollower && cfg.ObjectStore != nil && cfg.CheckpointInterval > 0 {
		n.bgWg.Add(1)
		go func() { defer n.bgWg.Done(); n.checkpointLoop(bgCtx) }()
	}
	if n.loadRole() != roleFollower && n.autoCompactEnabled() {
		n.bgWg.Add(1)
		go func() { defer n.bgWg.Done(); n.autoCompactLoop(bgCtx) }()
	}
	if n.loadRole() == roleFollower {
		n.bgWg.Add(1)
		go func() { defer n.bgWg.Done(); n.followLoop(bgCtx) }()
	}
	// Only start background SST uploads on leader/single nodes. Followers
	// should not upload their SSTs to S3: the leader's GCOrphanSSTs would
	// delete them (they aren't referenced by any checkpoint), and when the
	// follower later becomes the leader its checkpoint would reference missing
	// keys. Instead, the follower-to-leader promotion path calls Reconcile
	// (see attemptPromotion) to upload all current SSTs before the first
	// checkpoint.
	if sstUp != nil && n.loadRole() != roleFollower {
		sstUp.Start(bgCtx)
	}

	// ── Observability ─────────────────────────────────────────────────────────
	n.updateMetrics()
	metrics.SetDBSizeFunc(func() (uint64, bool) {
		size, err := n.DBSize()
		return uint64(size), err == nil
	})

	return n, nil
}

// updateMetrics refreshes the role and revision gauges.
func (n *Node) updateMetrics() {
	switch n.loadRole() {
	case roleLeader:
		metrics.SetRole("leader")
	case roleFollower:
		metrics.SetRole("follower")
	default:
		metrics.SetRole("single")
	}
	metrics.CurrentRevision.Set(float64(n.db.Load().CurrentRevision()))
	metrics.CompactRevision.Set(float64(n.db.Load().CompactRevision()))
}

// electAndStart runs leader election and configures the node as leader or follower.
func (n *Node) electAndStart(bgCtx context.Context) error {
	lock := n.newLock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	acquireStart := time.Now()
	rec, won, err := lock.TryAcquire(ctx, n.term, n.localFence())
	if errors.Is(err, election.ErrBehindFence) {
		// This node's data directory is missing writes the cluster
		// acknowledged, so it must not lead (#484). Wait for a node that
		// holds them instead of claiming the lock at a lower fence.
		rec, err = n.awaitLeaderAhead(bgCtx, lock, rec)
	}
	if err != nil {
		return fmt.Errorf("t4: election: %w", err)
	}

	if won {
		return n.becomeLeader(bgCtx, lock, rec, acquireStart, true)
	}

	n.observeTerm(rec.Term)
	n.storeRole(roleFollower)
	cli := peer.NewClient(rec.LeaderAddr, n.cfg.NodeID, n.cfg.FollowerMaxRetries, n.cfg.PeerClientTLS, n.log, n.cfg.TracerProvider)
	n.peerCli = cli
	n.leaderCli.Store(cli)
	metrics.ElectionsTotal.WithLabelValues("lost").Inc()
	n.log.Infof("t4: following leader at %s (term=%d)", rec.LeaderAddr, rec.Term)
	return nil
}

// fencedLeaderWait bounds how long a node behind the leader lock's fence
// waits for a node that holds the missing writes to take over. Long enough
// for the lock's lease to expire and a follower to win (election.FastTTL plus
// a takeover), after which there is nothing left to wait for. A var for tests.
var fencedLeaderWait = 30 * time.Second

// awaitLeaderAhead waits for a node that holds the writes this one is missing
// to take the leader lock, after the lock's fence blocked this node from
// taking it (#484).
//
// Local state is behind what some leader already acknowledged: the data
// directory was replaced, or a crash lost WAL segments that had been written.
// Leading from here would serve reads without those writes and make the
// followers that do hold them discard their logs to follow this one. Those
// peers pass the fence, so one of them takes over once the lock's lease
// expires, and this node follows it and catches up from its stream.
//
// If none does, startup fails rather than continuing without the writes.
func (n *Node) awaitLeaderAhead(bgCtx context.Context, lock *election.Lock, fenced *election.LockRecord) (*election.LockRecord, error) {
	ctx, cancel := context.WithTimeout(bgCtx, fencedLeaderWait)
	defer cancel()
	have := n.localFence()
	n.log.Errorf("t4: this node is at term=%d seq=%d rev=%d but the leader lock records term=%d seq=%d rev=%d: its data directory is missing writes this cluster acknowledged, so it will not lead. Waiting for a node that holds them to take over. If none can, delete the %q object to let this node lead without those writes.",
		have.Term, have.Seq, have.Rev,
		fenced.CommittedTerm, fenced.CommittedSeq, fenced.CommittedRev, election.LockKey)
	for {
		select {
		case <-time.After(250 * time.Millisecond):
		case <-ctx.Done():
			return nil, fmt.Errorf("behind the lock's fence (term=%d seq=%d) and no node holding the missing writes took over: %w",
				fenced.CommittedTerm, fenced.CommittedSeq, ctx.Err())
		}
		rec, err := lock.Read(ctx)
		if err != nil {
			return nil, err
		}
		if rec != nil && rec.NodeID != n.cfg.NodeID && !rec.Released() {
			return rec, nil
		}
	}
}

// gracefulLeaderShutdown drains in-flight writes, uploads the WAL synchronously
// to object storage, and updates the election lock's CommittedRev so a future
// TakeOver cannot win at a revision below what we acknowledged to clients.
// Only after all of that completes does it broadcast shutdown to followers.
//
// Acquires n.fenceMu.Lock() to drain in-flight writes. Releases it before
// returning so that the subsequent n.cancelBg() can drive checkpointLoop /
// watchLoop to exit cleanly — those loops also acquire fenceMu, and would
// deadlock waiting for it if we held it indefinitely. After this function
// returns, n.closed is true so no new writes will start.
//
// Must be invoked BEFORE n.cancelBg(): commitLoop has to be alive to drain
// the in-flight batch and signal each Put's done channel.
//
// Best-effort: errors are logged, not propagated. The leader is going down
// regardless; the goal is to maximise durability before that happens.
func (n *Node) gracefulLeaderShutdown(peerSrv *peer.Server) {
	// 0. Wait out an in-flight checkpoint. The upload runs with the write
	//    fence released, so the fence below does not wait for it. Left
	//    running, it would keep writing term-N checkpoint objects after a
	//    follower has taken over. WriteManifest refuses to move manifest/latest
	//    back to such a checkpoint, but handing off only once the upload is
	//    done keeps the new leader's object store free of a racing writer.
	//    n.closed is already set, so no new checkpoint starts.
	//
	//    The wait is bounded so a stalled object store cannot hang shutdown.
	//    On timeout there is no handoff (steps 3 and 4): the upload is still
	//    running, so followers must not be told to take over. They take over
	//    once the lock's lease expires, as after a crash, and Close cancels
	//    the upload right after we return.
	handoff := n.checkpointIdle(n.shutdownWait)
	if !handoff {
		n.log.Warnf("t4: graceful shutdown: checkpoint still uploading after %v; skipping leader handoff", n.shutdownWait)
	}

	// 1. Fence in-flight writes. The Lock keeps new writes out: they hold
	//    fenceMu.RLock (writes.go), and closeOnce already set n.closed,
	//    which they check first. waitQueued then waits until commitLoop has
	//    finished every write already in writeC, including those whose
	//    callers gave up and released their RLock: those are committed too.
	//
	//    Taking the fence and draining the queue are bounded together, as
	//    in step 0: the commit loop can be stuck on a follower that never
	//    acknowledges or, in degraded mode, on the object store, and a
	//    checkpoint holding the fence waits for the same queue. On timeout
	//    we return without closing the WAL, which the commit loop is still
	//    writing; Close cancels the loop right after and closes the WAL once
	//    it has exited, and the fence is released as soon as it is taken.
	//    Followers take over when the lock's lease expires.
	fenced := make(chan struct{})
	go func() {
		n.fenceMu.Lock()
		n.waitQueued()
		close(fenced)
	}()
	if !doneWithin(n.shutdownWait, func() { <-fenced }) {
		go func() {
			<-fenced
			n.fenceMu.Unlock()
		}()
		n.log.Warnf("t4: graceful shutdown: writes still committing after %v; skipping WAL close and leader handoff", n.shutdownWait)
		return
	}
	defer n.fenceMu.Unlock()

	// 2. Seal and synchronously upload all WAL segments to S3, including
	//    the active segment containing our most recent acks. wal.Close
	//    drains the upload queue and uploads the final segment using a
	//    fresh 2-minute context so a cancelled bgCtx cannot cut it short.
	if werr := n.wal.Close(); werr != nil {
		n.log.Errorf("t4: graceful shutdown: wal close: %v", werr)
	}

	if !handoff {
		return
	}

	// 3. Release the election lock, recording our true CurrentRevision so
	//    that election.TakeOver fences any candidate whose local revision
	//    is behind us. Without this the lock's CommittedRev reflects only
	//    the last renewal, which can lag the actual durable rev by up to
	//    one renewal interval. Releasing clears LastSeenNano, so a follower
	//    that misses the shutdown broadcast below does not wait out the
	//    liveness TTL. If another node has already taken the lock, it is
	//    left alone.
	if n.cfg.ObjectStore != nil {
		tCtx, tCancel := context.WithTimeout(context.Background(), 5*time.Second)
		lock := election.NewLock(n.cfg.ObjectStore, n.cfg.NodeID, n.cfg.AdvertisePeerAddr)
		switch rerr := lock.Relinquish(tCtx, n.term, n.committedFence()); {
		case errors.Is(rerr, election.ErrNotOwner):
			n.log.Infof("t4: graceful shutdown: lock already held by a newer leader — leaving it")
		case rerr != nil:
			n.log.Warnf("t4: graceful shutdown: release lock: %v", rerr)
		}
		tCancel()
	}

	// 4. Now safe for followers to take over: WAL is durable in S3 and
	//    the lock fences anyone behind us. BroadcastShutdown closes the
	//    streams' shutdown channel; each Follow loop sends a Shutdown
	//    msg and returns, then the follower runs attemptPromotion.
	if peerSrv != nil {
		peerSrv.BroadcastShutdown()
	}
}

// checkpointIdle waits up to d for an in-flight checkpoint to finish and
// reports whether it did. Only called once n.closed is set, so no new
// checkpoint can start meanwhile.
func (n *Node) checkpointIdle(d time.Duration) bool {
	return doneWithin(d, func() {
		n.checkpointMu.Lock()
		n.checkpointMu.Unlock() //nolint:staticcheck // empty critical section: only waits for the holder
	})
}

// doneWithin runs wait and reports whether it returned within d. On timeout
// wait keeps running in the background until it returns.
func doneWithin(d time.Duration, wait func()) bool {
	idle := make(chan struct{})
	go func() {
		wait()
		close(idle)
	}()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-idle:
		return true
	case <-t.C:
		return false
	}
}

// Close shuts down the node cleanly.
func (n *Node) Close() error {
	var err error
	n.closeOnce.Do(func() {
		n.closed.Store(true)

		// Snapshot peer handles under the mutex before using them. becomeLeader
		// and becomeFollower write these fields under n.mu, so reads in Close
		// must also be guarded to avoid a data race.
		n.mu.Lock()
		role := n.loadRole()
		peerCli := n.peerCli
		peerSrv := n.peerSrv
		n.mu.Unlock()

		// Graceful goodbye signals — sent before cancelling context so the RPCs
		// can complete on a still-running connection.
		//
		// Follower: tell the leader this disconnect is intentional so it skips
		// split-brain fencing machinery.
		//
		// Leader: drain in-flight writes, upload the WAL to S3, and stamp the
		// election lock with our final committed revision BEFORE telling
		// followers to take over. The order matters:
		//
		//   1. Without a fence-and-flush, a follower can win TakeOver while
		//      our last sealed segment is still uploading. The new leader
		//      starts writing term=N+1 at the same revision range our
		//      term=N segment will eventually occupy in S3, and walTermCutoffs
		//      drops our entries on every future replay → permanent data loss.
		//
		//   2. Without a fresh lock.CommittedRev, a TakeOver candidate can
		//      win election with a local revision below entries we already
		//      acknowledged to clients. Touching the lock here turns those
		//      entries into a fence (election.TakeOver backs off candidates
		//      whose committedRev is below the lock's value).
		switch role {
		case roleFollower:
			if peerCli != nil {
				gCtx, gCancel := context.WithTimeout(context.Background(), 3*time.Second)
				peerCli.GoodBye(gCtx)
				gCancel()
			}
		case roleLeader:
			n.gracefulLeaderShutdown(peerSrv)
		}

		n.cancelBg()
		if cli := n.leaderCli.Load(); cli != nil {
			cli.Close()
		}
		// Signal the store's closed channel now, before waiting on readWg.
		// This unblocks any goroutines blocked in store.WaitForRevision (which
		// hold a readWg count) so they can return ErrClosed immediately instead
		// of waiting until the context expires — which would cause readWg.Wait()
		// to block for tens of seconds and deadlock Close().
		n.db.Load().SignalClose()
		// Wait for followLoop / checkpointLoop to exit before closing WAL and
		// DB. cancelBg has already been called above, so the loops will drain
		// promptly; we just need to avoid closing DB under a concurrent Apply.
		n.bgWg.Wait()
		// Stop the peer gRPC server and listener AFTER background goroutines
		// have exited. becomeLeader (called from followLoop) may have written
		// a new peerGRPC/peerLis after our early snapshot above, so we must
		// re-read under the mutex here to capture the final value and ensure
		// the server is not left running against an already-closed DB.
		n.mu.Lock()
		peerGRPC := n.peerGRPC
		peerLis := n.peerLis
		n.mu.Unlock()
		if peerGRPC != nil {
			peerGRPC.Stop() // terminates all active streams immediately
		} else if peerLis != nil {
			peerLis.Close()
		}
		// Drain all in-flight read operations (Get, List, WaitForRevision).
		// Taking the write lock waits for every concurrent RLock holder to
		// release, and prevents new RLocks from being acquired, so the DB is
		// not closed under a live reader.  The store's closed channel was
		// signalled above, so any reader blocked in WaitForRevision will
		// return ErrClosed and release its RLock promptly.
		n.readMu.Lock()
		n.readMu.Unlock()
		if werr := n.wal.Close(); werr != nil {
			n.log.Errorf("t4: wal close: %v", werr)
			err = werr
		}
		// Intentionally do NOT delete the election lock on shutdown.
		// A stale lock is safe: followers use TakeOver (term bump) after stream
		// failure. Deleting here is unsafe because it is not conditional and can
		// erase a newer leader's lock during overlap/restart races.
		if dberr := n.db.Load().Close(); dberr != nil {
			err = dberr
		}
		n.stopOnce.Do(func() { close(n.stopped) })
	})
	return err
}

// Done returns a channel that is closed once the node has stopped serving,
// by Close or on its own. A node stops on its own when it cannot go on
// without a restart: a leader whose lock another node took over or whose
// commit loop failed, or a follower that cannot apply what its leader sends
// or catch up with it. Err then says why. Whatever runs the node should
// Close it and open it again, which brings it back as a follower.
func (n *Node) Done() <-chan struct{} { return n.stopped }

// Err returns why the node stopped on its own, or nil if it is serving or was
// closed.
func (n *Node) Err() error {
	select {
	case <-n.stopped:
		return n.stopErr
	default:
		return nil
	}
}

// stop records that the node stops on its own because of err and cancels its
// background work. The first reason recorded wins.
func (n *Node) stop(err error) {
	n.stopOnce.Do(func() {
		n.stopErr = err
		close(n.stopped)
	})
	n.cancelBg()
}

// ── Read path (all roles serve locally) ──────────────────────────────────────

// ReadConsistency returns the configured read consistency mode.
func (n *Node) ReadConsistency() ReadConsistency { return n.cfg.ReadConsistency }

// WatchSendTimeout returns the configured per-watch send timeout used by the
// etcd Watch adapter to detect slow watchers. See Config.WatchSendTimeout.
func (n *Node) WatchSendTimeout() time.Duration { return n.cfg.WatchSendTimeout }

// syncWithLeader implements the ReadIndex pattern: ask the leader for its
// current revision, then wait until this node has applied at least that far.
// Returns nil immediately if the node is the leader or running single-node.
func (n *Node) syncWithLeader(ctx context.Context) error {
	cli, err := n.readIndexClient()
	if err != nil {
		return err
	}
	if cli == nil {
		// The leader's read index: what followers may already serve.
		return n.WaitForRevision(ctx, n.sharedRev.Load())
	}
	resp, err := cli.ForwardWrite(ctx, &peer.ForwardRequest{Op: peer.ForwardGetRevision})
	if err != nil {
		if isLeaderUnavailable(err) {
			return ErrNoLeader
		}
		return fmt.Errorf("t4: read sync: %w", err)
	}
	if err := n.WaitForRevision(ctx, resp.Revision); err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return fmt.Errorf("t4: read sync: leader reported rev=%d but local node only reached rev=%d before wait ended: %w",
				resp.Revision, n.db.Load().CurrentRevision(), err)
		}
		return fmt.Errorf("t4: read sync: wait for local revision %d: %w", resp.Revision, err)
	}
	return nil
}

// syncForRead is the ReadIndex step of a linearizable read. A read at a past
// revision also needs every compaction the leader acknowledged, and a
// compaction takes no revision, so syncWithLeader's revision wait does not
// observe it: such a read then also waits for the leader's applied WAL
// sequence. It keeps the revision wait, which covers writes the leader has
// assigned but not applied yet; the applied sequence alone does not, and a
// read synced to less than other reads are could see an older state after
// them. A read of the current state is not affected by compaction.
func (n *Node) syncForRead(ctx context.Context, opts []ReadOption) error {
	if err := n.syncWithLeader(ctx); err != nil {
		return err
	}
	var o readOpts
	for _, opt := range opts {
		opt(&o)
	}
	if !o.hasRevision() {
		return nil
	}
	err := n.syncAppliedWithLeader(ctx)
	if isUnknownForwardOp(err) {
		// The leader predates the applied-sequence read index (a rolling
		// upgrade from v1.1): the revision wait is all it offers.
		return nil
	}
	return err
}

// readIndexClient returns the client to ask for a read index. A nil client
// with a nil error means this node is the leader or single-node and its local
// state is already up to date.
func (n *Node) readIndexClient() (*peer.Client, error) {
	cli := n.leaderCli.Load()
	if cli == nil {
		// If the background context has been cancelled the node is either
		// shutting down or has been fenced (leader superseded by a new term).
		// Serving a read from our local stale Pebble would violate
		// linearizability — return an error so the client retries elsewhere.
		if n.bgCtx.Err() != nil {
			return nil, ErrClosed
		}
		if n.loadRole() == roleFollower {
			return nil, ErrNoLeader
		}
		// Leader or single node: local state is current only while a
		// leader is sure it still is one.
		return nil, n.checkLease()
	}
	return cli, nil
}

func isLeaderUnavailable(err error) bool {
	return peer.IsLeaderUnreachable(err) || peer.IsLeaderShutdown(err) || status.Code(err) == codes.Unavailable
}

// ReadOption configures an optional read parameter on Get/Exists/List/Count
// and their Linearizable variants. Construct with WithRevision / WithFromKey
// / WithLimit.
type ReadOption func(*readOpts)

type readOpts struct {
	revision int64
	fromKey  string
	limit    int64
	keysOnly bool
	internal bool
}

func (o readOpts) hasRevision() bool { return o.revision > 0 }
func (o readOpts) storeOptions() istore.ReadOptions {
	return istore.ReadOptions{
		Revision: o.revision,
		FromKey:  o.fromKey,
		Limit:    o.limit,
		KeysOnly: o.keysOnly,
	}
}

func applyReadOpts(opts []ReadOption) readOpts {
	// Passing &o to an option func moves o to the heap; skip that for the
	// common no-options read.
	if len(opts) == 0 {
		return readOpts{}
	}
	var o readOpts
	for _, fn := range opts {
		fn(&o)
	}
	return o
}

// WithRevision reads as of the given revision. A revision of 0 (the default)
// reads HEAD. Reads strictly below the store's CompactRevision return
// ErrCompacted; reads above CurrentRevision return ErrFutureRevision.
func WithRevision(rev int64) ReadOption {
	return func(o *readOpts) { o.revision = rev }
}

// WithFromKey filters List/Count results to keys whose name is
// lexicographically >= fromKey. fromKey == "" disables the filter.
//
// Used by paginated lists to compute "items remaining after this page"
// without double-counting keys before the continuation point.
func WithFromKey(k string) ReadOption {
	return func(o *readOpts) { o.fromKey = k }
}

// WithLimit caps List results to at most n entries. limit <= 0 (the default)
// returns all matching entries.
func WithLimit(n int64) ReadOption {
	return func(o *readOpts) { o.limit = n }
}

// WithInternalRead marks a read T4 makes for its own bookkeeping, such as
// expiring leases, rather than one a client asked for. It is left out of
// t4_reads_total, t4_read_errors_total and t4_read_duration_seconds, so that
// those describe client traffic only.
func WithInternalRead() ReadOption {
	return func(o *readOpts) { o.internal = true }
}

// WithKeysOnly makes List return each key with its Revision, CreateRevision
// and Version only, leaving Value, Lease and PrevRevision unset. A listing at
// the current revision is then served from the key index without reading
// values, which is far cheaper for large prefixes.
func WithKeysOnly() ReadOption {
	return func(o *readOpts) { o.keysOnly = true }
}

// LinearizableRevision returns a revision that reads pinned to it with
// WithRevision observe every write committed before the call, as a
// linearizable read would. On a follower it syncs to the leader's revision.
// Pinning a read to it lets the caller report the revision the read's data
// is from, which a read at HEAD cannot: a write may land between the read
// and a later look at CurrentRevision.
func (n *Node) LinearizableRevision(ctx context.Context) (int64, error) {
	ctx, span := n.startSpan(ctx, "t4.revision", "")
	defer span.End()
	if err := n.syncWithLeader(ctx); err != nil {
		span.RecordError(err)
		return 0, err
	}
	return n.CurrentRevision(), nil
}

// LinearizableGet returns the value for key with linearizability guaranteed.
// On a follower it syncs to the leader's revision before serving locally.
func (n *Node) LinearizableGet(ctx context.Context, key string, opts ...ReadOption) (*KeyValue, error) {
	ctx, span := n.startSpan(ctx, "t4.get", key)
	defer span.End()
	if err := n.syncForRead(ctx, opts); err != nil {
		span.RecordError(err)
		return nil, err
	}
	return n.Get(key, opts...)
}

// LinearizableExists reports whether key exists with linearizability guaranteed.
func (n *Node) LinearizableExists(ctx context.Context, key string, opts ...ReadOption) (bool, error) {
	ctx, span := n.startSpan(ctx, "t4.exists", key)
	defer span.End()
	if err := n.syncForRead(ctx, opts); err != nil {
		span.RecordError(err)
		return false, err
	}
	return n.Exists(key, opts...)
}

// LinearizableList returns keys with the given prefix with linearizability
// guaranteed. Use WithFromKey / WithLimit / WithRevision to refine.
func (n *Node) LinearizableList(ctx context.Context, prefix string, opts ...ReadOption) ([]*KeyValue, error) {
	ctx, span := n.startSpan(ctx, "t4.list", prefix)
	defer span.End()
	if err := n.syncForRead(ctx, opts); err != nil {
		span.RecordError(err)
		return nil, err
	}
	return n.List(prefix, opts...)
}

// LinearizableCount returns the count of keys with the given prefix with
// linearizability guaranteed. Use WithFromKey / WithRevision to refine.
func (n *Node) LinearizableCount(ctx context.Context, prefix string, opts ...ReadOption) (int64, error) {
	ctx, span := n.startSpan(ctx, "t4.count", prefix)
	defer span.End()
	if err := n.syncForRead(ctx, opts); err != nil {
		span.RecordError(err)
		return 0, err
	}
	return n.Count(prefix, opts...)
}

// LinearizableLeaseKeys returns the live keys attached to lease, in key order,
// with linearizability guaranteed.
func (n *Node) LinearizableLeaseKeys(ctx context.Context, lease int64) ([]string, error) {
	ctx, span := n.startSpan(ctx, "t4.lease_keys", "")
	defer span.End()
	if err := n.syncWithLeader(ctx); err != nil {
		span.RecordError(err)
		return nil, err
	}
	return n.LeaseKeys(lease)
}

// observeRead records one local read operation, mirroring the write-side
// instrumentation in await: errors increment only the error counter; a
// successful read increments the op counter and observes latency.
func observeRead(op string, start time.Time, err error) {
	if err != nil {
		metrics.ReadErrors.WithLabelValues(op).Inc()
		return
	}
	metrics.ReadsTotal.WithLabelValues(op).Inc()
	metrics.ReadDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
}

func (n *Node) Get(key string, opts ...ReadOption) (kv *KeyValue, err error) {
	start := time.Now()
	o := applyReadOpts(opts)
	defer func() {
		if !o.internal {
			observeRead("get", start, err)
		}
	}()
	if n.closed.Load() {
		return nil, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return nil, ErrClosed
	}
	var sv *istore.KeyValue
	if o.hasRevision() {
		sv, err = n.db.Load().GetAt(key, o.revision)
	} else {
		sv, err = n.db.Load().Get(key)
	}
	if err != nil || sv == nil {
		return nil, err
	}
	return toKV(sv), nil
}

func (n *Node) Exists(key string, opts ...ReadOption) (exists bool, err error) {
	start := time.Now()
	o := applyReadOpts(opts)
	defer func() {
		if !o.internal {
			observeRead("exists", start, err)
		}
	}()
	if n.closed.Load() {
		return false, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return false, ErrClosed
	}
	if o.hasRevision() {
		return n.db.Load().ExistsAt(key, o.revision)
	}
	return n.db.Load().Exists(key)
}

func (n *Node) List(prefix string, opts ...ReadOption) (list []*KeyValue, err error) {
	start := time.Now()
	o := applyReadOpts(opts)
	defer func() {
		if !o.internal {
			observeRead("list", start, err)
		}
	}()
	if n.closed.Load() {
		return nil, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return nil, ErrClosed
	}
	svs, err := n.db.Load().ListRange(prefix, o.storeOptions())
	if err != nil {
		return nil, err
	}
	out := make([]*KeyValue, len(svs))
	for i, sv := range svs {
		out[i] = toKV(sv)
	}
	return out, nil
}

// LeaseKeys returns the live keys attached to lease, in key order. It reads a
// per-lease index, so its cost grows with the lease's keys, not the store's.
func (n *Node) LeaseKeys(lease int64) ([]string, error) {
	if n.closed.Load() {
		return nil, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return nil, ErrClosed
	}
	return n.db.Load().LeaseKeys(lease)
}

func (n *Node) Count(prefix string, opts ...ReadOption) (count int64, err error) {
	start := time.Now()
	o := applyReadOpts(opts)
	defer func() {
		if !o.internal {
			observeRead("count", start, err)
		}
	}()
	if n.closed.Load() {
		return 0, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return 0, ErrClosed
	}
	return n.db.Load().CountRange(prefix, o.storeOptions())
}

// DBSize returns the on-disk size of the local Pebble database in bytes. It
// holds readMu like a read so it never touches a store that resync or Close
// has closed.
func (n *Node) DBSize() (int64, error) {
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return 0, ErrClosed
	}
	return int64(n.db.Load().DiskSpaceUsage()), nil
}

// DBSizeInUse returns DBSize less the files Pebble has made obsolete and
// deletes on its own. Unlike etcd's bbolt file, Pebble needs no defragment to
// give space back, so this is all a defragment could free.
func (n *Node) DBSizeInUse() (int64, error) {
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return 0, ErrClosed
	}
	return int64(n.db.Load().DiskSpaceInUse()), nil
}

// HashKV hashes this node's local key history up to rev (0 for the current
// revision), as etcd's HashKV does, so replicas can be compared: two nodes
// that applied the same log return the same hash for the same revision.
func (n *Node) HashKV(rev int64) (KVHash, error) {
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return KVHash{}, ErrClosed
	}
	return n.db.Load().HashKV(rev)
}

func (n *Node) CurrentRevision() int64 { return n.db.Load().CurrentRevision() }

// RevisionBase is what the etcd API adds to this node's revisions so a store
// written before T4 reserved revision 1 for the empty state keeps the wire
// revisions it served then: 0 for a store on etcd's clock, 1 for an older one
// (see internal/store.Store.RevisionBase and #483).
func (n *Node) RevisionBase() int64 { return n.db.Load().RevisionBase() }

func (n *Node) CompactRevision() int64 { return n.db.Load().CompactRevision() }
func (n *Node) Config() Config         { return n.cfg }
func (n *Node) IsLeader() bool         { return n.loadRole() != roleFollower }

func (n *Node) WaitForRevision(ctx context.Context, rev int64) error {
	return n.waitForStore(ctx, func(db *istore.Store) error { return db.WaitForRevision(ctx, rev) })
}

// waitForStore runs wait on the current store as an in-flight read, which
// Close drains, and maps the store closing to ErrClosed. An in-place restore
// closes the store too, to release its waiters before it swaps in the
// restored one: the wait then goes on against the restored store.
func (n *Node) waitForStore(ctx context.Context, wait func(*istore.Store) error) error {
	for {
		db, err := n.waitOnStore(wait)
		if !errors.Is(err, istore.ErrClosed) {
			return err
		}
		// A restore holds fenceMu from before it closes the store until it
		// has swapped in the restored one or given up, so once fenceMu is
		// free the store has been replaced, or it never will be.
		n.fenceMu.RLock()
		n.fenceMu.RUnlock() //nolint:staticcheck // empty critical section: only waits for the holder
		if n.closed.Load() || n.db.Load() == db {
			return ErrClosed
		}
	}
}

// waitOnStore runs wait once on the current store, holding readMu.RLock, and
// returns the store it ran on.
func (n *Node) waitOnStore(wait func(*istore.Store) error) (*istore.Store, error) {
	if n.closed.Load() {
		return nil, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return nil, ErrClosed
	}
	db := n.db.Load()
	return db, wait(db)
}

// Flush seals the current WAL segment and flushes Pebble's memtable to the
// local store. Checkpointing uses the same ordering before writing a checkpoint.
func (n *Node) Flush() error {
	if n.closed.Load() {
		return ErrClosed
	}
	n.fenceMu.Lock()
	defer n.fenceMu.Unlock()
	if n.closed.Load() {
		return ErrClosed
	}
	n.waitQueued()
	seq := n.db.Load().LastSequence()
	if err := n.wal.SealAndFlush(seq + 1); err != nil {
		return err
	}
	return n.db.Load().Flush()
}

// WatchOption configures a Watch call. Use the With* helpers.
type WatchOption func(*watchOpts)

type watchOpts struct {
	prevKV   bool
	progress bool
}

// WithPrevKV requests that emitted events include the previous KV for updates
// and deletes. Off by default: populating PrevKV adds one Pebble lookup per
// non-create event, which is significant under high churn.
func WithPrevKV() WatchOption {
	return func(o *watchOpts) { o.prevKV = true }
}

// WithProgressNotify requests EventProgress notifications on the watch
// channel. Off by default, because such an event carries no KV and consumers
// that only switch on EventPut/EventDelete would have to guard against it.
//
// A progress event reports the revision through which every matching event has
// already been delivered on this channel — including revisions that produced
// no event for this prefix. Without it a watcher cannot distinguish "nothing
// has happened under my prefix" from "I have fallen behind", because both look
// like silence.
//
// Every run of events is followed by a progress event, so a consumer that needs
// whole revisions can treat the newest revision as complete once a progress
// event at or above it arrives.
func WithProgressNotify() WatchOption {
	return func(o *watchOpts) { o.progress = true }
}

// Watch streams prefix-matching events using etcd revision semantics:
// startRev=0 means "from now"; startRev=N means replay from revision N (inclusive).
//
// The channel is closed when ctx is cancelled or the node shuts down, and also
// when a follower replaces its local store from a checkpoint to catch up. A
// consumer can then watch again from the revision after the last one received.
//
// Compaction boundary: etcd guarantees that any revision >= the compact
// revision is watchable, so only startRev strictly below CompactRevision is
// rejected with ErrCompacted. Events at the compact revision itself survive
// compaction (see internal/store.applyCompact) and are replayed.
func (n *Node) Watch(ctx context.Context, prefix string, startRev int64, opts ...WatchOption) (<-chan Event, error) {
	if n.closed.Load() {
		return nil, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return nil, ErrClosed
	}
	var o watchOpts
	for _, opt := range opts {
		opt(&o)
	}
	if startRev > 0 && startRev < n.db.Load().CompactRevision() {
		return nil, ErrCompacted
	}
	// internal/store.Watch uses last-seen revision semantics (start at rev+1),
	// so adapt etcd-style startRev here.
	storeStartRev := startRev - 1
	if startRev == 0 {
		storeStartRev = n.db.Load().CurrentRevision()
	}
	ch, err := n.db.Load().Watch(ctx, prefix, storeStartRev, istore.WatchOptions{
		PrevKV:   o.prevKV,
		Progress: o.progress,
	})
	if err != nil {
		if errors.Is(err, istore.ErrClosed) {
			return nil, ErrClosed
		}
		return nil, err
	}
	return ch, nil
}

// ── Helpers ───────────────────────────────────────────────────────────────────

// errReplayGap reports WAL entries that do not continue from the store's last
// applied sequence.
var errReplayGap = errors.New("t4: WAL replay gap")

// contiguousRecovery recovers entries into a store only when they continue
// from its last applied sequence, so a replay cannot apply entries past ones
// it has not got: recovering them would leave the store with a hole that no
// later replay fills, as each replays only after the store's last sequence.
type contiguousRecovery struct{ db *istore.Store }

func (c contiguousRecovery) Recover(entries []wal.Entry) error {
	if len(entries) > 0 {
		if next := c.db.LastSequence() + 1; entries[0].Sequence() > next {
			return fmt.Errorf("%w: next entry has sequence %d, store needs %d", errReplayGap, entries[0].Sequence(), next)
		}
	}
	return c.db.Recover(entries)
}

// toKV is now identity since t4.KeyValue is an alias of istore.KeyValue.
// Kept as a thin shim to preserve existing call sites.
func toKV(sv *istore.KeyValue) *KeyValue { return sv }

// makeUploader adapts an object.Store to the wal.Uploader signature.
//
// Uploads are conditional (PutIfAbsent) whenever the store supports it, which
// makes a published WAL segment immutable: the first writer to reach a given
// wal/<term>/<firstRev> key wins and no later writer can rewrite it. Two
// writers legitimately race for the same key during handover — the outgoing
// leader's async uploadLoop is still draining while the incoming leader runs
// uploadLocalWALSegments — and a fenced former leader must not be able to
// overwrite the segment the new term has already replayed from. Under
// last-writer-wins it could, resurrecting entries the new term discarded or
// replacing a segment with a shorter prefix of itself.
//
// A conflict is success only when the existing object already holds every
// entry of the local segment: it is byte-identical (a retry after an ambiguous
// timeout whose PUT landed) or the local segment is a prefix of it (a shorter
// copy of the same segment). Segments are append-only and every frame carries
// a CRC, so a byte prefix is exactly "these entries, in this order". Any other
// conflict means the local entries are not in object storage; it returns
// wal.ErrSegmentConflict and keeps the local file, so a synchronous upload
// fails the write instead of acknowledging entries that were never persisted.
func makeUploader(obj object.Store, log Logger) wal.Uploader {
	// Resolved once: the wrappers in pkg/object (instrumented, encrypted)
	// forward the conditional methods and preserve this assertion.
	cond, _ := obj.(object.ConditionalStore)

	return func(ctx context.Context, localPath, objectKey string) error {
		f, err := os.Open(localPath)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				metrics.WALUploadErrors.Inc()
				return fmt.Errorf("uploader: open %q: %w", localPath, err)
			}
			// Local file is gone. Verify the segment reached S3; if it did the
			// uploader already completed on a previous attempt (idempotent).
			// If it didn't, the data is irrecoverably lost — log loudly.
			chkCtx, chkCancel := context.WithTimeout(ctx, 10*time.Second)
			rc, s3Err := obj.Get(chkCtx, objectKey)
			chkCancel()
			if s3Err == nil {
				rc.Close()
				log.Debugf("uploader: local file %q already gone but %q exists in S3 — treating as success", localPath, objectKey)
				return nil
			}
			metrics.WALUploadErrors.Inc()
			log.Errorf("uploader: local file %q is gone AND %q is not in S3 — segment data is lost", localPath, objectKey)
			return fmt.Errorf("uploader: open %q: %w", localPath, err)
		}
		// Upload the entries only: a segment that was not sealed (a crash
		// leftover, a sync upload, a follower's) may end in a preallocated
		// zero-filled tail.
		body, err := segmentBody(f)
		if err != nil {
			_ = f.Close()
			metrics.WALUploadErrors.Inc()
			return fmt.Errorf("uploader: %q: %w", localPath, err)
		}
		start := time.Now()
		if cond != nil {
			err = cond.PutIfAbsent(ctx, objectKey, body)
		} else {
			err = obj.Put(ctx, objectKey, body)
		}
		// Closed before the file is removed: Windows refuses to remove an
		// open file.
		_ = f.Close()
		if errors.Is(err, object.ErrPreconditionFailed) {
			metrics.WALUploadConflicts.Inc()
			if err := segmentPublished(ctx, obj, localPath, objectKey); err != nil {
				metrics.WALUploadErrors.Inc()
				log.Errorf("uploader: %v", err)
				return err
			}
			// Another writer published these entries first. Its copy is
			// authoritative; drop ours and reclaim the local file.
			log.Debugf("uploader: %q already present in object storage — keeping the existing object", objectKey)
			return os.Remove(localPath)
		}
		if err != nil {
			metrics.WALUploadErrors.Inc()
			return err
		}
		metrics.WALUploadsTotal.Inc()
		metrics.WALUploadDuration.Observe(time.Since(start).Seconds())
		return os.Remove(localPath)
	}
}

// segmentBody returns the header and entry frames of the segment open in f.
func segmentBody(f *os.File) (*io.SectionReader, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	n, err := wal.DataLen(f, fi.Size())
	if err != nil {
		return nil, err
	}
	return io.NewSectionReader(f, 0, n), nil
}

// segmentPublished reports whether the object at objectKey already holds every
// entry of the local segment at localPath, i.e. the local bytes are a prefix of
// (or equal to) the object's. It returns a wal.ErrSegmentConflict error if not.
func segmentPublished(ctx context.Context, obj object.Store, localPath, objectKey string) error {
	local, err := os.ReadFile(localPath)
	if err != nil {
		return fmt.Errorf("read %q to compare with existing %q: %w", localPath, objectKey, err)
	}
	n, err := wal.DataLen(bytes.NewReader(local), int64(len(local)))
	if err != nil {
		return fmt.Errorf("read %q to compare with existing %q: %w", localPath, objectKey, err)
	}
	local = local[:n]
	rc, err := obj.Get(ctx, objectKey)
	if err != nil {
		return fmt.Errorf("read existing %q to compare with %q: %w", objectKey, localPath, err)
	}
	defer func() { _ = rc.Close() }()
	existing, err := io.ReadAll(rc)
	if err != nil {
		return fmt.Errorf("read existing %q to compare with %q: %w", objectKey, localPath, err)
	}
	if !bytes.HasPrefix(existing, local) {
		return fmt.Errorf("%w: %q (%d bytes) does not contain local segment %q (%d bytes)",
			wal.ErrSegmentConflict, objectKey, len(existing), localPath, len(local))
	}
	return nil
}

// replayLocalUpTo replays w's local entries up to upTo and returns those
// above it (wal.WAL.ReplayLocalUpTo); a WALWriter without it replays all.
func replayLocalUpTo(w WALWriter, db wal.RecoveryStore, afterSeq, upTo int64) (wal.LocalTail, error) {
	if r, ok := w.(interface {
		ReplayLocalUpTo(wal.RecoveryStore, int64, int64) (wal.LocalTail, error)
	}); ok {
		return r.ReplayLocalUpTo(db, afterSeq, upTo)
	}
	return wal.LocalTail{}, w.ReplayLocal(db, afterSeq)
}
