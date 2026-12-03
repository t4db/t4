package t4

import (
	"context"
	"os"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/credentials"

	"github.com/t4db/t4/internal/wal"
	"github.com/t4db/t4/pkg/object"
)

// ReadConsistency controls the consistency guarantee for read operations served
// by the etcd adapter. It acts as a server-side override on top of the per-request
// Serializable flag sent by etcd clients.
type ReadConsistency string

const (
	// ReadConsistencyLinearizable (default) respects each request's Serializable
	// flag: linearizable requests use the ReadIndex pattern (follower syncs to the
	// leader's revision before serving); serializable requests are served locally
	// without any leader contact.
	ReadConsistencyLinearizable ReadConsistency = "linearizable"

	// ReadConsistencySerializable forces all reads to be served from the local
	// Pebble store, bypassing the ReadIndex sync even when the client requests
	// linearizability. Reads are fast (~450 ns on a single node) and scale
	// horizontally, but a follower may return data that is slightly behind the
	// leader. Choose this when throughput and horizontal read scaling matter more
	// than strict linearizability (e.g., when each API server has a dedicated
	// t4 leader).
	ReadConsistencySerializable ReadConsistency = "serializable"
)

// FollowerWaitMode controls how many follower ACKs a leader waits for before
// applying a batch locally and acknowledging the write to the client.
// Consensus is how a multi-node cluster picks its leader and commits writes.
type Consensus string

const (
	// ConsensusLock: the leader holds a lock in object storage (default).
	ConsensusLock Consensus = "lock"
	// ConsensusRaft: a majority of InitialCluster elects the leader and
	// commits each write (docs/design/raft-mode.md). In development: it does
	// not use object storage yet, and reads are not linearizable on
	// followers.
	ConsensusRaft Consensus = "raft"
)

type FollowerWaitMode string

const (
	// FollowerWaitNone skips follower ACK waiting entirely.
	FollowerWaitNone FollowerWaitMode = "none"

	// FollowerWaitQuorum waits for a majority of the cluster. Since the leader
	// already has the entry durably in its WAL, this means waiting for enough
	// followers to reach quorum with the leader included.
	FollowerWaitQuorum FollowerWaitMode = "quorum"

	// FollowerWaitAll waits for every connected follower present when the batch
	// starts waiting.
	FollowerWaitAll FollowerWaitMode = "all"
)

// AutoCompactMode selects the automatic history compaction strategy.
type AutoCompactMode string

const (
	// AutoCompactOff disables automatic history compaction.
	AutoCompactOff AutoCompactMode = "off"

	// AutoCompactTime keeps history newer than AutoCompactRetention.
	AutoCompactTime AutoCompactMode = "time"

	// AutoCompactRevision keeps the last AutoCompactRevisionRetention revisions.
	AutoCompactRevision AutoCompactMode = "revision"
)

// WAL is the write-ahead log implementation used by Node. The default opens
// T4's filesystem WAL. Advanced embedders can provide an alternate
// implementation for constrained runtimes such as browser WASM demos.
type WALWriter interface {
	Open(dir string, term uint64, startRev int64) error
	ReplayLocal(db wal.RecoveryStore, afterRev int64) error
	Append(e *wal.Entry) error
	AppendBatch(ctx context.Context, entries []*wal.Entry) error
	SealAndFlush(nextSeq int64) error
	Close() error
}

// Config holds all configuration for a Node.
type Config struct {
	// ── Read consistency ─────────────────────────────────────────────────────

	// ReadConsistency controls the consistency guarantee for reads served
	// through the etcd adapter.
	// Default: ReadConsistencyLinearizable (etcd-compatible; free for
	// leaders and single-node deployments since the sync is a no-op).
	ReadConsistency ReadConsistency

	// HistoryRingSize enables the in-memory recent-history ring holding the
	// changed keys (but not their values) of the last N revisions. A read
	// pinned to a covered revision then builds its undo map in memory and
	// touches only the changed keys' records, instead of scanning every log
	// record written since the pin — which is O(all writes since the pin)
	// and is paid once per paginated page. The ring is per-node memory:
	// bounded by N revisions worth of changed key names.
	//
	// Revisions that fall out of the ring are served by the existing Pebble
	// undo/replay paths, so the ring changes read cost, never correctness.
	// It starts empty at open and warms from new writes.
	//
	// 0 keeps the default (16384 revisions); a negative value disables the
	// ring entirely.
	HistoryRingSize int

	// ── Storage ──────────────────────────────────────────────────────────────

	// DataDir is the directory used for local Pebble data and WAL segments.
	// Required.
	DataDir string

	// InlineValueMax stores values up to this many bytes in their key's index
	// entry as well as the change log, so Get and List read them in key order
	// instead of one log lookup per key: a range of large values (database
	// pages, say) reads sequentially rather than at random. Live values then
	// take about twice the space and write bytes. Entries are converted as
	// keys are next written; turning it off later needs no migration.
	//
	// 0, the default, inlines nothing.
	InlineValueMax int

	// PebbleOptions are appended to T4's Pebble options before opening the
	// local state machine. This is an expert hook; production deployments
	// normally leave it empty.
	PebbleOptions []func(*pebble.Options)

	// WAL overrides the filesystem WAL. Open is called during Node startup.
	// This is an expert hook for alternate runtimes; production deployments
	// normally leave it nil.
	WAL WALWriter

	// ObjectStore is used to archive WAL segments and checkpoints and to run
	// leader election. If nil the node runs in single-node mode.
	ObjectStore object.Store

	// RestorePoint, if set, causes the node to bootstrap from a specific
	// point in time on first boot rather than reading the latest checkpoint
	// from ObjectStore. See RestorePoint for details.
	RestorePoint *RestorePoint

	// BranchPoint, if set, causes the node to bootstrap from a specific source
	// checkpoint on first boot. Unlike RestorePoint, it does not require S3
	// versioning. The source store's SST files are shared until the branch node
	// creates its own checkpoints and compacts away the inherited data.
	// Ignored on subsequent restarts (when local data directory already exists).
	BranchPoint *BranchPoint

	// AncestorStore is the object store of the source node, set for branch nodes.
	// When non-nil, checkpoint.Write skips uploading SST files already present in
	// AncestorStore and records them as AncestorSSTFiles instead.
	AncestorStore object.Store

	// SegmentMaxSize is the byte threshold that triggers WAL segment rotation.
	// Default: 50 MB.
	SegmentMaxSize int64

	// SegmentMaxAge is the time threshold that triggers WAL segment rotation
	// and, when WALSyncUpload is false, the maximum interval between async S3
	// uploads. Default: 10 s.
	SegmentMaxAge time.Duration

	// WALSyncUpload controls whether WAL segments are uploaded to S3
	// synchronously before a write is acknowledged in single-node mode.
	//
	// true (default): each write blocks until its WAL segment is durably in
	// S3. Safe even if local disk is ephemeral (e.g. emptyDir in Kubernetes).
	//
	// false: uploads happen asynchronously every SegmentMaxAge. Write latency
	// is much lower, but up to SegmentMaxAge of acknowledged writes can be lost
	// if local storage is destroyed before the upload completes. Use this when
	// local storage is already durable (e.g. a PVC).
	//
	// In multi-node mode follower ACKs provide durability, so uploads stay
	// asynchronous while any follower is connected, whatever this is set to.
	// While no follower is connected the leader uploads each batch before
	// acknowledging it, also whatever this is set to: object storage is then
	// the only other copy of a write, and a follower may catch up from it and
	// take over only while it holds every acknowledged write
	// (docs/design/takeover-fence.md). This setting therefore only matters in
	// single-node mode.
	WALSyncUpload *bool

	// CheckpointInterval controls how often the leader writes a checkpoint.
	// Default: 15 minutes.
	CheckpointInterval time.Duration

	// CheckpointEntries triggers a checkpoint after this many WAL entries
	// regardless of time. 0 means disabled.
	CheckpointEntries int64

	// AutoCompactMode selects the automatic history compaction strategy.
	// Empty means infer from the retention fields: time when
	// AutoCompactRetention > 0, revision when AutoCompactRevisionRetention > 0,
	// otherwise off.
	AutoCompactMode AutoCompactMode

	// AutoCompactRetention configures time-window autocompaction. The leader
	// periodically compacts history older than this duration while preserving
	// current key values.
	// Default: 0 (disabled).
	AutoCompactRetention time.Duration

	// AutoCompactRevisionRetention enables revision-window autocompaction when
	// AutoCompactMode is revision. The leader keeps approximately this many
	// recent revisions and compacts older history.
	// Default: 0 (disabled).
	AutoCompactRevisionRetention int64

	// AutoCompactInterval controls how often the leader checks whether the
	// autocompaction watermark can advance. Defaults to AutoCompactSampleInterval
	// in time mode and 1 minute in revision mode.
	AutoCompactInterval time.Duration

	// AutoCompactSampleInterval controls how often T4 records revision/time
	// samples used to map a retention cutoff to a revision. Coarser values
	// retain up to roughly this much extra history. Default:
	// clamp(AutoCompactRetention/7, 1 minute, 24 hours).
	AutoCompactSampleInterval time.Duration

	// ── Multi-node (leader election + replication) ────────────────────────────
	//
	// Multi-node mode is enabled when PeerListenAddr is non-empty.
	// ObjectStore must also be configured (it hosts the leader lock).

	// Consensus picks how the leader is chosen and writes committed.
	// Default: ConsensusLock.
	Consensus Consensus

	// InitialCluster lists every member of a Raft mode cluster, this node
	// included, as NodeID → peer address. Required in Raft mode, and the
	// same on every member.
	InitialCluster map[string]string

	// NodeID is a stable, unique identifier for this node.
	// Defaults to the machine hostname.
	NodeID string

	// PeerListenAddr is the address on which the peer WAL-streaming gRPC
	// server listens (e.g. "0.0.0.0:3380"). Empty → single-node mode.
	PeerListenAddr string

	// AdvertisePeerAddr is the address followers use to reach this node's peer
	// server. Defaults to PeerListenAddr.
	AdvertisePeerAddr string

	// LeaderWatchInterval is how often a leader that hears all its followers
	// renews its lock; the lock then stays valid for three times as long.
	// Longer intervals mean fewer object-storage requests, but a node that
	// never heard the leader waits up to three intervals before taking over,
	// and a leader cut off from object storage keeps serving its followers
	// for as long. While a follower is silent the leader renews every 2
	// seconds regardless. Minimum 2 seconds. Default: 20 seconds.
	LeaderWatchInterval time.Duration

	// HeartbeatInterval is how often leader and followers exchange heartbeats.
	// A leader that dies is taken over by a follower 6 heartbeats after that
	// follower last heard it (1.5 s at the default); shorter means faster
	// failover, and a pause or network hiccup that long a spurious one. The
	// leader's value decides, so set the same on every node. Between 50 ms and
	// 250 ms: nodes of earlier releases assume 250 ms. Default: 250 ms.
	HeartbeatInterval time.Duration

	// FollowerMaxRetries is the number of consecutive stream failures a follower
	// that never heard the leader's heartbeats tolerates before attempting a
	// TakeOver election. One that heard them attempts it once it has not heard
	// the leader for 7 seconds, the earliest a takeover may succeed.
	// Default: 5.
	FollowerMaxRetries int

	// FollowerWaitMode controls how many follower ACKs the leader waits for
	// before applying a batch to Pebble and acknowledging it to the client.
	// Default: FollowerWaitQuorum.
	FollowerWaitMode FollowerWaitMode

	// PeerBufferSize is the number of WAL entries the leader buffers for
	// follower catch-up. Default: 10 000.
	PeerBufferSize int

	// PeerBufferBytes bounds that same buffer in memory. Entries are
	// retained with their values, so the entry count alone does not bound
	// what the leader holds: 10 000 entries is tens of megabytes of small
	// objects and gigabytes of large ones. Whichever bound is reached first
	// evicts the oldest entries; a follower that falls behind the buffer
	// resyncs instead. Default: 64 MiB; a negative value leaves the buffer
	// bounded by PeerBufferSize alone, as it was before this bound existed.
	PeerBufferBytes int

	// WatchSendTimeout is the maximum time the etcd Watch surface waits for
	// a single WatchResponse to enter the per-stream send buffer before the
	// watch is considered slow and canceled. On cancellation the server
	// best-effort sends `Canceled=true, CancelReason="mvcc: watcher is
	// slow"` and releases the per-watch goroutine; other watches on the
	// same stream are unaffected. Default: 30 s.
	WatchSendTimeout time.Duration

	// PeerServerTLS is the transport credentials used by the leader's peer
	// gRPC server. Nil means plaintext (only safe inside a trusted network).
	PeerServerTLS credentials.TransportCredentials

	// PeerClientTLS is the transport credentials used by a follower's peer
	// gRPC client. Must be set when PeerServerTLS is set on the leader.
	PeerClientTLS credentials.TransportCredentials

	// ── Observability ────────────────────────────────────────────────────────

	// Logger, if set, receives all t4 log output.  When nil the global
	// logrus logger is used (logrus.StandardLogger()).
	//
	// In embedded mode, supply your own Logger to control destination, level,
	// and format independently from t4's internals.  This also silences the
	// noisy Pebble storage-engine messages (WAL recovery, compaction) which
	// are downgraded to DEBUG by the built-in Pebble adapter – so setting
	// your logger's level to INFO or above is enough to hide them.
	//
	// *logrus.Logger already implements Logger.  For other libraries:
	//
	//	// Silence all t4 output:
	//	cfg.Logger = t4.NoopLogger
	//
	//	// Logrus at warn level:
	//	l := logrus.New()
	//	l.SetLevel(logrus.WarnLevel)
	//	cfg.Logger = l
	Logger Logger

	// MetricsRegisterer is the Prometheus registerer used to register all
	// t4 metrics. When nil, prometheus.DefaultRegisterer is used.
	// Pass a *prometheus.Registry to isolate t4 metrics from the global
	// registry (useful when embedding t4 in applications that manage their
	// own Prometheus registries). The first registration also sets the gatherer
	// served by Node.ServeMetrics when the registerer implements
	// prometheus.Gatherer; otherwise /metrics falls back to
	// prometheus.DefaultGatherer.
	MetricsRegisterer prometheus.Registerer

	// TracerProvider supplies the OpenTelemetry tracer used to span the write
	// path (forward, WAL append, quorum wait) and linearizable reads. When nil,
	// tracing is off: no spans are created, and a global provider set with
	// otel.SetTracerProvider is not picked up. To inherit the global provider,
	// pass otel.GetTracerProvider() explicitly.
	//
	// Spans never carry key names — see keyScope in writes.go for what is
	// recorded instead and why.
	TracerProvider trace.TracerProvider

	// ObjectStoreEncryption, when non-nil, encrypts all object-store data at
	// rest using AES-256-GCM. Local Pebble files and local WAL files remain
	// plaintext.
	ObjectStoreEncryption *ObjectStoreEncryptionConfig
}

// ObjectStoreEncryptionConfig holds object-store encryption settings.
type ObjectStoreEncryptionConfig struct {
	// KeyProvider supplies the AES-256 key used to encrypt and decrypt object
	// bodies. It must be non-nil when ObjectStoreEncryption is set.
	KeyProvider object.KeyProvider
}

func (c *Config) setDefaults() {
	if c.ReadConsistency == "" {
		c.ReadConsistency = ReadConsistencyLinearizable
	}
	if c.SegmentMaxSize == 0 {
		c.SegmentMaxSize = 50 << 20
	}
	if c.SegmentMaxAge == 0 {
		c.SegmentMaxAge = 10 * time.Second
	}
	if c.CheckpointInterval == 0 {
		c.CheckpointInterval = 15 * time.Minute
	}
	if c.AutoCompactMode == "" {
		switch {
		case c.AutoCompactRetention > 0:
			c.AutoCompactMode = AutoCompactTime
		case c.AutoCompactRevisionRetention > 0:
			c.AutoCompactMode = AutoCompactRevision
		default:
			c.AutoCompactMode = AutoCompactOff
		}
	}
	switch c.AutoCompactMode {
	case AutoCompactTime:
		if c.AutoCompactSampleInterval <= 0 {
			c.AutoCompactSampleInterval = defaultAutoCompactSampleInterval(c.AutoCompactRetention)
		}
		if c.AutoCompactInterval <= 0 {
			c.AutoCompactInterval = c.AutoCompactSampleInterval
		}
	case AutoCompactRevision:
		if c.AutoCompactInterval <= 0 {
			c.AutoCompactInterval = time.Minute
		}
	}
	if c.WALSyncUpload == nil {
		t := true
		c.WALSyncUpload = &t // default: sync for single-node safety
	}
	if c.NodeID == "" {
		if h, err := os.Hostname(); err == nil {
			c.NodeID = h
		} else {
			c.NodeID = "node-0"
		}
	}
	if c.Consensus == "" {
		c.Consensus = ConsensusLock
	}
	if c.AdvertisePeerAddr == "" {
		c.AdvertisePeerAddr = c.PeerListenAddr
	}
	if c.LeaderWatchInterval == 0 {
		c.LeaderWatchInterval = 20 * time.Second
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = heartbeatInterval
	}
	if c.FollowerMaxRetries == 0 {
		c.FollowerMaxRetries = 5
	}
	if c.FollowerWaitMode == "" {
		c.FollowerWaitMode = FollowerWaitQuorum
	}
	if c.PeerBufferSize == 0 {
		c.PeerBufferSize = 10_000
	}
	if c.PeerBufferBytes == 0 {
		c.PeerBufferBytes = 64 << 20
	}
	if c.WatchSendTimeout == 0 {
		c.WatchSendTimeout = 30 * time.Second
	}
	if c.HistoryRingSize == 0 {
		c.HistoryRingSize = 16384
	}
	if c.Logger == nil {
		c.Logger = defaultLogger()
	}
}

func defaultAutoCompactSampleInterval(retention time.Duration) time.Duration {
	interval := retention / 7
	if interval < time.Minute {
		return time.Minute
	}
	if interval > 24*time.Hour {
		return 24 * time.Hour
	}
	return interval
}
