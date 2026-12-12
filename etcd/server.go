// Package etcd exposes a t4 Node as an etcd v3 gRPC server.
//
// Register wires the KV, Watch, Lease, Cluster, Maintenance, and Auth services
// onto a *grpc.Server. Any etcd v3 client — etcdctl, go.etcd.io/etcd/client/v3,
// Kubernetes — can talk to it without modification.
//
// Not all etcd RPCs are meaningful for a single-node embedded store; unimplemented
// ones return codes.Unimplemented.
package etcd

import (
	"context"
	"math"
	"runtime"
	"strconv"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	"github.com/t4db/t4"
	"github.com/t4db/t4/etcd/auth"
	"github.com/t4db/t4/internal/wal"
)

const (
	defaultMaxConcurrentStreams = math.MaxUint32
	defaultMaxRequestBytes      = int(1.5 * 1024 * 1024)
	grpcOverheadBytes           = 512 * 1024
	maxSendBytes                = math.MaxInt32
	emulatedETCDVersion         = "3.5.13"
)

// storageVersion is the data format version (the WAL format) of the
// databases this release serves. In format 2, T4 keeps leases and auth state
// in reserved revisioned keys, so their writes consume revisions that no watch
// event carries; tools that need etcd's revision behaviour can check it.
var storageVersion = strconv.Itoa(wal.WALFormatVersion)

// Server implements the etcd v3 gRPC protocol on top of a t4 Node.
type Server struct {
	etcdserverpb.UnimplementedKVServer
	etcdserverpb.UnimplementedWatchServer
	etcdserverpb.UnimplementedLeaseServer
	etcdserverpb.UnimplementedClusterServer
	etcdserverpb.UnimplementedMaintenanceServer

	node                *t4.Node
	authStore           *auth.Store
	tokens              *auth.TokenStore
	leaseLoopOnce       sync.Once
	advertiseClientURLs []string
}

// checkRequest returns PermissionDenied unless the user ctx authenticated as
// may make every check. It passes while auth is disabled. With auth enabled,
// a context that authenticated as no one is denied.
func (s *Server) checkRequest(ctx context.Context, checks []auth.RangeCheck) error {
	if s.authStore == nil || !s.authStore.IsEnabled() {
		return nil
	}
	user, ok := auth.UserFromContext(ctx)
	if !ok {
		return rpctypes.ErrGRPCPermissionDenied
	}
	return s.authStore.CheckRequest(user, checks)
}

// ServerOption configures an etcd protocol adapter at construction time.
type ServerOption func(*Server)

// WithAdvertiseClientURLs sets static client discovery endpoints. These URLs
// describe client entrypoints, not replication peers or dynamic membership.
func WithAdvertiseClientURLs(urls []string) ServerOption {
	return func(s *Server) {
		s.advertiseClientURLs = append([]string(nil), urls...)
	}
}

// New returns a Server backed by node. When authStore and tokens are non-nil,
// the Auth gRPC service is registered and RBAC is enforced on all KV/Watch
// calls.
func New(node *t4.Node, authStore *auth.Store, tokens *auth.TokenStore, opts ...ServerOption) *Server {
	s := &Server{node: node, authStore: authStore, tokens: tokens}
	for _, opt := range opts {
		opt(s)
	}
	s.maybeStartLeaseLoop()
	return s
}

// KeepaliveOptions configures the gRPC server's HTTP/2 keepalive enforcement
// and ping cadence. Field names mirror gRPC-Go's keepalive types and etcd's
// CLI flags (--grpc-keepalive-{min-time,interval,timeout}).
//
// The defaults match real etcd. The values are intentionally compatible with
// the etcd v3 client default (`DialKeepAliveTime: 30s`, PermitWithoutStream:
// true): MinTime=5s leaves comfortable headroom; PermitWithoutStream=true
// matches the client side so idle Watch streams aren't kicked.
//
// Without these defaults, gRPC-Go applies `MinTime: 5*time.Minute` /
// `PermitWithoutStream: false`, which causes the server to send
// `GOAWAY too_many_pings` against any etcd v3 client and drop in-flight RPCs.
type KeepaliveOptions struct {
	// MinTime is the minimum interval the server demands between client
	// pings during a quiet stream. Pings closer than this earn a strike;
	// two strikes trigger GOAWAY too_many_pings.
	MinTime time.Duration

	// PermitWithoutStream lets clients ping when no streams are active.
	// Required because etcd clients ping the connection itself, not a
	// specific stream.
	PermitWithoutStream bool

	// Time is the server-side keepalive ping interval (after this much
	// inactivity, the server pings the client). Etcd uses 2h.
	Time time.Duration

	// Timeout is how long the server waits for a ping ack before declaring
	// the connection dead.
	Timeout time.Duration
}

// DefaultKeepaliveOptions returns the etcd-compatible defaults.
func DefaultKeepaliveOptions() KeepaliveOptions {
	return KeepaliveOptions{
		MinTime:             5 * time.Second,
		PermitWithoutStream: true,
		Time:                2 * time.Hour,
		Timeout:             20 * time.Second,
	}
}

// Option configures NewServerOptions. Use WithKeepalive to override the
// keepalive policy.
type Option func(*serverConfig)

type serverConfig struct {
	keepalive            KeepaliveOptions
	maxConcurrentStreams uint32
	maxRecvMsgSize       int
	maxSendMsgSize       int
	streamWorkers        int
}

// WithKeepalive sets the keepalive enforcement policy and server ping params.
// Pass DefaultKeepaliveOptions() (with field overrides) for etcd-compatible
// behaviour.
func WithKeepalive(k KeepaliveOptions) Option {
	return func(c *serverConfig) { c.keepalive = k }
}

// WithGRPCLimits sets etcd-style gRPC transport limits. Zero values keep the
// default for that field.
func WithGRPCLimits(maxConcurrentStreams uint32, maxRecvMsgSize, maxSendMsgSize int) Option {
	return func(c *serverConfig) {
		if maxConcurrentStreams != 0 {
			c.maxConcurrentStreams = maxConcurrentStreams
		}
		if maxRecvMsgSize != 0 {
			c.maxRecvMsgSize = maxRecvMsgSize
		}
		if maxSendMsgSize != 0 {
			c.maxSendMsgSize = maxSendMsgSize
		}
	}
}

// WithStreamWorkers sets how many long-lived goroutines serve incoming RPCs.
// n > 0 sets the pool size, n < 0 disables the pool so every RPC gets a fresh
// goroutine (gRPC's default), and 0 keeps the default of
// DefaultStreamWorkers().
func WithStreamWorkers(n int) Option {
	return func(c *serverConfig) {
		if n != 0 {
			c.streamWorkers = n
		}
	}
}

// DefaultStreamWorkers returns the default RPC worker pool size.
//
// Without a pool gRPC starts a goroutine per RPC, and a read's path through
// Pebble runs deep enough that each one grows its stack several times on the
// way down. Copying those stacks measured as most of a Range handler's CPU. A
// worker grows its stack once and keeps it.
//
// A worker serving a streaming RPC (Watch, LeaseKeepAlive) is held for the
// stream's lifetime, and when every worker is busy gRPC falls back to a new
// goroutine per RPC. The pool is sized well above GOMAXPROCS so a few held
// streams leave room for unary calls, up to maxDefaultStreamWorkers. Without
// a CPU limit GOMAXPROCS is the host's core count, and the pool would keep
// thousands of mostly idle goroutines for the GC to scan; many long-lived
// streams take the whole pool either way, after which RPCs get a goroutine
// each as without a pool.
func DefaultStreamWorkers() int {
	return max(16, min(4*runtime.GOMAXPROCS(0), maxDefaultStreamWorkers))
}

// maxDefaultStreamWorkers caps DefaultStreamWorkers.
const maxDefaultStreamWorkers = 64

// NewServerOptions returns the gRPC server options needed to host the
// etcd v3 surface: auth interceptors (when authStore is non-nil) and a
// keepalive enforcement policy compatible with etcd v3 clients.
//
// Defaults come from DefaultKeepaliveOptions; pass WithKeepalive to override.
// TracingOptions returns gRPC server options that extract OpenTelemetry trace
// context from incoming etcd requests, so a client span links to the WAL and
// quorum spans T4 records for the resulting write.
//
// Pass the result to grpc.NewServer alongside NewServerOptions. A nil tp
// returns no options at all: the stats handler is not free when it has nothing
// to export — it tags every RPC and every message regardless of sampling, which
// measures as roughly a fifth of the allocations of a small Range. Tracing is
// opt-in, so the cost has to be opt-in with it. To inherit the global provider,
// pass otel.GetTracerProvider() explicitly.
func TracingOptions(tp trace.TracerProvider) []grpc.ServerOption {
	if tp == nil {
		return nil
	}
	return []grpc.ServerOption{
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithTracerProvider(tp))),
	}
}

func NewServerOptions(authStore *auth.Store, tokens *auth.TokenStore, opts ...Option) []grpc.ServerOption {
	cfg := serverConfig{
		keepalive:            DefaultKeepaliveOptions(),
		maxConcurrentStreams: defaultMaxConcurrentStreams,
		maxRecvMsgSize:       defaultMaxRequestBytes + grpcOverheadBytes,
		maxSendMsgSize:       maxSendBytes,
		streamWorkers:        DefaultStreamWorkers(),
	}
	for _, o := range opts {
		o(&cfg)
	}
	out := []grpc.ServerOption{
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             cfg.keepalive.MinTime,
			PermitWithoutStream: cfg.keepalive.PermitWithoutStream,
		}),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    cfg.keepalive.Time,
			Timeout: cfg.keepalive.Timeout,
		}),
		grpc.MaxConcurrentStreams(cfg.maxConcurrentStreams),
		grpc.MaxRecvMsgSize(cfg.maxRecvMsgSize),
		grpc.MaxSendMsgSize(cfg.maxSendMsgSize),
	}
	if cfg.streamWorkers > 0 {
		out = append(out, grpc.NumStreamWorkers(uint32(cfg.streamWorkers)))
	}
	if authStore != nil {
		unary, stream := auth.Interceptors(authStore, tokens)
		out = append(out,
			grpc.UnaryInterceptor(unary),
			grpc.StreamInterceptor(stream),
		)
	}
	return out
}

// Register wires the etcd services onto srv.
func (s *Server) Register(srv *grpc.Server) {
	etcdserverpb.RegisterKVServer(srv, s)
	etcdserverpb.RegisterWatchServer(srv, s)
	etcdserverpb.RegisterLeaseServer(srv, s)
	etcdserverpb.RegisterClusterServer(srv, s)
	etcdserverpb.RegisterMaintenanceServer(srv, s)

	if s.authStore != nil {
		authSvc := auth.NewService(s.authStore, s.tokens)
		authSvc.Header = s.header
		etcdserverpb.RegisterAuthServer(srv, authSvc)
	} else {
		etcdserverpb.RegisterAuthServer(srv, &etcdserverpb.UnimplementedAuthServer{})
	}

	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	reflection.Register(srv)
}

// revBase is what this node's revisions are shifted by on the wire; it is
// 0 for every store created since #483. See t4.Node.RevisionBase.
func (s *Server) revBase() int64 { return s.node.RevisionBase() }

// header builds a ResponseHeader from the current node state.
//
// Revision is the wire revision, not the internal t4 clock: see toEtcdRevision.
// Any new RPC that exposes a revision on the wire must go through toEtcdRevision
// (outgoing) or fromEtcdRevision (incoming) to stay consistent with this header.
func (s *Server) header() *etcdserverpb.ResponseHeader {
	return s.headerAt(s.node.CurrentRevision())
}

// headerAt builds a ResponseHeader pinned to a specific internal t4 revision.
//
// Mutating RPCs MUST use this with the commit revision returned by the node,
// not the global CurrentRevision after the call. Reading CurrentRevision is
// racy under concurrent writes — by the time the response is built another
// transaction may have advanced the clock, and the caller's view (e.g. a
// kube-apiserver computing the new resourceVersion) would diverge from the
// actual mod_revision recorded for the key. That mismatch surfaces to clients
// as "the object has been modified" 409 conflicts on the next Update.
func (s *Server) headerAt(rev int64) *etcdserverpb.ResponseHeader {
	return &etcdserverpb.ResponseHeader{
		ClusterId: 1,
		MemberId:  1,
		Revision:  toEtcdRevision(rev, s.revBase()),
		RaftTerm:  1,
	}
}

// toEtcdRevision maps a t4 revision to the etcd wire revision by adding the
// store's revision base (0 or 1; see t4.Node.RevisionBase).
//
// A store created before T4 reserved revision 1 for the state before any write
// took revision 1 for its first write, and the etcd API presented it as 2.
// Shifting that store's API surface by 1 keeps every wire revision it served
// before the upgrade. A store on etcd's own clock needs no shift.
func toEtcdRevision(rev, base int64) int64 {
	return rev + base
}

// fromEtcdRevision maps non-zero etcd wire revisions back to t4's revision
// clock. Revision 0 is a sentinel in etcd comparisons for absent keys, not a
// real storage revision, so it stays 0.
func fromEtcdRevision(rev, base int64) int64 {
	if rev <= 0 {
		return 0
	}
	return rev - base
}

// kvToProto converts a t4 KeyValue to the etcd wire format.
//
// ModRevision and CreateRevision are wire revisions (see toEtcdRevision); they
// must match the header revision produced by header() for the same underlying
// state so that clients comparing header rev to KV rev see a consistent world.
func kvToProto(kv *t4.KeyValue, base int64) *mvccpb.KeyValue {
	pb := &mvccpb.KeyValue{}
	fillKV(pb, kv, []byte(kv.Key), base)
	return pb
}

// fillKV sets pb from kv, with key holding kv.Key's bytes.
func fillKV(pb *mvccpb.KeyValue, kv *t4.KeyValue, key []byte, base int64) {
	version := kv.Version
	if version <= 0 {
		version = 1
	}
	pb.Key = key
	pb.Value = kv.Value
	pb.ModRevision = toEtcdRevision(kv.Revision, base)
	pb.CreateRevision = toEtcdRevision(kv.CreateRevision, base)
	pb.Lease = kv.Lease
	pb.Version = version
}

// protoBatch builds the mvccpb messages of responses from shared arrays
// instead of allocating each message and each key separately: messages are
// carved out of chunks, and keys are copied into a shared buffer. A chunk is
// never grown in place, so messages already handed out stay valid, and it is
// freed once none of its messages is referenced. Values are referenced, not
// copied, as in kvToProto. Not safe for concurrent use.
type protoBatch struct {
	revBase  int64 // see toEtcdRevision
	kvs      []mvccpb.KeyValue
	events   []mvccpb.Event
	keys     []byte
	kvChunk  int // size of the last chunk of each kind
	evChunk  int
	maxChunk int
}

// protoKeyBytes is the key buffer allotted per message in a chunk when a
// batch needs a new key buffer.
const protoKeyBytes = 64

// newProtoBatch returns a batch whose first chunks hold hint messages,
// growing by doubling up to maxChunk messages per chunk.
func newProtoBatch(hint, maxChunk int, base int64) *protoBatch {
	first := min(max(hint, 1), maxChunk)
	return &protoBatch{revBase: base, kvChunk: first / 2, evChunk: first / 2, maxChunk: maxChunk}
}

// newRangeBatch returns a batch sized for exactly the given KeyValues.
func newRangeBatch(kvs []*t4.KeyValue, base int64) *protoBatch {
	var keyBytes int
	for _, kv := range kvs {
		keyBytes += len(kv.Key)
	}
	b := &protoBatch{revBase: base, maxChunk: rangeProtoChunkMax}
	if len(kvs) > 0 {
		b.kvs = make([]mvccpb.KeyValue, len(kvs))
		b.kvChunk = len(kvs)
	}
	b.keys = make([]byte, 0, keyBytes)
	return b
}

// rangeProtoChunkMax and watchProtoChunkMax bound a chunk's message count. A
// watch keeps its batch for its lifetime, holding its last chunks even when
// idle, so its chunks are kept small: about 4 KB at most per watch.
const (
	rangeProtoChunkMax = 1024
	watchProtoChunkMax = 16
)

func (b *protoBatch) nextKV() *mvccpb.KeyValue {
	if len(b.kvs) == 0 {
		b.kvChunk = min(max(2*b.kvChunk, 1), b.maxChunk)
		b.kvs = make([]mvccpb.KeyValue, b.kvChunk)
	}
	pb := &b.kvs[0]
	b.kvs = b.kvs[1:]
	return pb
}

func (b *protoBatch) nextEvent() *mvccpb.Event {
	if len(b.events) == 0 {
		b.evChunk = min(max(2*b.evChunk, 1), b.maxChunk)
		b.events = make([]mvccpb.Event, b.evChunk)
	}
	ev := &b.events[0]
	b.events = b.events[1:]
	return ev
}

// key copies k into the shared key buffer. The returned slice's capacity
// ends at its length, so appending to it cannot overwrite the next key.
func (b *protoBatch) key(k string) []byte {
	if len(k) > cap(b.keys)-len(b.keys) {
		b.keys = make([]byte, 0, max(len(k), protoKeyBytes*max(b.kvChunk, 1)))
	}
	off := len(b.keys)
	b.keys = append(b.keys, k...)
	return b.keys[off:len(b.keys):len(b.keys)]
}

// kv is kvToProto building from the batch.
func (b *protoBatch) kv(kv *t4.KeyValue) *mvccpb.KeyValue {
	pb := b.nextKV()
	fillKV(pb, kv, b.key(kv.Key), b.revBase)
	return pb
}

// event is eventToProto building from the batch.
func (b *protoBatch) event(e t4.Event) *mvccpb.Event {
	ev := b.nextEvent()
	if e.Type == t4.EventDelete {
		ev.Type = mvccpb.DELETE
		// etcd reports a deletion as a tombstone: only the key and the
		// revision of the delete. The deleted value's metadata is in PrevKv.
		ev.Kv = b.nextKV()
		ev.Kv.Key = b.key(e.KV.Key)
		ev.Kv.ModRevision = toEtcdRevision(e.KV.Revision, b.revBase)
	} else {
		ev.Type = mvccpb.PUT
		ev.Kv = b.kv(e.KV)
	}
	if e.PrevKV != nil {
		ev.PrevKv = b.kv(e.PrevKV)
	}
	return ev
}

// unimplemented returns a standard gRPC unimplemented error.
func unimplemented() error {
	return status.Error(codes.Unimplemented, "not supported")
}

// ── Cluster (stubs) ──────────────────────────────────────────────────────────

func (s *Server) MemberAdd(_ context.Context, _ *etcdserverpb.MemberAddRequest) (*etcdserverpb.MemberAddResponse, error) {
	return nil, unimplemented()
}
func (s *Server) MemberRemove(_ context.Context, _ *etcdserverpb.MemberRemoveRequest) (*etcdserverpb.MemberRemoveResponse, error) {
	return nil, unimplemented()
}
func (s *Server) MemberUpdate(_ context.Context, _ *etcdserverpb.MemberUpdateRequest) (*etcdserverpb.MemberUpdateResponse, error) {
	return nil, unimplemented()
}
func (s *Server) MemberList(_ context.Context, _ *etcdserverpb.MemberListRequest) (*etcdserverpb.MemberListResponse, error) {
	if len(s.advertiseClientURLs) == 0 {
		return nil, status.Error(codes.Unimplemented, "client endpoint discovery requires configured advertised client URLs (--advertise-client-urls)")
	}
	return &etcdserverpb.MemberListResponse{
		Header: s.header(),
		Members: []*etcdserverpb.Member{{
			ID:         1,
			Name:       "t4",
			ClientURLs: append([]string(nil), s.advertiseClientURLs...),
		}},
	}, nil
}
func (s *Server) MemberPromote(_ context.Context, _ *etcdserverpb.MemberPromoteRequest) (*etcdserverpb.MemberPromoteResponse, error) {
	return nil, unimplemented()
}

// ── Maintenance ──────────────────────────────────────────────────────────────

// Alarm returns an empty alarm list. T4 has no quota or corruption alarm
// subsystem — Pebble manages storage internally with no fixed size cap.
func (s *Server) Alarm(_ context.Context, _ *etcdserverpb.AlarmRequest) (*etcdserverpb.AlarmResponse, error) {
	return &etcdserverpb.AlarmResponse{Header: s.header()}, nil
}

// Status returns basic node status: current revision, leader, version, the
// local Pebble size as DbSize and the part of it in use as DbSizeInUse, and
// the database's data format version as StorageVersion, where etcd reports
// its storage schema version.
func (s *Server) Status(_ context.Context, _ *etcdserverpb.StatusRequest) (*etcdserverpb.StatusResponse, error) {
	dbSize, err := s.node.DBSize()
	if err != nil {
		return nil, err
	}
	// Tools that defragment etcd do so when DbSize is well above
	// DbSizeInUse. Left at 0, T4 would look entirely fragmented.
	inUse, err := s.node.DBSizeInUse()
	if err != nil {
		return nil, err
	}
	rev := s.node.CurrentRevision()
	leader := uint64(0)
	if s.node.IsLeader() {
		leader = 1
	}
	etcdRev := toEtcdRevision(rev, s.revBase())
	return &etcdserverpb.StatusResponse{
		Header:           s.header(),
		Version:          emulatedETCDVersion,
		StorageVersion:   storageVersion,
		DbSize:           dbSize,
		DbSizeInUse:      min(inUse, dbSize),
		Leader:           leader,
		RaftIndex:        uint64(etcdRev),
		RaftAppliedIndex: uint64(etcdRev),
		RaftTerm:         1,
	}, nil
}

// Defragment is a no-op — Pebble manages compaction internally.
func (s *Server) Defragment(_ context.Context, _ *etcdserverpb.DefragmentRequest) (*etcdserverpb.DefragmentResponse, error) {
	return &etcdserverpb.DefragmentResponse{Header: s.header()}, nil
}

func (s *Server) Hash(_ context.Context, _ *etcdserverpb.HashRequest) (*etcdserverpb.HashResponse, error) {
	return nil, unimplemented()
}

// HashKV hashes this node's key history up to the requested revision, so
// clients can check that replicas agree, as etcd members are checked. The
// hash is comparable between T4 nodes only, not with etcd's.
func (s *Server) HashKV(_ context.Context, r *etcdserverpb.HashKVRequest) (*etcdserverpb.HashKVResponse, error) {
	h, err := s.node.HashKV(fromEtcdRevision(r.Revision, s.revBase()))
	if err != nil {
		return nil, kvError(err)
	}
	// Like etcd, a store that was never compacted reports -1.
	compactRev := int64(-1)
	if h.CompactRevision > 0 {
		compactRev = toEtcdRevision(h.CompactRevision, s.revBase())
	}
	return &etcdserverpb.HashKVResponse{
		Header:          s.headerAt(h.CurrentRevision),
		Hash:            h.Hash,
		CompactRevision: compactRev,
		HashRevision:    toEtcdRevision(h.Revision, s.revBase()),
	}, nil
}
func (s *Server) Snapshot(_ *etcdserverpb.SnapshotRequest, _ etcdserverpb.Maintenance_SnapshotServer) error {
	return unimplemented()
}
func (s *Server) MoveLeader(_ context.Context, _ *etcdserverpb.MoveLeaderRequest) (*etcdserverpb.MoveLeaderResponse, error) {
	return nil, unimplemented()
}
func (s *Server) Downgrade(_ context.Context, _ *etcdserverpb.DowngradeRequest) (*etcdserverpb.DowngradeResponse, error) {
	return nil, unimplemented()
}
