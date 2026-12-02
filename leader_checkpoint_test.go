package t4

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"

	"github.com/t4db/t4/internal/checkpoint"
	"github.com/t4db/t4/internal/election"
	"github.com/t4db/t4/pkg/object"
)

// blockingStore delays object-store Puts like a slow remote object store,
// signals when the first checkpoint object starts uploading and holds
// checkpoint objects until release is closed, so a test can observe the system
// while a checkpoint upload is still in flight. WAL and SST
// uploads don't count: the WAL seal and Pebble flush queue them while the
// checkpoint still holds the write fence. WAL uploads aren't delayed: a leader
// without followers uploads WAL synchronously, so a write may wait for the
// segment the checkpoint sealed, which isn't the checkpoint upload.
type blockingStore struct {
	object.Store
	delay    time.Duration
	firstPut chan struct{}
	release  chan struct{}
	once     sync.Once
	mu       sync.Mutex
	putKeys  []string
	trace    []string
	t0       time.Time
}

func (s *blockingStore) Put(ctx context.Context, key string, r io.Reader) error {
	start := time.Since(s.t0)
	if strings.HasPrefix(key, "checkpoint/") {
		s.once.Do(func() { close(s.firstPut) })
	}
	s.mu.Lock()
	s.putKeys = append(s.putKeys, key)
	s.mu.Unlock()
	if !strings.HasPrefix(key, "wal/") {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if strings.HasPrefix(key, "checkpoint/") {
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	err := s.Store.Put(ctx, key, r)
	s.mu.Lock()
	s.trace = append(s.trace, fmt.Sprintf("put %-60q start=%dms end=%dms", key, start.Milliseconds(), time.Since(s.t0).Milliseconds()))
	s.mu.Unlock()
	return err
}

// TestCheckpointUploadDoesNotBlockWrites pins the fixed write-fence scope: the
// store copy, WAL seal and Pebble flush happen under fenceMu, but the
// object-store upload runs with the fence released. A write admitted while the
// upload is still running must complete before the upload does (previously it
// waited for every checkpoint PUT: the ~500ms-per-15min write p99 tail). The
// store holds the upload until the write returns, so the test doesn't depend
// on how fast the runner is.
func TestCheckpointUploadDoesNotBlockWrites(t *testing.T) {
	store := &blockingStore{
		Store:    object.NewMem(),
		delay:    300 * time.Millisecond,
		firstPut: make(chan struct{}),
		release:  make(chan struct{}),
		t0:       time.Now(),
	}
	// Async WAL upload, as in production (default is sync for safety, which
	// would make every write pay an object-store PUT and swamp the signal).
	walSyncUpload := false
	n, err := Open(Config{
		DataDir:            filepath.Join(t.TempDir(), "db"),
		ObjectStore:        store,
		WALSyncUpload:      &walSyncUpload,
		CheckpointInterval: time.Hour, // keep the ticker out of the way
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = n.Close() }()

	ctx := context.Background()
	if _, err := n.Put(ctx, "k1", []byte("v1"), 0); err != nil {
		t.Fatalf("Put k1: %v", err)
	}

	// Whichever of this and checkpointLoop's startup checkpoint sees k1 does
	// the upload; checkpointMu keeps them from overlapping.
	cpDone := make(chan struct{})
	go func() {
		n.maybeCheckpoint(ctx)
		close(cpDone)
	}()

	// Wait until the checkpoint reaches its first object-store PUT, then write:
	// with the fence released before the upload, this Put only waits on local
	// WAL + Pebble, so it returns while the upload is still held.
	select {
	case <-store.firstPut:
	case <-time.After(5 * time.Second):
		close(store.release)
		t.Fatal("checkpoint did not start uploading within 5s")
	}
	putErr := make(chan error, 1)
	go func() {
		_, err := n.Put(ctx, "k2", []byte("v2"), 0)
		putErr <- err
	}()
	select {
	case err := <-putErr:
		if err != nil {
			t.Errorf("Put k2 during checkpoint upload: %v", err)
		}
	case <-time.After(5 * time.Second):
		store.mu.Lock()
		t.Errorf("Put blocked by checkpoint upload")
		for _, line := range store.trace {
			t.Log(line)
		}
		store.mu.Unlock()
	}
	close(store.release)

	<-cpDone
	store.mu.Lock()
	puts := append([]string(nil), store.putKeys...)
	store.mu.Unlock()
	var manifest bool
	for _, k := range puts {
		if filepath.Base(k) == "latest" {
			manifest = true
		}
	}
	if !manifest {
		t.Errorf("checkpoint upload never wrote the manifest; puts: %v", puts)
	}
}

// manifestStore records every manifest/latest write and can fail checkpoint
// index uploads on demand. Index uploads for older sequences are delayed
// longer, so concurrent checkpoints, if any were allowed, would write
// manifest/latest out of order.
type manifestStore struct {
	object.Store
	failIndex atomic.Bool
	mu        sync.Mutex
	seqs      []int64
}

func (s *manifestStore) Put(ctx context.Context, key string, r io.Reader) error {
	if key == checkpoint.ManifestKey {
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		var m checkpoint.Manifest
		if err := json.Unmarshal(b, &m); err != nil {
			return err
		}
		s.mu.Lock()
		s.seqs = append(s.seqs, m.LastSequence)
		s.mu.Unlock()
		return s.Store.Put(ctx, key, bytes.NewReader(b))
	}
	if filepath.Base(key) == "manifest.json" {
		if s.failIndex.Load() {
			return errors.New("injected checkpoint index failure")
		}
		b, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		var idx checkpoint.CheckpointIndex
		if err := json.Unmarshal(b, &idx); err != nil {
			return err
		}
		time.Sleep(time.Duration(max(0, 200-20*idx.LastSequence)) * time.Millisecond)
		return s.Store.Put(ctx, key, bytes.NewReader(b))
	}
	return s.Store.Put(ctx, key, r)
}

func (s *manifestStore) manifestSeqs() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.seqs...)
}

func openCheckpointTestNode(t *testing.T, store object.Store, opts ...func(*pebble.Options)) *Node {
	t.Helper()
	walSyncUpload := false
	n, err := Open(Config{
		DataDir:            filepath.Join(t.TempDir(), "db"),
		ObjectStore:        store,
		WALSyncUpload:      &walSyncUpload,
		CheckpointInterval: time.Hour, // keep the ticker out of the way
		PebbleOptions:      opts,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// TestCheckpointRequestsKeepManifestMonotonic pins that checkpoints are
// serialized by checkpointMu now that the write fence no longer covers
// the upload: concurrent forced checkpoints interleaved with writes must never
// move manifest/latest backwards.
func TestCheckpointRequestsKeepManifestMonotonic(t *testing.T) {
	store := &manifestStore{Store: object.NewMem()}
	n := openCheckpointTestNode(t, store)
	ctx := context.Background()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := n.Put(ctx, fmt.Sprintf("k%d", i), []byte("v"), 0); err != nil {
				t.Errorf("Put: %v", err)
				return
			}
			n.forceCheckpoint(ctx)
		}()
	}
	wg.Wait()

	seqs := store.manifestSeqs()
	if len(seqs) == 0 {
		t.Fatal("no manifest written")
	}
	for i := 1; i < len(seqs); i++ {
		if seqs[i] < seqs[i-1] {
			t.Fatalf("manifest/latest went backwards: %v", seqs)
		}
	}
	if last := seqs[len(seqs)-1]; last != n.db.Load().LastSequence() {
		t.Errorf("final manifest seq=%d, want last sequence %d", last, n.db.Load().LastSequence())
	}
}

// TestFailedCheckpointIsRetried pins that entriesSinceCheckpoint is only
// discounted after a checkpoint is durably written: a failed upload must leave
// the counter non-zero so the next maybeCheckpoint retries.
func TestFailedCheckpointIsRetried(t *testing.T) {
	store := &manifestStore{Store: object.NewMem()}
	n := openCheckpointTestNode(t, store)
	ctx := context.Background()

	if _, err := n.Put(ctx, "k", []byte("v"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	store.failIndex.Store(true)
	n.maybeCheckpoint(ctx)
	if got := atomic.LoadInt64(&n.entriesSinceCheckpoint); got == 0 {
		t.Fatal("entriesSinceCheckpoint reset by a failed checkpoint; it would never be retried")
	}
	if seqs := store.manifestSeqs(); len(seqs) != 0 {
		t.Fatalf("failed checkpoint wrote manifest: %v", seqs)
	}

	store.failIndex.Store(false)
	n.maybeCheckpoint(ctx)
	if len(store.manifestSeqs()) == 0 {
		t.Fatal("retry did not write a checkpoint")
	}
	if got := atomic.LoadInt64(&n.entriesSinceCheckpoint); got != 0 {
		t.Errorf("entriesSinceCheckpoint=%d after successful checkpoint, want 0", got)
	}
}

// landingStore models a slow object store whose in-flight PUTs land even if
// the caller gives up on them, and records the order in which PUTs land.
// Checkpoint PUTs are slow; everything else is immediate.
type landingStore struct {
	*object.Mem
	delay    time.Duration
	firstPut chan struct{}
	once     sync.Once
	mu       sync.Mutex
	landed   []string
}

func (s *landingStore) Put(ctx context.Context, key string, r io.Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if key == checkpoint.ManifestKey || strings.HasPrefix(key, "checkpoint/") {
		s.once.Do(func() { close(s.firstPut) })
		// Already on the wire: a cancelled PUT still lands.
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
		}
	}
	if err := s.Mem.Put(context.Background(), key, bytes.NewReader(b)); err != nil {
		return err
	}
	s.land(key)
	return nil
}

// The election lock is written with conditional PUTs; record those too.
func (s *landingStore) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	if err := s.Mem.PutIfAbsent(ctx, key, r); err != nil {
		return err
	}
	s.land(key)
	return nil
}

func (s *landingStore) PutIfMatch(ctx context.Context, key string, r io.Reader, matchETag string) error {
	if err := s.Mem.PutIfMatch(ctx, key, r, matchETag); err != nil {
		return err
	}
	s.land(key)
	return nil
}

func (s *landingStore) land(key string) {
	s.mu.Lock()
	s.landed = append(s.landed, key)
	s.mu.Unlock()
}

// TestGracefulShutdownStopsCheckpointUpload pins that a graceful leader
// shutdown waits out an in-flight checkpoint upload before releasing the
// election lock. The write fence no longer covers the upload, so without an explicit
// stop a late manifest/latest write could land after a follower took over and
// checkpointed the next term, moving the manifest back to an older checkpoint.
func TestGracefulShutdownStopsCheckpointUpload(t *testing.T) {
	store := &landingStore{
		Mem:      object.NewMem(),
		delay:    300 * time.Millisecond,
		firstPut: make(chan struct{}),
	}
	walSyncUpload := false
	addr := freeAddrLocal(t)
	n, err := Open(Config{
		NodeID:             "n1",
		DataDir:            filepath.Join(t.TempDir(), "db"),
		ObjectStore:        store,
		PeerListenAddr:     addr,
		AdvertisePeerAddr:  addr,
		WALSyncUpload:      &walSyncUpload,
		CheckpointInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !n.IsLeader() {
		t.Fatal("node did not become leader")
	}
	if _, err := n.Put(context.Background(), "k", []byte("v"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	go n.maybeCheckpoint(n.bgCtx)
	select {
	case <-store.firstPut:
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not start uploading within 5s")
	}
	if err := n.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	time.Sleep(2 * store.delay) // let any leaked upload land

	store.mu.Lock()
	landed := append([]string(nil), store.landed...)
	store.mu.Unlock()
	// The last lock write is Relinquish in gracefulLeaderShutdown.
	lockAt := -1
	for i, k := range landed {
		if k == election.LockKey {
			lockAt = i
		}
	}
	if lockAt < 0 {
		t.Fatalf("election lock never released; landed: %v", landed)
	}
	for _, k := range landed[lockAt+1:] {
		if k == checkpoint.ManifestKey || strings.HasPrefix(k, "checkpoint/") {
			t.Fatalf("checkpoint PUT %q landed after the election lock was released; landed: %v", k, landed)
		}
	}
}

// TestGracefulShutdownSkipsHandoffOnStalledCheckpoint pins that a checkpoint
// upload stuck on a stalled object store does not hang graceful shutdown.
// Shutdown gives up after shutdownWait and, with the upload still
// running, must not hand off: the lock is left held (not relinquished), so
// followers wait for its lease to expire instead of taking over at once.
func TestGracefulShutdownSkipsHandoffOnStalledCheckpoint(t *testing.T) {
	store := &landingStore{
		Mem:      object.NewMem(),
		delay:    time.Hour, // stalled
		firstPut: make(chan struct{}),
	}
	walSyncUpload := false
	addr := freeAddrLocal(t)
	n, err := Open(Config{
		NodeID:             "n1",
		DataDir:            filepath.Join(t.TempDir(), "db"),
		ObjectStore:        store,
		PeerListenAddr:     addr,
		AdvertisePeerAddr:  addr,
		WALSyncUpload:      &walSyncUpload,
		CheckpointInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !n.IsLeader() {
		t.Fatal("node did not become leader")
	}
	n.shutdownWait = 200 * time.Millisecond

	if _, err := n.Put(context.Background(), "k", []byte("v"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}
	go n.maybeCheckpoint(n.bgCtx)
	select {
	case <-store.firstPut:
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not start uploading within 5s")
	}

	closed := make(chan error, 1)
	go func() { closed <- n.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close hung on a stalled checkpoint upload")
	}

	rc, err := store.Get(context.Background(), election.LockKey)
	if err != nil {
		t.Fatalf("read lock: %v", err)
	}
	defer func() { _ = rc.Close() }()
	var rec election.LockRecord
	if err := json.NewDecoder(rc).Decode(&rec); err != nil {
		t.Fatalf("decode lock: %v", err)
	}
	if rec.LastSeenNano == 0 {
		t.Fatal("lock was relinquished although a checkpoint upload was still running")
	}
}
