package store

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/t4db/t4/internal/metrics"
	"github.com/t4db/t4/internal/wal"
)

// logger is the minimal logging interface required by Store.
type logger interface {
	Warnf(format string, args ...interface{})
}

// Sentinel read errors.
var (
	ErrClosed         = errors.New("store: closed")
	ErrCompacted      = errors.New("store: required revision has been compacted")
	ErrFutureRevision = errors.New("store: required revision is a future revision")
)

// InitialRevision is the revision of a store that has never been written to.
// etcd reserves revision 1 for the empty datastore (revision 0 means "latest"
// in a request), so the first write lands at revision 2.
const InitialRevision = 1

// Store is the Pebble-backed state machine.
//
// The key space is described in keys.go. WAL entries are applied in order;
// each application advances the current revision and notifies watchers.
type Store struct {
	db *pebble.DB

	// currentRev, compactRev and lastSeq are accessed atomically.
	// currentRev is the highest user-visible revision (advanced by data
	// writes only). lastSeq is the highest WAL/peer-stream sequence applied
	// (advanced by every entry, including Compact). They diverge after
	// Compact entries, which consume a sequence but not a revision.
	currentRev int64
	compactRev int64
	lastSeq    int64
	// etcdClock is set when this store's revision clock reserves revision 1
	// for the store before any write (#483). Read from metaCurrentRevKey on
	// open, decided by the first entry an empty store applies, and written
	// back by every batch. A store that is still empty can flip to the older
	// clock while readers run — replaying the WAL of a leader that used it —
	// so it is read atomically.
	etcdClock atomic.Bool
	// clockMarked is whether metaClockKey is already on disk, so the commit
	// path can skip the check once it is.
	clockMarked atomic.Bool
	// lastTerm is the term of the entry at lastSeq (see position.go).
	lastTerm atomic.Uint64

	// hist is the in-memory recent-history ring serving revision-pinned
	// reads; nil keeps reads on the Pebble undo/replay paths. Swapped
	// wholesale by SetHistoryRingSize.
	hist atomic.Pointer[historyRing]

	// inlineValueMax is the largest value Apply also stores in the key's
	// index entry; 0 stores none (see SetInlineValueMax).
	inlineValueMax int

	// posMu guards the leader-known position: the key it is stored under
	// (nil until SetNodeID) and its value.
	posMu     sync.Mutex
	streamKey []byte
	streamPos Position

	// mu protects notify and watch prefix accounting.
	mu     sync.RWMutex
	notify chan struct{} // closed and replaced on each revision advance
	closed chan struct{} // closed once when Store.Close is called
	// closeOnce guards the close of closed; dispatchOnce starts the dispatch
	// loop. They sit together because both are sync.Once: 12 bytes apiece, so
	// a lone one is followed by 4 bytes of padding and a pair by none, which
	// is what keeps Store at 240 bytes rather than 248 and out of the
	// 256-byte size class.
	closeOnce    sync.Once
	dispatchOnce sync.Once

	// watchMu serializes watch registration against Close. sync.WaitGroup
	// requires Add not to race with Wait when the counter can be zero.
	watchMu   sync.Mutex
	watcherWg sync.WaitGroup // tracks active watchLoop goroutines

	watchPrefixes map[string]int

	// watchHubMu protects the live-watch registry. Live revisions are decoded
	// once after Apply and fanned out in memory instead of making every watch
	// rescan the Pebble revision log.
	watchHubMu  sync.Mutex
	watchers    map[uint64]*watchSubscription
	nextWatchID uint64
	dispatchWg  sync.WaitGroup
	// watcherWake is closed and replaced when a watch registers. The dispatch
	// loop waits on it while the hub is empty so it goes fully idle instead of
	// scanning every commit for no subscriber.
	watcherWake chan struct{}
}

// lockRetryTimeout is how long Open retries when another process holds the
// pebble LOCK file. This covers the window where a previous pod is still
// terminating when the replacement starts.
const lockRetryTimeout = 30 * time.Second

// PebbleOption is a functional option for configuring pebble.Options.
type PebbleOption = func(*pebble.Options)

// defaultBlockCacheSize is the Pebble block cache T4 opens with. Pebble's own
// default is 8 MiB, which is far too small for a database serving a working
// set of live keys: nearly every read misses and pays a disk read plus block
// decompression. 64 MiB is a compromise for an embeddable store — large enough
// that hot keys stay resident, small enough not to surprise a process that
// embeds T4 alongside other work. Override via Config.PebbleOptions on a
// dedicated node.
const defaultBlockCacheSize = 64 << 20

var (
	blockCacheOnce sync.Once
	blockCache     *pebble.Cache
)

// sharedBlockCache returns the process-wide Pebble block cache.
//
// The cache is shared across every Store rather than allocated per Open, which
// is what Pebble intends. A process that opens several databases — a test
// binary, a multi-node embedding, or the resync path opening a replacement DB
// alongside the old one — would otherwise multiply the cache by the number of
// open stores.
//
// The initial reference is held for the process lifetime. Each pebble.Open
// takes its own reference and releases it on Close, so the cache correctly
// outlives any individual Store.
func sharedBlockCache() *pebble.Cache {
	blockCacheOnce.Do(func() { blockCache = pebble.NewCache(defaultBlockCacheSize) })
	return blockCache
}

// maxCompactions bounds Pebble's compaction concurrency: enough to keep up
// with a sustained write stream, never more than half the machine.
func maxCompactions() int {
	n := runtime.GOMAXPROCS(0) / 2
	if n < 2 {
		return 2
	}
	if n > 4 {
		return 4
	}
	return n
}

// defaultPebbleOptions returns the Pebble configuration T4 opens with.
//
// A zero pebble.Options is not a reasonable configuration for this workload.
// It leaves FilterPolicy nil — so Pebble cannot answer "key absent" from a
// filter and must read and decompress index and data blocks from every
// candidate SST — and caps the block cache at 8 MiB. Every T4 write performs a
// read-before-write to find the previous revision, so both defaults land
// directly on the write path: profiling a 4 KiB write workload attributed
// ~9% of total CPU to snappy decompression inside that single lookup.
//
// Bloom filters matter most for the negative lookups, which are not the rare
// case here: every write of a new key (Kubernetes Events, new Pods) is a miss.
func defaultPebbleOptions() *pebble.Options {
	opts := &pebble.Options{
		Cache: sharedBlockCache(),

		// Pebble's 4 MiB memtable holds only ~1000 Kubernetes-sized values, so
		// a write-heavy workload flushes ~10 times a second and hands the
		// compactor a steady stream of tiny L0 files. Profiling attributed
		// ~25-30% of CPU to compaction at 4 KiB values. A larger memtable cuts
		// the flush rate proportionally and produces fewer, larger SSTs.
		MemTableSize: 32 << 20,

		// With a 32 MiB memtable, the default threshold of 2 stalls writes
		// after 64 MiB in flight. Allowing four absorbs a flush that is slower
		// than the incoming write rate instead of stopping the commit loop.
		MemTableStopWritesThreshold: 4,

		// Pebble defaults to a single compaction goroutine, which cannot keep
		// pace with a sustained write stream and eventually backs up L0 until
		// writes stop entirely. Scale with the machine, but stay bounded so an
		// embedded T4 does not take over its host process.
		MaxConcurrentCompactions: func() int { return maxCompactions() },
	}
	opts.EnsureDefaults()
	for i := range opts.Levels {
		opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
	}
	return opts
}

// Open opens (or creates) the Pebble database at dir and returns a Store.
// The caller should call Recover to replay WAL entries before serving requests.
//
// If the database is locked by another process, Open retries for up to
// lockRetryTimeout before returning an error. This handles the Kubernetes pod
// replacement race where the old instance has not yet released the lock.
func Open(dir string, log logger, extraOpts ...func(*pebble.Options)) (*Store, error) {
	opts := defaultPebbleOptions()
	for _, fn := range extraOpts {
		fn(opts)
	}
	deadline := time.Now().Add(lockRetryTimeout)
	for {
		db, err := pebble.Open(dir, opts)
		if err == nil {
			s := &Store{
				db:            db,
				notify:        make(chan struct{}),
				closed:        make(chan struct{}),
				watchPrefixes: make(map[string]int),
			}
			if err := s.loadMeta(); err != nil {
				db.Close()
				return nil, err
			}
			if err := s.ensureLeaseIdx(log); err != nil {
				_ = db.Close()
				return nil, err
			}
			// After ensureLeaseIdx: the marker must not stand in for
			// metaCurrentRevKey while that key still decides whether the
			// lease index needs rebuilding.
			if err := s.persistClock(); err != nil {
				_ = db.Close()
				return nil, err
			}
			return s, nil
		}
		if !isPebbleLockError(err) || time.Now().After(deadline) {
			return nil, fmt.Errorf("store: open pebble %q: %w", dir, err)
		}
		log.Warnf("t4: pebble locked at %q, retrying in 1s (previous instance still terminating?)", dir)
		time.Sleep(time.Second)
	}
}

// OpenReadOnly opens an existing Pebble database in read-only mode.
// It is intended for offline inspection tools and never creates the DB.
func OpenReadOnly(dir string, extraOpts ...func(*pebble.Options)) (*Store, error) {
	opts := &pebble.Options{ReadOnly: true}
	for _, fn := range extraOpts {
		fn(opts)
	}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, fmt.Errorf("store: open read-only pebble %q: %w", dir, err)
	}
	s := &Store{db: db, notify: make(chan struct{}), closed: make(chan struct{})}
	if err := s.loadMeta(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// isPebbleLockError reports whether err is a lock-file contention error.
// Pebble names its lock file "LOCK", so the path always appears in the message.
func isPebbleLockError(err error) bool {
	return strings.Contains(err.Error(), "LOCK")
}

// OpenMem opens an in-memory Pebble store (for testing / followers).
func OpenMem() (*Store, error) {
	db, err := pebble.Open("", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		return nil, fmt.Errorf("store: open in-memory pebble: %w", err)
	}
	s := &Store{db: db, currentRev: InitialRevision, notify: make(chan struct{}), closed: make(chan struct{})}
	s.etcdClock.Store(true)
	return s, nil
}

// hasKey reports whether k is present.
func (s *Store) hasKey(k []byte) (bool, error) {
	_, closer, err := s.db.Get(k)
	switch {
	case err == nil:
		_ = closer.Close()
		return true, nil
	case errors.Is(err, pebble.ErrNotFound):
		return false, nil
	default:
		return false, fmt.Errorf("store: read %q: %w", k, err)
	}
}

// persistClock writes the durable clock marker for a store already known to
// be on etcd's clock, so that losing metaCurrentRevKey can no longer demote
// it to the older one (#491). It is called only where that is known from a
// record this store still holds, never inferred: a store whose flag is
// already gone is left alone rather than guessed at, since guessing wrong in
// the other direction would lower the revisions an older database serves.
func (s *Store) persistClock() error {
	// Which clock a store is on is not settled until it holds a write: a
	// store that opens empty assumes etcd's and only learns otherwise from
	// the first entry of an older WAL it replays (applyEntryRev). Marking it
	// before then would pin the assumption and outlive the correction.
	if !s.etcdClock.Load() || !s.HasWrites() || s.clockMarked.Load() {
		return nil
	}
	if err := s.db.Set(metaClockKey, []byte{etcdClockFlag}, pebble.Sync); err != nil {
		return fmt.Errorf("store: persist revision clock: %w", err)
	}
	s.clockMarked.Store(true)
	return nil
}

// loadMeta reads the compact and current revisions from Pebble.
//
// currentRev is stored explicitly in metaCurrentRevKey (written by Apply and
// Recover). This is necessary because OpCompact entries do not write a log key,
// so scanning log entries would return a stale revision when the last WAL entry
// in a checkpoint was a compaction. Older stores without the meta key fall back
// to scanning log entries for backward compatibility.
func (s *Store) loadMeta() error {
	// The durable clock marker, where there is one, is the authority: it is
	// synced once at creation and survives what metaCurrentRevKey may not.
	// Its absence settles nothing, so the flag on metaCurrentRevKey still
	// answers for every store created before the marker existed (#491).
	clockMarked, err := s.hasKey(metaClockKey)
	if err != nil {
		return err
	}
	s.clockMarked.Store(clockMarked)
	s.etcdClock.Store(clockMarked)

	// Read compact revision.
	v, closer, err := s.db.Get(metaCompactKey)
	if err == nil {
		s.compactRev = decodeRev(v)
		closer.Close()
	} else if err != pebble.ErrNotFound {
		return fmt.Errorf("store: read compact rev: %w", err)
	}

	// Read the term of the last applied entry (absent in older stores).
	v, closer, err = s.db.Get(metaLastTermKey)
	if err == nil {
		if len(v) == 8 {
			s.lastTerm.Store(binary.BigEndian.Uint64(v))
		}
		_ = closer.Close()
	} else if err != pebble.ErrNotFound {
		return fmt.Errorf("store: read last term: %w", err)
	}

	// Read last applied WAL sequence. Older stores written before
	// metaLastSeqKey fall back to currentRev (which equals sequence in the
	// pre-Compact-doesn't-bump-rev world).
	v, closer, err = s.db.Get(metaLastSeqKey)
	if err == nil {
		s.lastSeq = decodeRev(v)
		_ = closer.Close()
	} else if err != pebble.ErrNotFound {
		return fmt.Errorf("store: read last seq: %w", err)
	}

	// Read current revision from explicit meta key (written since the
	// metaCurrentRevKey was introduced).
	v, closer, err = s.db.Get(metaCurrentRevKey)
	if err == nil {
		s.currentRev = decodeRev(v)
		if !clockMarked {
			s.etcdClock.Store(hasEtcdClock(v))
		}
		closer.Close()
		if s.lastSeq < s.currentRev {
			s.lastSeq = s.currentRev
		}
		return nil
	} else if err != pebble.ErrNotFound {
		return fmt.Errorf("store: read current rev: %w", err)
	}

	// Fallback for stores written before metaCurrentRevKey: derive current
	// revision by scanning to the last log entry.
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: logLower,
		UpperBound: logUpper,
	})
	if err != nil {
		return fmt.Errorf("store: new iter for loadMeta: %w", err)
	}
	defer func() { _ = iter.Close() }()
	if iter.Last() {
		s.currentRev = decodeLogKey(iter.Key())
	}
	if s.lastSeq < s.currentRev {
		s.lastSeq = s.currentRev
	}
	if s.currentRev == 0 && s.lastSeq == 0 {
		// Nothing has ever been applied here, so this store starts on etcd's
		// clock. A store with entries but no flag kept the older one.
		s.currentRev = InitialRevision
		s.etcdClock.Store(true)
	}
	return nil
}

// SignalClose closes the s.closed channel (idempotent). It unblocks any
// goroutines waiting in WaitForRevision or watchLoop without closing Pebble.
// node.Close calls this before waiting on readWg so that in-flight
// WaitForRevision callers (which hold readWg) can return ErrClosed promptly.
func (s *Store) SignalClose() {
	s.closeOnce.Do(func() { close(s.closed) })
}

// Close closes the underlying Pebble database.
func (s *Store) Close() error {
	s.watchMu.Lock()
	s.SignalClose()
	s.watchMu.Unlock()
	s.watcherWg.Wait()
	s.dispatchWg.Wait()
	return s.db.Close()
}

// Pebble exposes the underlying *pebble.DB for checkpoint creation.
func (s *Store) Pebble() *pebble.DB { return s.db }

// DiskSpaceUsage returns the on-disk size of the Pebble database in bytes.
func (s *Store) DiskSpaceUsage() uint64 { return s.db.Metrics().DiskSpaceUsage() }

// DiskSpaceInUse returns DiskSpaceUsage less the files Pebble has made
// obsolete and deletes on its own: WAL files and tables no compaction or
// read needs any more.
func (s *Store) DiskSpaceInUse() uint64 {
	m := s.db.Metrics()
	return m.DiskSpaceUsage() - m.WAL.ObsoletePhysicalSize - m.Table.ObsoleteSize - m.Table.ZombieSize
}

// Flush forces Pebble to flush any buffered writes so a subsequent checkpoint
// captures the latest applied state even when live commits use pebble.NoSync.
func (s *Store) Flush() error { return s.db.Flush() }

// CurrentRevision returns the latest applied revision.
func (s *Store) CurrentRevision() int64 { return atomic.LoadInt64(&s.currentRev) }

// RevisionBase is what the etcd API adds to this store's revisions: 0 when the
// clock reserves revision 1 for the store before any write, as etcd's does, and
// 1 for a store written before it did, whose first write took revision 1
// (#483). Shifting only that store's API surface keeps the wire revisions it
// served before the upgrade. Once databases created before v1.8 are out of
// support, the base, the flag it reads and the shift in etcd/ all go away and
// every store reads as etcd's clock.
func (s *Store) RevisionBase() int64 {
	if s.etcdClock.Load() {
		return 0
	}
	return 1
}

// HasWrites reports whether any write has been applied to this store. Before
// the first one its revision sits where the empty state does: InitialRevision
// on etcd's clock, 0 on the clock of a store written before #483.
func (s *Store) HasWrites() bool {
	return s.CurrentRevision() > InitialRevision-s.RevisionBase()
}

// CompactRevision returns the oldest revision still available.
func (s *Store) CompactRevision() int64 { return atomic.LoadInt64(&s.compactRev) }

// SetHistoryRingSize enables the in-memory recent-history ring with capacity
// for the last n revisions (n <= 0 disables it). Revision-pinned reads
// covered by the ring build their undo map from memory and touch only the
// changed keys' records, instead of scanning the Pebble log tail whose cost
// grows with every write since the pinned revision.
func (s *Store) SetHistoryRingSize(n int) {
	if n <= 0 {
		s.hist.Store(nil)
		return
	}
	s.hist.Store(newHistoryRing(n))
}

// SetInlineValueMax makes Apply store values up to n bytes in their key's
// index entry as well as the log, so Get and List read them in key order
// instead of one log lookup per key. Live values then take about twice the
// space; n <= 0 stores none. Call it before the store applies anything.
func (s *Store) SetInlineValueMax(n int) { s.inlineValueMax = n }

// idxValue is the index value for r written at rev and sub.
func (s *Store) idxValue(rev int64, sub uint16, r *record) []byte {
	if s.inlineValueMax > 0 && len(r.value) <= s.inlineValueMax {
		return encodeIdxInline(rev, sub, r)
	}
	return encodeIdx(rev, r.createRevision, r.version, sub)
}

// LastSequence returns the highest WAL/peer-stream sequence applied. Used by
// WAL-replay code to validate stream continuity. Diverges from
// CurrentRevision after Compact entries.
func (s *Store) LastSequence() int64 { return atomic.LoadInt64(&s.lastSeq) }

// RevisionSample records that rev was current at ts. Samples are operational
// metadata used by time-window autocompaction; they are not part of the WAL
// data model and are safe to recreate approximately.
func (s *Store) RevisionSample(rev int64, ts time.Time) error {
	if rev <= 0 || ts.IsZero() {
		return nil
	}
	if err := s.db.Set(revisionSampleKey(ts.UnixNano()), encodeRev(rev), pebble.NoSync); err != nil {
		return fmt.Errorf("store: set revision sample rev=%d: %w", rev, err)
	}
	return nil
}

// LatestRevisionSample returns the newest revision/time sample in the store.
func (s *Store) LatestRevisionSample() (rev int64, ts time.Time, ok bool, err error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: revisionSampleLower,
		UpperBound: revisionSampleUpper,
	})
	if err != nil {
		return 0, time.Time{}, false, fmt.Errorf("store: latest revision sample iter: %w", err)
	}
	defer func() { _ = iter.Close() }()
	if !iter.Last() {
		if err := iter.Error(); err != nil {
			return 0, time.Time{}, false, fmt.Errorf("store: latest revision sample: %w", err)
		}
		return 0, time.Time{}, false, nil
	}
	return decodeRev(iter.Value()), time.Unix(0, decodeRevisionSampleKey(iter.Key())), true, nil
}

// RevisionSampleAtOrBefore returns the newest revision/time sample at or
// before cutoff.
func (s *Store) RevisionSampleAtOrBefore(cutoff time.Time) (rev int64, ts time.Time, ok bool, err error) {
	if cutoff.IsZero() {
		return 0, time.Time{}, false, nil
	}
	upper := revisionSampleKey(cutoff.UnixNano() + 1)
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: revisionSampleLower,
		UpperBound: upper,
	})
	if err != nil {
		return 0, time.Time{}, false, fmt.Errorf("store: revision sample iter: %w", err)
	}
	defer func() { _ = iter.Close() }()
	if !iter.Last() {
		if err := iter.Error(); err != nil {
			return 0, time.Time{}, false, fmt.Errorf("store: revision sample: %w", err)
		}
		return 0, time.Time{}, false, nil
	}
	return decodeRev(iter.Value()), time.Unix(0, decodeRevisionSampleKey(iter.Key())), true, nil
}

// DeleteRevisionSamplesBefore removes sample metadata older than cutoff.
func (s *Store) DeleteRevisionSamplesBefore(cutoff time.Time) error {
	if cutoff.IsZero() {
		return nil
	}
	if err := s.db.DeleteRange(revisionSampleLower, revisionSampleKey(cutoff.UnixNano()), pebble.NoSync); err != nil {
		return fmt.Errorf("store: delete revision samples: %w", err)
	}
	return nil
}

// newApplyBatch returns the pebble batch an apply of entries writes into.
// A compact entry needs an indexed one: applyCompact reads back the history
// the entries before it in the same batch leave behind, and a plain batch is
// write-only. Indexing every write costs a skiplist insert per key, so a
// batch without a compact entry — nearly all of them — stays plain.
func (s *Store) newApplyBatch(entries []wal.Entry) *pebble.Batch {
	for i := range entries {
		if entries[i].Op == wal.OpCompact {
			return s.db.NewIndexedBatch()
		}
	}
	return s.db.NewBatch()
}

// Apply applies a batch of WAL entries to the store and notifies watchers.
// Entries must be ordered by revision. Apply is not safe for concurrent use.
func (s *Store) Apply(entries []wal.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	b := s.newApplyBatch(entries)
	var maxRev, maxSeq int64
	var tip Position
	// Changes for the history ring, grouped by revision. An empty ring is
	// fine: pinned reads fall back to the Pebble paths until it warms.
	ring := s.hist.Load()
	var hist histBatch
	var la leaseApply
	for i := range entries {
		e := &entries[i]
		if seq := e.Sequence(); seq > tip.Seq {
			tip = Position{Term: e.Term, Seq: seq}
		}
		if e.Op == wal.OpCompact {
			// PrevRevision carries the compact target (see node.go Compact).
			if err := s.applyCompact(b, &la, e.PrevRevision); err != nil {
				_ = b.Close()
				return err
			}
			if seq := e.Sequence(); seq > maxSeq {
				maxSeq = seq
			}
			continue
		}
		consumesRev, err := s.applyEntryRev(b, &la, e)
		if err != nil {
			_ = b.Close()
			return err
		}
		if ring != nil && consumesRev {
			cs, err := histChangesOf(e)
			if err != nil {
				_ = b.Close()
				return err
			}
			hist.add(e.Revision, cs)
		}
		if consumesRev && e.Revision > maxRev {
			maxRev = e.Revision
		}
		if seq := e.Sequence(); seq > maxSeq {
			maxSeq = seq
		}
	}
	if err := s.commitBatch(b, maxRev, maxSeq, tip, true, false, hist.done()); err != nil {
		return err
	}
	s.broadcast()
	return nil
}

// histChanges returns e's per-key changes for the history ring: a create is
// anchored at revision 0 (the key had no state before), updates and deletes
// anchor at the record they replace. Meta ops change no data key and are left
// out. A txn's data sub-ops are kept in order; the ring merge's
// first-change-wins rule resolves duplicate keys inside a txn.
func histChangesOf(e *wal.Entry) ([]histChange, error) {
	if e.Op.IsMeta() {
		// Meta ops change no data key and consume no revision.
		return nil, nil
	}
	if e.Op == wal.OpTxn {
		ops, err := wal.DecodeTxnOps(e.Value)
		if err != nil {
			return nil, fmt.Errorf("store: history decode txn ops rev=%d: %w", e.Revision, err)
		}
		cs := make([]histChange, 0, len(ops))
		for _, op := range ops {
			if op.Op.IsMeta() {
				continue
			}
			cs = append(cs, histChange{key: op.Key, prevRev: op.PrevRevision, create: op.Op == wal.OpCreate})
		}
		return cs, nil
	}
	return []histChange{{key: e.Key, prevRev: e.PrevRevision, create: e.Op == wal.OpCreate}}, nil
}

// commitBatch writes the current-revision and last-sequence meta keys into b,
// commits it (durably when sync is true), then advances the in-memory
// currentRev/lastSeq counters. The counters only ever move forward. On any
// error b is closed and the error is returned.
//
// histChanges are appended to the history ring before the commit, so every
// change a reader's snapshot can hold is already in the ring; ring entries
// newer than the snapshot are harmless (see changesSince). A failed commit
// clears the ring rather than leave changes Pebble never saw.
//
// tip is the position of the batch's last entry. fromLeader marks entries a
// leader streamed to this node or it wrote as leader: only those advance the
// leader-known position (position.go).
func (s *Store) commitBatch(b *pebble.Batch, maxRev, maxSeq int64, tip Position, fromLeader, sync bool, histChanges []histRev) error {
	known, advanceKnown, err := s.recordPositions(b, tip, fromLeader)
	if err != nil {
		_ = b.Close()
		return err
	}
	if maxRev > 0 {
		// applyEntryRev has already settled the clock for this batch.
		if err := b.Set(metaCurrentRevKey, encodeCurrentRev(maxRev, s.etcdClock.Load()), pebble.NoSync); err != nil {
			_ = b.Close()
			return fmt.Errorf("store: set current rev: %w", err)
		}
	}
	if maxSeq > 0 {
		if err := b.Set(metaLastSeqKey, encodeRev(maxSeq), pebble.NoSync); err != nil {
			_ = b.Close()
			return fmt.Errorf("store: set last seq: %w", err)
		}
	}
	ring := s.hist.Load()
	if ring != nil {
		for _, hr := range histChanges {
			ring.append(hr.rev, hr.changes)
		}
	}
	writeOpts := pebble.NoSync
	if sync {
		writeOpts = pebble.Sync
	}
	if err := b.Commit(writeOpts); err != nil {
		if ring != nil && len(histChanges) > 0 {
			ring.reset()
		}
		_ = b.Close()
		return fmt.Errorf("store: commit batch: %w", err)
	}
	if maxRev > atomic.LoadInt64(&s.currentRev) {
		atomic.StoreInt64(&s.currentRev, maxRev)
	}
	if maxSeq >= atomic.LoadInt64(&s.lastSeq) && tip.Seq == maxSeq {
		s.lastTerm.Store(tip.Term)
	}
	if maxSeq > atomic.LoadInt64(&s.lastSeq) {
		atomic.StoreInt64(&s.lastSeq, maxSeq)
	}
	if advanceKnown {
		s.posMu.Lock()
		if s.streamPos.Less(known) {
			s.streamPos = known
		}
		s.posMu.Unlock()
	}
	// The first committed write settles the clock, so record it durably now
	// rather than at the next open, which a hard kill may precede (#491).
	// Best-effort on this path: the batch is already committed, so failing
	// here would report a committed apply as failed and skip waking its
	// watchers. Open retries the write, and until it lands the store behaves
	// as it did before the marker existed.
	_ = s.persistClock()
	return nil
}

// recoveredRev is the highest revision this store has applied, or 0 when it
// has applied nothing: a WAL an older binary wrote starts at revision 1, which
// a store sitting at InitialRevision must not read as a rewrite of its own.
func (s *Store) recoveredRev() int64 {
	if !s.HasWrites() {
		return 0
	}
	return s.CurrentRevision()
}

// errRevisionRewrite reports a recovered entry at a revision the store
// already holds.
var errRevisionRewrite = errors.New("store: entry rewrites an applied revision")

// Recover applies entries without broadcasting to watchers. Used during
// startup replay and by follower resync and leader catch-up, which run on the
// live store, so it feeds the history ring like Apply: a ring that skipped
// these revisions would still claim to cover pins below them.
//
// Recover only extends history: an entry consuming a revision at or below
// the store's current one, or below one earlier in the call, fails it with
// errRevisionRewrite and nothing is applied. Callers resolve term conflicts
// before replaying (mergeWALSegments); undoing one here would need the
// older term's later records, counters and meta writes reverted too.
//
// Entries are committed in batches of about recoverChunkBytes, so a replay
// backlog of any size fits: Pebble refuses a batch past 4 GB (#474).
// Watchers and readers may see a prefix of entries applied.
func (s *Store) Recover(entries []wal.Entry) error {
	appliedRev := s.recoveredRev()
	for i := range entries {
		e := &entries[i]
		if e.Op == wal.OpCompact || !e.ConsumesRevision() {
			continue
		}
		if e.Revision <= appliedRev {
			return fmt.Errorf("%w: seq=%d term=%d rev=%d after rev %d",
				errRevisionRewrite, e.Sequence(), e.Term, e.Revision, appliedRev)
		}
		appliedRev = e.Revision
	}
	for len(entries) > 0 {
		n, size := 0, 0
		for n < len(entries) && (n == 0 || size < recoverChunkBytes) {
			size += entries[n].MemSize()
			n++
		}
		if err := s.recoverBatch(entries[:n]); err != nil {
			return err
		}
		entries = entries[n:]
	}
	return nil
}

// recoverChunkBytes is roughly how much of the entries' keys and values one
// batch of Recover holds. A variable for tests.
var recoverChunkBytes = 64 << 20

// recoverBatch is Recover for entries that fit one batch.
func (s *Store) recoverBatch(entries []wal.Entry) error {
	b := s.newApplyBatch(entries)
	var maxRev, maxSeq int64
	var tip Position
	var la leaseApply
	ring := s.hist.Load()
	var hist histBatch
	appliedRev := s.recoveredRev()
	for i := range entries {
		e := &entries[i]
		if seq := e.Sequence(); seq > maxSeq {
			maxSeq = seq
			tip = Position{Term: e.Term, Seq: seq}
		}
		consumesRev := e.ConsumesRevision()
		if e.Op == wal.OpCompact {
			if err := s.applyCompact(b, &la, e.PrevRevision); err != nil {
				_ = b.Close()
				return err
			}
		} else if !consumesRev {
			// Meta-only entries carry the revision of the preceding data
			// write and consume none, so the rewrite check does not apply.
			if err := s.applyEntry(b, &la, e); err != nil {
				_ = b.Close()
				return err
			}
		} else {
			if e.Revision <= appliedRev {
				_ = b.Close()
				return fmt.Errorf("%w: seq=%d term=%d rev=%d after rev %d",
					errRevisionRewrite, e.Sequence(), e.Term, e.Revision, appliedRev)
			}
			if err := s.applyEntry(b, &la, e); err != nil {
				_ = b.Close()
				return err
			}
			if ring != nil {
				cs, err := histChangesOf(e)
				if err != nil {
					_ = b.Close()
					return err
				}
				hist.add(e.Revision, cs)
			}
			appliedRev = e.Revision
		}
		if consumesRev && e.Revision > maxRev {
			maxRev = e.Revision
		}
	}
	return s.commitBatch(b, maxRev, maxSeq, tip, false, true, hist.done())
}

// applyEntry writes e into b.
func (s *Store) applyEntry(b *pebble.Batch, la *leaseApply, e *wal.Entry) error {
	_, err := s.applyEntryRev(b, la, e)
	return err
}

// applyEntryRev writes e into b and reports whether e consumes a revision,
// from the transaction payload it decodes anyway rather than a separate scan.
func (s *Store) applyEntryRev(b *pebble.Batch, la *leaseApply, e *wal.Entry) (consumesRev bool, err error) {
	if e.Revision == InitialRevision && !s.HasWrites() && e.ConsumesRevision() {
		// Only a node on the older clock assigns revision 1, since this one
		// reserves it for the store before any write (#483). An entry at it
		// says which clock the data is on, whatever this store assumed when it
		// opened empty. Checked while the store holds no write, so a replay of
		// a whole older WAL settles it on its first entry.
		s.etcdClock.Store(false)
	}
	switch e.Op {
	case wal.OpTxn:
		return s.applyTxnEntry(b, la, e)
	case wal.OpMetaPut, wal.OpMetaDelete:
		return false, applyMetaOp(b, e.Op, e.Key, e.Value)
	case wal.OpCreate, wal.OpUpdate, wal.OpDelete:
	default:
		// Never guess: writing an unknown op as a data record would overwrite
		// the log entry at e.Revision and corrupt history.
		return false, fmt.Errorf("store: apply seq=%d rev=%d: %w: op=%d", e.Sequence(), e.Revision, wal.ErrUnknownOp, e.Op)
	}
	lk := logKey(e.Revision)

	r := &record{
		key:            e.Key,
		value:          e.Value,
		createRevision: e.CreateRevision,
		prevRevision:   e.PrevRevision,
		version:        entryVersion(e.Version),
		lease:          e.Lease,
		create:         e.Op == wal.OpCreate,
		delete:         e.Op == wal.OpDelete,
	}
	if err := b.Set(lk, marshalRecord(r), pebble.NoSync); err != nil {
		return false, fmt.Errorf("store: set log key rev=%d: %w", e.Revision, err)
	}
	if err := la.attach(b, e.Key, liveLease(r)); err != nil {
		return false, err
	}
	ik := idxKey(e.Key)
	if e.Op == wal.OpDelete {
		if err := b.Delete(ik, pebble.NoSync); err != nil {
			return false, fmt.Errorf("store: delete idx key %q: %w", e.Key, err)
		}
	} else {
		if err := b.Set(ik, s.idxValue(e.Revision, idxSubNone, r), pebble.NoSync); err != nil {
			return false, fmt.Errorf("store: set idx key %q rev=%d: %w", e.Key, e.Revision, err)
		}
	}
	return true, nil
}

// applyTxnEntry decodes and atomically applies all sub-operations from an
// OpTxn WAL entry. Each sub-op is stored at logKeyWithSub(rev, i) so that
// the log scan in Watch returns one event per key at the transaction revision.
func (s *Store) applyTxnEntry(b *pebble.Batch, la *leaseApply, e *wal.Entry) (consumesRev bool, err error) {
	ops, err := wal.DecodeTxnOps(e.Value)
	if err != nil {
		return false, fmt.Errorf("store: decode txn ops rev=%d: %w", e.Revision, err)
	}
	for i, op := range ops {
		if op.Op.IsMeta() {
			if err := applyMetaOp(b, op.Op, op.Key, op.Value); err != nil {
				return false, err
			}
			continue
		}
		consumesRev = true
		// Data sub-ops keep their position in the txn as the sub index, so
		// indexes may have gaps where meta sub-ops were; readers scan the
		// whole [logKey(rev), logKey(rev+1)) range and do not rely on them
		// being dense.
		lk := logKeyWithSub(e.Revision, uint16(i))
		r := &record{
			key:            op.Key,
			value:          op.Value,
			createRevision: op.CreateRevision,
			prevRevision:   op.PrevRevision,
			version:        entryVersion(op.Version),
			lease:          op.Lease,
			create:         op.Op == wal.OpCreate,
			delete:         op.Op == wal.OpDelete,
		}
		if err := b.Set(lk, marshalRecord(r), pebble.NoSync); err != nil {
			return false, fmt.Errorf("store: set txn log key rev=%d sub=%d: %w", e.Revision, i, err)
		}
		if err := la.attach(b, op.Key, liveLease(r)); err != nil {
			return false, err
		}
		ik := idxKey(op.Key)
		if op.Op == wal.OpDelete {
			if err := b.Delete(ik, pebble.NoSync); err != nil {
				return false, fmt.Errorf("store: delete txn idx key %q: %w", op.Key, err)
			}
		} else {
			if err := b.Set(ik, s.idxValue(e.Revision, uint16(i), r), pebble.NoSync); err != nil {
				return false, fmt.Errorf("store: set txn idx key %q rev=%d: %w", op.Key, e.Revision, err)
			}
		}
	}
	return consumesRev, nil
}

// applyMetaOp writes one meta keyspace operation into b.
func applyMetaOp(b *pebble.Batch, op wal.Op, key string, value []byte) error {
	if op == wal.OpMetaDelete {
		if err := b.Delete(metaKVKey(key), pebble.NoSync); err != nil {
			return fmt.Errorf("store: delete meta key %q: %w", key, err)
		}
		return nil
	}
	if err := b.Set(metaKVKey(key), value, pebble.NoSync); err != nil {
		return fmt.Errorf("store: set meta key %q: %w", key, err)
	}
	return nil
}

func (s *Store) applyCompact(b *pebble.Batch, la *leaseApply, compactRev int64) error {
	// The compaction revision only grows: the history below the current one
	// is gone, so moving it back would let reads there see what is left of it.
	prevRev := atomic.LoadInt64(&s.compactRev)
	if compactRev <= prevRev {
		return nil
	}
	start := time.Now()
	if err := b.Set(metaCompactKey, encodeRev(compactRev), pebble.NoSync); err != nil {
		return err
	}
	lo := logKey(prevRev)
	hi := logKey(compactRev + 1)

	// Walk the compacted history backwards. The first record seen for a key is
	// its newest version at or before compactRev and must be retained as the
	// anchor for historical reads at and immediately after the watermark. Any
	// earlier record for the same key can be removed.
	//
	// This is deliberately a single O(entries) pass. The old implementation
	// scanned the remaining history for every entry to find a later version,
	// which made compaction O(entries^2) for high-cardinality workloads.
	//
	// The scan reads through b, not s.db: entries earlier in the same batch
	// are part of the history being compacted, and only an indexed batch
	// shows them (see newApplyBatch). Without that, the same WAL entries
	// retained different amounts of history depending on how they were
	// grouped into batches.
	iter, err := b.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return fmt.Errorf("store: compact iter: %w", err)
	}
	defer func() { _ = iter.Close() }()

	// link holds each key's entry point into the history below the window,
	// walked after the scan, and doubles as the set of keys already seen.
	link := make(map[string]int64)
	leaseCur := make(map[string]int64)
	var scanned, reclaimed int
	for iter.Last(); iter.Valid(); iter.Prev() {
		entryRev := decodeLogKey(iter.Key())
		// The loop reads a record's key, lease and PrevRevision and nothing
		// else, so it decodes a view into pebble's buffer rather than
		// unmarshalling. The value in particular is never looked at, and
		// copying every superseded version of every key in the window — which
		// is what a first compaction of a large store walks — made the scan's
		// garbage proportional to the history it was removing.
		r, err := decodeRecord(iter.Value())
		if err != nil {
			return fmt.Errorf("store: compact decode rev=%d: %w", entryRev, err)
		}
		scanned++
		// Looking a []byte up in a map does not allocate; only the insert
		// does.
		_, seen := link[string(r.key)]
		// A deletion strictly below the watermark anchors nothing: the key is
		// absent at the watermark, so no read or watch there can reach it, and
		// keeping it grew the log for every key a create/delete workload
		// churned through. At the watermark itself the record stays, because
		// that revision is still watchable.
		keep := !seen && (!r.delete || entryRev == compactRev)
		// The record that links below the window is the key's oldest one here,
		// and a chain of versions is contiguous, so exactly one record per key
		// has a PrevRevision under lo. Writing the link only for that one, and
		// on first sight to mark the key seen, keeps this to one or two
		// inserts per key rather than one per superseded version.
		if !seen || r.prevRevision < prevRev {
			link[string(r.key)] = r.prevRevision
		}
		if keep {
			continue
		}
		if err := b.Delete(iter.Key(), pebble.NoSync); err != nil {
			return fmt.Errorf("store: compact delete rev=%d: %w", entryRev, err)
		}
		reclaimed++
		if r.lease > 0 {
			if err := dropStaleLeaseIdx(b, b, la, leaseCur, string(r.key), r.lease); err != nil {
				return err
			}
		}
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("store: compact scan: %w", err)
	}

	// Follow each key's chain of PrevRevision links below the window. The
	// version a compaction retains as a key's anchor is usually older than
	// its watermark, so the next window — which starts at that watermark —
	// does not cover it and no later one ever will. Left alone, one obsolete
	// version per key per compaction accumulates for the life of the store,
	// and Pebble cannot reclaim any of it: every version has its own
	// revision-keyed entry and is live as far as Pebble is concerned.
	//
	// In steady state this is two lookups per key touched in the window: the
	// previous anchor, then the already-reclaimed version below it. A store
	// that accumulated history before this walk existed pays for the whole
	// chain once.
	//
	// The walk goes one revision at a time, newest first. A link always
	// points lower, so when a revision comes up every key whose chain reaches
	// it is known, and a transaction's sub-ops are read once for all of them
	// rather than once per key (#469). A link that does not point below the
	// revision being walked is dropped, so even a corrupt chain ends.
	want := map[int64][]string{}
	revs := &revHeap{}
	// A link at or above lo points at a version the scan above already took,
	// so only the ones reaching below it have anything left to do.
	below := prevRev
	follow := func(key string, rev int64) {
		if rev <= 0 || rev >= below {
			return
		}
		if _, ok := want[rev]; !ok {
			heap.Push(revs, rev)
		}
		want[rev] = append(want[rev], key)
	}
	for key, rev := range link {
		follow(key, rev)
	}
	for revs.Len() > 0 {
		rev := heap.Pop(revs).(int64)
		keys := want[rev]
		delete(want, rev)
		below = rev
		n, err := reclaimRevision(b, la, leaseCur, rev, keys, follow)
		if err != nil {
			return err
		}
		reclaimed += n
	}

	atomic.StoreInt64(&s.compactRev, compactRev)
	recordCompactMetrics(time.Since(start), scanned, reclaimed)
	return nil
}

// reclaimRevision deletes the records at rev of the given keys and calls
// follow with each one's PrevRevision. A key with no record there has reached
// the end of its chain: an earlier compaction already took that version.
func reclaimRevision(b *pebble.Batch, la *leaseApply, leaseCur map[string]int64, rev int64, keys []string, follow func(string, int64)) (int, error) {
	lk := logKey(rev)
	v, closer, err := b.Get(lk)
	switch {
	case err == nil:
		defer func() { _ = closer.Close() }()
		r, derr := decodeRecord(v)
		if derr != nil {
			return 0, fmt.Errorf("store: compact chain decode rev=%d: %w", rev, derr)
		}
		// A revision holds either one record or a transaction's sub-ops, so a
		// single-op record answers for every key.
		if !slices.Contains(keys, string(r.key)) {
			return 0, nil
		}
		follow(string(r.key), r.prevRevision)
		return 1, dropVersion(b, la, leaseCur, lk, string(r.key), r.lease)
	case !errors.Is(err, pebble.ErrNotFound):
		return 0, fmt.Errorf("store: compact chain get rev=%d: %w", rev, err)
	}

	// A version written by a transaction lives at logKeyWithSub(rev, sub),
	// under a sub index the chain link does not carry, so it takes a scan of
	// the revision to find; one scan serves every key.
	iter, err := b.NewIter(&pebble.IterOptions{LowerBound: logKeyWithSub(rev, 0), UpperBound: logKey(rev + 1)})
	if err != nil {
		return 0, fmt.Errorf("store: compact chain iter rev=%d: %w", rev, err)
	}
	defer func() { _ = iter.Close() }()
	left := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		left[k] = struct{}{}
	}
	n := 0
	for iter.First(); len(left) > 0 && iter.Valid(); iter.Next() {
		r, derr := decodeRecord(iter.Value())
		if derr != nil {
			return n, fmt.Errorf("store: compact chain decode rev=%d: %w", rev, derr)
		}
		key := string(r.key)
		if _, ok := left[key]; !ok {
			continue
		}
		// Only a key's first record here is its version in the chain.
		delete(left, key)
		follow(key, r.prevRevision)
		if err := dropVersion(b, la, leaseCur, iter.Key(), key, r.lease); err != nil {
			return n, err
		}
		n++
	}
	return n, iter.Error()
}

// revHeap is a max-heap of revisions.
type revHeap []int64

func (h revHeap) Len() int            { return len(h) }
func (h revHeap) Less(i, j int) bool  { return h[i] > h[j] }
func (h revHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *revHeap) Push(x interface{}) { *h = append(*h, x.(int64)) }
func (h *revHeap) Pop() interface{} {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// dropVersion deletes the log record at lk and the lease index entry it is
// the last reason to keep.
func dropVersion(b *pebble.Batch, la *leaseApply, leaseCur map[string]int64, lk []byte, key string, lease int64) error {
	if err := b.Delete(lk, pebble.NoSync); err != nil {
		return fmt.Errorf("store: compact chain delete %q: %w", key, err)
	}
	if lease <= 0 {
		return nil
	}
	return dropStaleLeaseIdx(b, b, la, leaseCur, key, lease)
}

func recordCompactMetrics(d time.Duration, scanned, reclaimed int) {
	if metrics.CompactDuration == nil {
		return
	}
	metrics.CompactDuration.Observe(d.Seconds())
	metrics.CompactRecordsTotal.WithLabelValues("scanned").Add(float64(scanned))
	metrics.CompactRecordsTotal.WithLabelValues("reclaimed").Add(float64(reclaimed))
}

// broadcast replaces the notify channel, waking all current waiters.
func (s *Store) broadcast() {
	s.mu.Lock()
	old := s.notify
	s.notify = make(chan struct{})
	s.mu.Unlock()
	close(old)
}

// NotifyRevision wakes any goroutines blocked in WaitForRevision without
// writing a new entry.  Called after bulk recovery (Recover) so that readers
// sleeping on the notify channel see the updated currentRev without waiting
// for the next live Apply.
func (s *Store) NotifyRevision() { s.broadcast() }

// waitChan returns the current notify channel. Callers wait on it to be
// closed, then re-read the revision.
func (s *Store) waitChan() <-chan struct{} {
	s.mu.RLock()
	ch := s.notify
	s.mu.RUnlock()
	return ch
}

// WaitForRevision blocks until currentRev >= rev, ctx is cancelled, or the
// store is closed.
func (s *Store) WaitForRevision(ctx context.Context, rev int64) error {
	return s.waitFor(ctx, func() bool { return atomic.LoadInt64(&s.currentRev) >= rev })
}

// WaitForSequence blocks until the last applied WAL sequence is >= seq, ctx
// is cancelled, or the store is closed. Meta ops advance the sequence but not
// the revision, so reads of the meta keyspace sync on sequence.
func (s *Store) WaitForSequence(ctx context.Context, seq int64) error {
	return s.waitFor(ctx, func() bool { return atomic.LoadInt64(&s.lastSeq) >= seq })
}

// waitFor blocks until done reports true, ctx is cancelled, or the store is
// closed. done is re-checked after every broadcast.
func (s *Store) waitFor(ctx context.Context, done func() bool) error {
	for {
		select {
		case <-s.closed:
			return ErrClosed
		default:
		}
		// Snapshot the notify channel before re-checking the condition. If a
		// broadcast races between the check and the select, ch is already
		// closed and the select returns immediately — no lost wakeup.
		ch := s.waitChan()
		if done() {
			return nil
		}
		select {
		case <-ch:
		case <-s.closed:
			return ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// --- Meta keyspace ---

// MetaKV is one entry of the meta keyspace.
type MetaKV struct {
	Key   string
	Value []byte
}

// MetaGet returns the value of key in the meta keyspace. ok is false when the
// key does not exist.
func (s *Store) MetaGet(key string) (value []byte, ok bool, err error) {
	v, closer, err := s.db.Get(metaKVKey(key))
	if err == pebble.ErrNotFound {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("store: get meta key %q: %w", key, err)
	}
	value = append([]byte(nil), v...)
	if err := closer.Close(); err != nil {
		return nil, false, fmt.Errorf("store: get meta key %q: %w", key, err)
	}
	return value, true, nil
}

// MetaHas reports whether key exists in the meta keyspace, without copying
// its value.
func (s *Store) MetaHas(key string) (bool, error) {
	_, closer, err := s.db.Get(metaKVKey(key))
	if err == pebble.ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store: get meta key %q: %w", key, err)
	}
	if err := closer.Close(); err != nil {
		return false, fmt.Errorf("store: get meta key %q: %w", key, err)
	}
	return true, nil
}

// MetaList returns all meta keyspace entries whose key starts with prefix,
// sorted by key.
func (s *Store) MetaList(prefix string) ([]MetaKV, error) {
	lower := metaKVKey(prefix)
	upper := metaKVUpper
	if prefix != "" {
		upper = upperBound(lower)
	}
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, fmt.Errorf("store: meta list iter: %w", err)
	}
	defer func() { _ = iter.Close() }()
	var out []MetaKV
	for iter.First(); iter.Valid(); iter.Next() {
		out = append(out, MetaKV{
			Key:   string(iter.Key()[1:]),
			Value: append([]byte(nil), iter.Value()...),
		})
	}
	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("store: meta list: %w", err)
	}
	return out, nil
}

// HasMeta reports whether the meta keyspace holds any key. A store with meta
// keys can only be read by binaries that understand them, so checkpoints of it
// must use the newer checkpoint format.
func (s *Store) HasMeta() (bool, error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: metaKVLower, UpperBound: metaKVUpper})
	if err != nil {
		return false, fmt.Errorf("store: meta iter: %w", err)
	}
	defer func() { _ = iter.Close() }()
	ok := iter.First()
	return ok, iter.Error()
}

// --- Read path ---

// KeyValue is the result of a point lookup or range scan.
type KeyValue struct {
	Key            string
	Value          []byte
	Revision       int64
	CreateRevision int64
	PrevRevision   int64
	Version        int64
	Lease          int64
}

// ReadOptions refines store reads. Zero values mean HEAD, no lower key bound,
// no limit, and full results.
type ReadOptions struct {
	Revision int64
	FromKey  string
	Limit    int64
	// KeysOnly returns each key with its Revision, CreateRevision and Version
	// only: Value, Lease and PrevRevision are left unset. A listing at HEAD is
	// then served from the index without loading log records.
	KeysOnly bool
}

// Get returns the current value of key, or nil if not found.
func (s *Store) Get(key string) (*KeyValue, error) {
	ie, err := idxEntryFrom(s.db, key)
	if err != nil || ie.rev == 0 {
		return nil, err
	}
	return logEntryForIdx(s.db, make([]byte, logKeyScratchSize), key, ie)
}

// GetAt returns the value of key as of revision. A revision of 0 means current.
// Revision-pinned reads prefer the history ring, then the undo-from-HEAD
// scan, then log replay; both ring and scan signal with errUndoChain when
// they cannot serve the revision.
func (s *Store) GetAt(key string, revision int64) (*KeyValue, error) {
	targetRev, err := s.resolveReadRevision(revision)
	if err != nil {
		return nil, err
	}
	if revision == 0 {
		return s.Get(key)
	}
	if s.nearHead(targetRev) {
		// Ring first, then the undo scan; both signal errUndoChain on gaps.
		kv, err := s.getAtFromHist(key, targetRev)
		if !errors.Is(err, errUndoChain) {
			return kv, err
		}
		kv, err = s.getAtFromHead(key, targetRev)
		if !errors.Is(err, errUndoChain) {
			return kv, err
		}
	}
	return s.getAtRevision(key, targetRev)
}

// Exists reports whether key is currently live without loading its value.
func (s *Store) Exists(key string) (bool, error) {
	rev, err := s.getIdxRev(key)
	if err != nil {
		return false, err
	}
	return rev != 0, nil
}

// ExistsAt reports whether key was live as of revision. A revision of 0 means current.
func (s *Store) ExistsAt(key string, revision int64) (bool, error) {
	if revision == 0 {
		return s.Exists(key)
	}
	kv, err := s.GetAt(key, revision)
	return kv != nil, err
}

func (s *Store) resolveReadRevision(revision int64) (int64, error) {
	currentRev := atomic.LoadInt64(&s.currentRev)
	if revision <= 0 {
		// Like etcd, any revision at or below 0 reads the current state.
		return currentRev, nil
	}
	// etcd convention: Compact(N) preserves data at rev=N; only reads
	// strictly below N are rejected. The Watch path uses the same boundary:
	// events at rev=N survive compaction and remain replayable.
	if compactRev := atomic.LoadInt64(&s.compactRev); compactRev > 0 && revision < compactRev {
		return 0, ErrCompacted
	}
	if revision > currentRev {
		return 0, ErrFutureRevision
	}
	return revision, nil
}

func (s *Store) getIdxRev(key string) (int64, error) {
	return idxRevFrom(s.db, key)
}

// idxRevFrom returns key's current revision in r, or 0 if it is not live.
func idxRevFrom(r pebble.Reader, key string) (int64, error) {
	ie, err := idxEntryFrom(r, key)
	return ie.rev, err
}

// idxEntryFrom returns key's decoded index value in r; rev is 0 if it is not
// live.
func idxEntryFrom(r pebble.Reader, key string) (idxEntry, error) {
	v, closer, err := r.Get(idxKey(key))
	if err == pebble.ErrNotFound {
		return idxEntry{}, nil
	}
	if err != nil {
		return idxEntry{}, fmt.Errorf("store: get idx %q: %w", key, err)
	}
	ie := decodeIdx(v)
	ie.value = cloneValue(ie.value) // v aliases Pebble's buffer until closed
	closer.Close()
	return ie, nil
}

// idxToKeysOnlyKV builds a keys-only KeyValue from a v2 index value.
func idxToKeysOnlyKV(key string, ie idxEntry) *KeyValue {
	kv := &KeyValue{}
	idxToKeysOnlyKVInto(kv, key, ie)
	return kv
}

func idxToKeysOnlyKVInto(kv *KeyValue, key string, ie idxEntry) {
	*kv = KeyValue{Key: key, Revision: ie.rev, CreateRevision: ie.createRevision, Version: ie.version}
}

// idxToKVInto fills kv from a v3 index value, as viewToKVInto would from the
// log record it copies.
func idxToKVInto(kv *KeyValue, key string, ie idxEntry) {
	*kv = KeyValue{
		Key:            key,
		Value:          cloneValue(ie.value),
		Revision:       ie.rev,
		CreateRevision: ie.createRevision,
		PrevRevision:   ie.prevRevision,
		Version:        logVersion(ie.version, false),
		Lease:          ie.lease,
	}
}

// kvSlab hands out KeyValues from shared backing arrays, so that a listing of
// n keys allocates a few arrays rather than n structs. An array is never
// grown in place, so the pointers already handed out stay valid.
//
// Arrays start at kvSlabMin and double up to kvSlabMax, never past what the
// listing's limit can still use: a limit is an upper bound, and paginated
// reads often return far less (small collections, last pages).
type kvSlab struct {
	free  []KeyValue
	size  int
	limit int64 // 0: unlimited
	given int64 // KeyValues allocated so far
}

func newKVSlab(limit int64) *kvSlab {
	return &kvSlab{size: kvSlabMin / 2, limit: limit}
}

const (
	kvSlabMin = 16
	kvSlabMax = 1024
)

func (s *kvSlab) next() *KeyValue {
	if len(s.free) == 0 {
		s.size = min(2*s.size, kvSlabMax)
		n := int64(s.size)
		if s.limit > 0 {
			n = max(min(n, s.limit-s.given), 1)
		}
		s.free = make([]KeyValue, n)
		s.given += n
	}
	kv := &s.free[0]
	s.free = s.free[1:]
	return kv
}

// stripToKeysOnly clears what a keys-only read does not return, so results
// served from the log match those served from the index.
func stripToKeysOnly(kv *KeyValue) {
	kv.Value, kv.Lease, kv.PrevRevision = nil, 0, 0
}

// recordToKV builds a KeyValue from a decoded log record at the given revision.
func recordToKV(key string, rev int64, r *record) *KeyValue {
	return &KeyValue{
		Key:            key,
		Value:          r.value,
		Revision:       rev,
		CreateRevision: r.createRevision,
		PrevRevision:   r.prevRevision,
		Version:        recordVersion(r),
		Lease:          r.lease,
	}
}

// viewToKV builds a KeyValue from a record decoded in place, copying its
// value out of the source buffer.
func viewToKV(key string, rev int64, r *recordView) *KeyValue {
	kv := &KeyValue{}
	viewToKVInto(kv, key, rev, r)
	return kv
}

// viewToKVInto is viewToKV filling kv.
func viewToKVInto(kv *KeyValue, key string, rev int64, r *recordView) {
	*kv = KeyValue{
		Key:            key,
		Value:          cloneValue(r.value),
		Revision:       rev,
		CreateRevision: r.createRevision,
		PrevRevision:   r.prevRevision,
		Version:        logVersion(r.version, r.delete),
		Lease:          r.lease,
	}
}

func (s *Store) getLogEntry(key string, rev int64) (*KeyValue, error) {
	return logEntryFrom(s.db, key, rev)
}

func logEntryFrom(db pebble.Reader, key string, rev int64) (*KeyValue, error) {
	return logEntryAt(db, make([]byte, logKeyScratchSize), key, rev)
}

// logKeyScratchSize fits both a log key and a txn sub-op log key.
const logKeyScratchSize = 11

// logEntryForIdx loads key's log record located by its index value. A v2
// value points at the record directly; a v1 value falls back to logEntryAt's
// search. lk is a logKeyScratchSize scratch buffer.
func logEntryForIdx(db pebble.Reader, lk []byte, key string, ie idxEntry) (*KeyValue, error) {
	return logEntryForIdxInto(db, lk, key, ie, nil)
}

// logEntryForIdxInto is logEntryForIdx filling dst, when non-nil, for a
// record found where a v2 index value points. Other records come back in a
// KeyValue of their own.
func logEntryForIdxInto(db pebble.Reader, lk []byte, key string, ie idxEntry, dst *KeyValue) (*KeyValue, error) {
	if ie.inline {
		if dst == nil {
			dst = &KeyValue{}
		}
		idxToKVInto(dst, key, ie)
		return dst, nil
	}
	if !ie.v2 {
		return logEntryAt(db, lk, key, ie.rev)
	}
	k := lk[:9]
	putLogKey(k, ie.rev)
	if ie.sub != idxSubNone {
		k = lk[:11]
		binary.BigEndian.PutUint16(k[9:], ie.sub)
	}
	v, closer, err := db.Get(k)
	if err == pebble.ErrNotFound {
		// Not where the index points; search as for a v1 value.
		return logEntryAt(db, lk, key, ie.rev)
	}
	if err != nil {
		return nil, fmt.Errorf("store: get log rev=%d: %w", ie.rev, err)
	}
	defer func() { _ = closer.Close() }()
	r, err := decodeRecord(v)
	if err != nil {
		return nil, err
	}
	if string(r.key) != key {
		return logEntryAt(db, lk, key, ie.rev)
	}
	if dst == nil {
		return viewToKV(key, ie.rev, &r), nil
	}
	viewToKVInto(dst, key, ie.rev, &r)
	return dst, nil
}

// logEntryAt is logEntryFrom with a caller-supplied logKeyScratchSize scratch
// buffer for the log key, so scans can look up many entries without
// allocating a key for each.
func logEntryAt(db pebble.Reader, lk []byte, key string, rev int64) (*KeyValue, error) {
	// Fast path: non-txn entries are stored at logKey(rev).
	lk = lk[:9]
	putLogKey(lk, rev)
	v, closer, err := db.Get(lk)
	if err == nil {
		defer closer.Close()
		r, err := decodeRecord(v)
		if err != nil {
			return nil, err
		}
		return viewToKV(key, rev, &r), nil
	}
	if err != pebble.ErrNotFound {
		return nil, fmt.Errorf("store: get log rev=%d: %w", rev, err)
	}

	// Slow path: txn entries are stored at logKeyWithSub(rev, subIndex).
	// Scan all sub-keys at this revision and find the one matching key.
	lower := logKeyWithSub(rev, 0)
	upper := logKey(rev + 1)
	iter, iterErr := db.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if iterErr != nil {
		return nil, fmt.Errorf("store: get log txn scan rev=%d: %w", rev, iterErr)
	}
	defer func() { _ = iter.Close() }()
	for iter.First(); iter.Valid(); iter.Next() {
		r, rerr := decodeRecord(iter.Value())
		if rerr != nil {
			continue
		}
		if string(r.key) == key {
			return viewToKV(key, rev, &r), nil
		}
	}
	return nil, fmt.Errorf("store: get log rev=%d key=%q: not found in txn sub-ops", rev, key)
}

// Reads at a past revision R have two strategies. Replaying the log up to R
// costs O(retained history before R); starting from HEAD and undoing the
// changes made after R costs O(revisions after R). Reads at a recent
// revision — a transaction's snapshot, apiserver's paginated LIST pages —
// are served from HEAD. The replay stays as the fallback for revisions deep
// in history and for any log whose undo chain does not check out.

// errUndoChain reports that a record's PrevRevision did not lead back to the
// state at the target revision, so the caller must replay the log instead.
var errUndoChain = errors.New("store: undo chain inconsistent")

// nearHead reports whether rev is closer to HEAD than to the compaction
// watermark, i.e. whether undoing from HEAD scans fewer revisions than
// replaying up to rev.
func (s *Store) nearHead(rev int64) bool {
	return atomic.LoadInt64(&s.currentRev)-rev <= rev-atomic.LoadInt64(&s.compactRev)
}

// undoAfter returns, for every key matching prefix, fromKey and match that
// changed after rev in snap, its state at rev (nil when it was absent).
//
// The first change to a key after rev records in PrevRevision the revision
// of the key's live version at rev, or 0 when the key did not exist then.
// Compaction keeps that version: it only drops a key's records older than
// its newest one at or before the compaction revision, and rev is at or
// above it.
func undoAfter(snap pebble.Reader, prefix, fromKey string, rev int64, match func(string) bool) (map[string]*KeyValue, error) {
	undo := make(map[string]*KeyValue)
	lk := make([]byte, logKeyScratchSize)
	err := scanChangesAfter(snap, prefix, fromKey, rev, match, func(key string, prevRev int64, create bool) error {
		existed, ok := undoAnchor(prevRev, create, rev)
		if !ok {
			return errUndoChain
		}
		if !existed {
			undo[key] = nil
			return nil
		}
		prev, err := logEntryAt(snap, lk, key, prevRev)
		if err != nil || prev == nil {
			return errUndoChain
		}
		undo[key] = prev
		return nil
	})
	if err != nil {
		return nil, err
	}
	return undo, nil
}

// presenceAfter is undoAfter for a count: which keys changed after rev, and
// whether each was live then, without reading any of their records. See
// countFromPresence for why a count needs no more than that.
func presenceAfter(snap pebble.Reader, prefix, fromKey string, rev int64, match func(string) bool) (map[string]bool, error) {
	present := make(map[string]bool)
	err := scanChangesAfter(snap, prefix, fromKey, rev, match, func(key string, prevRev int64, create bool) error {
		existed, ok := undoAnchor(prevRev, create, rev)
		if !ok {
			return errUndoChain
		}
		present[key] = existed
		return nil
	})
	if err != nil {
		return nil, err
	}
	return present, nil
}

// scanChangesAfter visits the first change after rev to each key matching
// prefix, fromKey and match, which is the change that records where the key
// stood at rev.
func scanChangesAfter(
	snap pebble.Reader,
	prefix, fromKey string,
	rev int64,
	match func(string) bool,
	visit func(key string, prevRev int64, create bool) error,
) error {
	iter, err := snap.NewIter(&pebble.IterOptions{LowerBound: logKey(rev + 1), UpperBound: logUpper})
	if err != nil {
		return fmt.Errorf("store: undo scan iter: %w", err)
	}
	defer func() { _ = iter.Close() }()

	seen := make(map[string]struct{})
	for iter.First(); iter.Valid(); iter.Next() {
		r, err := decodeRecord(iter.Value())
		if err != nil {
			return err
		}
		// Filter on the aliased key bytes; the comparisons don't allocate.
		if _, ok := seen[string(r.key)]; ok || len(r.key) < len(prefix) ||
			string(r.key[:len(prefix)]) != prefix || string(r.key) < fromKey {
			continue
		}
		key := string(r.key)
		if match != nil && !match(key) {
			continue
		}
		seen[key] = struct{}{}
		if err := visit(key, r.prevRevision, r.create); err != nil {
			return err
		}
	}
	return iter.Error()
}

func (s *Store) getAtFromHead(key string, rev int64) (*KeyValue, error) {
	snap := s.db.NewSnapshot()
	defer func() { _ = snap.Close() }()

	ie, err := idxEntryFrom(snap, key)
	if err != nil {
		return nil, err
	}
	cur := ie.rev
	if cur != 0 && cur <= rev {
		// Unchanged since rev.
		return logEntryForIdx(snap, make([]byte, logKeyScratchSize), key, ie)
	}
	undo, err := undoAfter(snap, key, "", rev, func(k string) bool { return k == key })
	if err != nil {
		return nil, err
	}
	if kv, changed := undo[key]; changed {
		return kv, nil
	}
	if cur != 0 {
		// Live at a revision after rev, yet no change after rev.
		return nil, errUndoChain
	}
	return nil, nil
}

func (s *Store) listAtFromHead(prefix string, opts ReadOptions, rev int64) ([]*KeyValue, error) {
	snap := s.db.NewSnapshot()
	defer func() { _ = snap.Close() }()

	undo, err := undoAfter(snap, prefix, opts.FromKey, rev, nil)
	if err != nil {
		return nil, err
	}
	return listFromUndo(snap, prefix, opts, undo)
}

func (s *Store) countAtFromHead(prefix, fromKey string, rev int64) (int64, error) {
	snap := s.db.NewSnapshot()
	defer func() { _ = snap.Close() }()

	present, err := presenceAfter(snap, prefix, fromKey, rev, nil)
	if err != nil {
		return 0, err
	}
	return countFromPresence(snap, prefix, fromKey, present)
}

func (s *Store) getAtRevision(key string, targetRev int64) (*KeyValue, error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: logLower,
		UpperBound: logKey(targetRev + 1),
	})
	if err != nil {
		return nil, fmt.Errorf("store: get-at iter: %w", err)
	}
	defer func() { _ = iter.Close() }()

	for iter.Last(); iter.Valid(); iter.Prev() {
		rev := decodeLogKey(iter.Key())
		r, err := decodeRecord(iter.Value())
		if err != nil {
			return nil, err
		}
		if string(r.key) != key {
			continue
		}
		if r.delete {
			return nil, nil
		}
		return viewToKV(key, rev, &r), nil
	}
	return nil, iter.Error()
}

// List returns all live keys with the given prefix, sorted lexicographically.
// If prefix is empty, all keys are returned.
func (s *Store) List(prefix string) ([]*KeyValue, error) {
	return s.ListLimit(prefix, 0)
}

// ListLimit returns up to limit live keys with the given prefix. A limit <= 0
// returns all matching keys.
func (s *Store) ListLimit(prefix string, limit int64) ([]*KeyValue, error) {
	return s.ListRange(prefix, ReadOptions{Limit: limit})
}

// ListRange returns live keys matching prefix and opts, sorted lexicographically.
func (s *Store) ListRange(prefix string, opts ReadOptions) ([]*KeyValue, error) {
	targetRev, err := s.resolveReadRevision(opts.Revision)
	if err != nil {
		return nil, err
	}
	if opts.Revision == 0 {
		return s.listCurrent(prefix, opts.FromKey, opts.Limit, opts.KeysOnly)
	}
	var kvs []*KeyValue
	fromHead := s.nearHead(targetRev)
	if fromHead {
		// The ring serves the same shape undoFromHead would; it earns its
		// keep here, where the alternative is scanning the log tail.
		kvs, err = s.listAtFromHist(prefix, opts, targetRev)
		if errors.Is(err, errUndoChain) {
			kvs, err = s.listAtFromHead(prefix, opts, targetRev)
		}
	}
	if !fromHead || errors.Is(err, errUndoChain) {
		kvs, err = s.listAtByReplay(prefix, opts, targetRev)
	}
	if err != nil {
		return nil, err
	}
	// Past-revision listings take some or all records from the log.
	if opts.KeysOnly {
		for _, kv := range kvs {
			stripToKeysOnly(kv)
		}
	}
	return kvs, nil
}

// listAtByReplay rebuilds the state at targetRev by replaying the log from
// the start. Its cost grows with the retained history rather than with the
// distance from HEAD, which is what listAtFromHead avoids.
func (s *Store) listAtByReplay(prefix string, opts ReadOptions, targetRev int64) ([]*KeyValue, error) {
	events, _, err := s.scanLog(prefix, 1, targetRev, false, opts.KeysOnly)
	if err != nil {
		return nil, err
	}
	latest := make(map[string]*KeyValue)
	for _, ev := range events {
		if ev.Type == EventDelete {
			delete(latest, ev.KV.Key)
			continue
		}
		latest[ev.KV.Key] = ev.KV
	}

	keys := make([]string, 0, len(latest))
	for key := range latest {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	out := make([]*KeyValue, 0, len(keys))
	for _, key := range keys {
		if opts.FromKey != "" && key < opts.FromKey {
			continue
		}
		if opts.Limit > 0 && int64(len(out)) >= opts.Limit {
			break
		}
		out = append(out, latest[key])
	}
	return out, nil
}

// idxBounds returns the index-iteration bounds for keys with prefix, advancing
// the lower bound to fromKey when fromKey is lexicographically beyond prefix.
func idxBounds(prefix, fromKey string) (lower, upper []byte) {
	lower = idxKey(prefix)
	if fromKey != "" {
		fromLower := idxKey(fromKey)
		if string(fromLower) > string(lower) {
			lower = fromLower
		}
	}
	return lower, idxKeyUpper(prefix)
}

func (s *Store) listCurrent(prefix, fromKey string, limit int64, keysOnly bool) ([]*KeyValue, error) {
	return listCurrentFrom(s.db, prefix, fromKey, limit, keysOnly)
}

// listCurrentFrom lists live keys at HEAD in db. keysOnly results are built
// from v2 index values alone; only keys with a v1 value load their record.
func listCurrentFrom(db pebble.Reader, prefix, fromKey string, limit int64, keysOnly bool) ([]*KeyValue, error) {
	lower, upper := idxBounds(prefix, fromKey)

	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return nil, fmt.Errorf("store: list iter: %w", err)
	}
	defer func() { _ = iter.Close() }()

	slab := newKVSlab(limit)
	// The index yields keys in key order, but the log is keyed by revision, so
	// reading each record as the scan reaches it means a random seek per key.
	// Collect what has to be read and fetch it in log order afterwards; see
	// fetchLogRecords.
	//
	// One slice holds every entry the scan yields, whether or not it needs a
	// record. Growing a second slice beside it was the largest single cost of
	// an unpaginated list: two geometric growth chains, 48 bytes of element
	// between them, against this one's 40. The result and the fetch set are
	// both taken from it once the scan is done.
	ents := make([]logTarget, 0, listScanCap(limit))
	for iter.First(); iter.Valid(); iter.Next() {
		if limit > 0 && int64(len(ents)) >= limit {
			break
		}
		k := string(iter.Key()[1:]) // strip 'i' prefix
		ie := decodeIdx(iter.Value())
		kv := slab.next()
		if keysOnly && ie.v2 {
			// Served from the index; no log record to read.
			idxToKeysOnlyKVInto(kv, k, ie)
		} else if ie.inline {
			// So is a full read of an inline value.
			idxToKVInto(kv, k, ie)
		} else {
			// Hold the key on the KeyValue rather than on the target, so the
			// target costs no second string header per entry.
			kv.Key = k
		}
		ie.value = nil // aliases the iterator; kv already holds a copy
		ents = append(ents, logTarget{dst: kv, ie: ie})
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}

	// The result is in key order and its size is now known, so it costs one
	// sized allocation. It has to be taken before the fetch set, which
	// fetchLogRecords reorders by revision.
	out := make([]*KeyValue, len(ents))
	for i, e := range ents {
		out[i] = e.dst
	}
	// Entries served from the index need no record; compact the rest in
	// place rather than build a second slice.
	todo := ents[:0]
	for _, e := range ents {
		if !e.ie.inline && (!keysOnly || !e.ie.v2) {
			todo = append(todo, e)
		}
	}
	if err := fetchLogRecords(db, todo, keysOnly); err != nil {
		return nil, err
	}
	return out, nil
}

// listScanCap is the capacity a listing's entry slice starts at.
//
// A paginated list knows how many entries it can yield, but the limit comes
// from the caller, so a wild one must not size an allocation: an etcd client
// is free to ask for a limit of 1<<40 over a range holding ten keys. Cap the
// head start and let append grow from there.
func listScanCap(limit int64) int {
	if limit > 0 {
		return int(min(limit, kvSlabMax))
	}
	return kvSlabMin
}

// logTarget is one entry a listing scan yielded: the KeyValue it belongs to
// and the index entry pointing at its record. For the entries fetchLogRecords
// is given it is the record to read and where to put it; dst.Key is already
// set, which is both the key to look for and where the result belongs, so
// filling dst in place keeps the caller's ordering whatever order the records
// are read in.
type logTarget struct {
	dst *KeyValue
	ie  idxEntry
}

// listLogFallbacks counts records the batched fetch could not take from its
// own iterator and had to look up one at a time.
//
// A fallback is correct, just slower, which is why it needs counting: a change
// that stops the fast route finding records — a wrong iterator bound, say —
// would cost the whole speedup without failing anything. On a healthy store
// reading records the index points at, this stays where it started.
var listLogFallbacks atomic.Int64

// fetchLogRecords reads the log record each target points at, in log-key
// order, through a single forward-seeking iterator.
//
// Log keys are 'l' + revision, so sorting the targets by revision turns what
// would be one independent point lookup per key — each re-seeking an SSTable's
// two-level index from the top — into one walk forward. On a collection of
// 5000 4 KiB values that is ~31% off an unpaginated list, and ~39% off a
// paginated walk of 20000 keys.
//
// Anything the walk cannot answer directly falls back to logEntryForIdxInto,
// which holds the cases where the index does not simply point at the record:
// v1 entries, a revision whose record is missing, and a record holding a
// different key.
func fetchLogRecords(db pebble.Reader, todo []logTarget, keysOnly bool) error {
	if len(todo) == 0 {
		return nil
	}
	lk := make([]byte, logKeyScratchSize)
	slices.SortFunc(todo, func(a, b logTarget) int {
		if a.ie.rev != b.ie.rev {
			return cmp.Compare(a.ie.rev, b.ie.rev)
		}
		return cmp.Compare(a.ie.sub, b.ie.sub)
	})

	// The upper bound is the first key of the next revision, which sorts above
	// every sub-keyed record of the last one.
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: logKey(todo[0].ie.rev),
		UpperBound: logKey(todo[len(todo)-1].ie.rev + 1),
	})
	if err != nil {
		return fmt.Errorf("store: list log iter: %w", err)
	}
	defer func() { _ = iter.Close() }()

	for _, t := range todo {
		key := t.dst.Key
		if filled, err := fillFromLogIter(iter, lk, key, t.ie, t.dst); err != nil {
			return err
		} else if !filled {
			listLogFallbacks.Add(1)
			kv, err := logEntryForIdxInto(db, lk, key, t.ie, t.dst)
			if err != nil {
				return err
			}
			// Its fallbacks answer from a KeyValue of their own rather than
			// filling dst, and dst is already in the caller's result.
			if kv != t.dst {
				*t.dst = *kv
			}
		}
		if keysOnly {
			stripToKeysOnly(t.dst)
		}
	}
	return iter.Error()
}

// fillFromLogIter seeks iter to the record ie points at and decodes it into
// dst, reporting whether it did. A false return means the record was not where
// the index said, which is for the caller's slower path to resolve.
func fillFromLogIter(iter *pebble.Iterator, lk []byte, key string, ie idxEntry, dst *KeyValue) (bool, error) {
	if !ie.v2 {
		return false, nil
	}
	k := lk[:9]
	putLogKey(k, ie.rev)
	if ie.sub != idxSubNone {
		k = lk[:11]
		binary.BigEndian.PutUint16(k[9:], ie.sub)
	}
	if !iter.SeekGE(k) || string(iter.Key()) != string(k) {
		return false, nil
	}
	r, err := decodeRecord(iter.Value())
	if err != nil {
		return false, err
	}
	if string(r.key) != key {
		return false, nil
	}
	viewToKVInto(dst, key, ie.rev, &r)
	return true, nil
}

// Count returns the number of live keys with the given prefix.
func (s *Store) Count(prefix string) (int64, error) {
	return s.CountRange(prefix, ReadOptions{})
}

// CountRange returns the number of live keys matching prefix and opts.
func (s *Store) CountRange(prefix string, opts ReadOptions) (int64, error) {
	if opts.Revision == 0 {
		return s.countCurrent(prefix, opts.FromKey)
	}
	targetRev, err := s.resolveReadRevision(opts.Revision)
	if err != nil {
		return 0, err
	}
	if s.nearHead(targetRev) {
		if n, err := s.countAtFromHist(prefix, opts.FromKey, targetRev); !errors.Is(err, errUndoChain) {
			return n, err
		}
		n, err := s.countAtFromHead(prefix, opts.FromKey, targetRev)
		if !errors.Is(err, errUndoChain) {
			return n, err
		}
	}
	kvs, err := s.ListRange(prefix, ReadOptions{Revision: opts.Revision, FromKey: opts.FromKey, KeysOnly: true})
	if err != nil {
		return 0, err
	}
	return int64(len(kvs)), nil
}

// countCurrent counts live keys with prefix at HEAD whose key is
// lexicographically >= fromKey when fromKey is set.
func (s *Store) countCurrent(prefix, fromKey string) (int64, error) {
	return countCurrentFrom(s.db, prefix, fromKey)
}

func countCurrentFrom(db pebble.Reader, prefix, fromKey string) (int64, error) {
	lower, upper := idxBounds(prefix, fromKey)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return 0, fmt.Errorf("store: count-from iter: %w", err)
	}
	defer func() { _ = iter.Close() }()
	var n int64
	for iter.First(); iter.Valid(); iter.Next() {
		n++
	}
	return n, iter.Error()
}

// History returns change events for a single key in revision order.
func (s *Store) History(key string) ([]Event, error) {
	if key == "" {
		return nil, fmt.Errorf("store: history key must not be empty")
	}
	events, _, err := s.scanLog("", 1, atomic.LoadInt64(&s.currentRev), true, false)
	if err != nil {
		return nil, err
	}
	out := make([]Event, 0, len(events))
	for _, ev := range events {
		if ev.KV != nil && ev.KV.Key == key {
			out = append(out, ev)
		}
	}
	return out, nil
}

// Changes returns change events for keys matching prefix in [fromRev, toRev].
func (s *Store) Changes(prefix string, fromRev, toRev int64) ([]Event, error) {
	if fromRev <= 0 {
		return nil, fmt.Errorf("store: from revision must be >= 1")
	}
	if toRev < fromRev {
		return nil, fmt.Errorf("store: to revision must be >= from revision")
	}
	currentRev := atomic.LoadInt64(&s.currentRev)
	if currentRev == 0 || fromRev > currentRev {
		return []Event{}, nil
	}
	if toRev > currentRev {
		toRev = currentRev
	}
	events, _, err := s.scanLog(prefix, fromRev, toRev, true, false)
	return events, err
}

// --- Watch ---

const watchLiveBatchBuffer = 1024

// watchProgressInterval bounds how often a watch whose prefix saw no events is
// sent a standalone progress marker. A watch that *did* receive events gets its
// marker appended to that batch for free, so this only paces the otherwise
// silent ones. Consumers use progress to answer "how current am I" on roughly
// a one-second cadence, so pacing markers to match keeps the cost proportional
// to what is consumed rather than to the write rate.
const watchProgressInterval = time.Second

// watchReplayWindow bounds how many revisions a catching-up watch decodes
// before sending what it decoded. A watch that starts at an old revision — an
// apiserver reconnecting at the revision it last saw, after a restart or a
// dropped connection — would otherwise hold every event since that revision,
// values included, before the first one reaches the client. Replaying in
// windows makes the cost the window rather than the gap, which has no bound
// of its own: with autocompaction off the gap can be the whole history.
//
// A revision is still the smallest unit, so one very large transaction
// exceeds a window on its own. That is inherent — a revision's events are
// decoded together — and bounded by the transaction size limit.
//
// Declared as var (not const) so unit tests can shrink the window to exercise
// the windowing itself rather than a gap large enough to reach it.
var watchReplayWindow int64 = 1024

type watchSubscription struct {
	id         uint64
	prefix     string
	withPrevKV bool
	progress   bool
	nextRev    int64
	live       chan []Event
}

// EventType classifies a watch event.
type EventType int

const (
	EventPut      EventType = iota // create or update
	EventDelete                    // deletion
	EventProgress                  // no data change; reports how far this watch is synced
)

// Event is a single watch notification.
type Event struct {
	Type   EventType
	KV     *KeyValue
	PrevKV *KeyValue // nil for creates

	// Revision is set only on EventProgress, where it reports the revision
	// through which every matching event has already been delivered on this
	// channel. Put and Delete leave it zero; their revision is KV.Revision.
	Revision int64
}

// WatchOptions configures an optional watch parameter.
type WatchOptions struct {
	// PrevKV requests the previous KV on updates and deletes. Off by default:
	// populating it adds one Pebble lookup per non-create event, which is
	// significant under high churn.
	PrevKV bool

	// Progress requests EventProgress markers on the channel. Off by default
	// so consumers that only switch on Put/Delete never observe an event with
	// a nil KV.
	Progress bool
}

// Watch streams events for keys matching prefix starting from startRev+1.
// The channel is closed when ctx is cancelled.
//
// With opts.Progress, the channel also carries EventProgress markers. A marker
// is emitted in-band, so it can never overtake an undelivered event: on receipt,
// every matching event at or below its Revision has already been read from this
// channel. That is what lets a consumer answer "I am synced through R" for a
// prefix that has seen no writes at all. Every run of events is followed by a
// marker, so a consumer that needs whole revisions can hold back the newest
// one until a marker (or a later revision's event) shows it is complete.
//
// The channel buffer is intentionally small. Backpressure should flow back to
// scanLog quickly so a slow consumer doesn't accumulate large amounts of
// converted events in memory and doesn't delay compaction by holding live
// references to old revisions. The etcd handler's drain loop coalesces
// whatever is immediately available into one WatchResponse, so a small buffer
// still amortises gRPC Send overhead.
func (s *Store) Watch(ctx context.Context, prefix string, startRev int64, opts WatchOptions) (<-chan Event, error) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()

	select {
	case <-s.closed:
		return nil, ErrClosed
	default:
	}
	ch := make(chan Event, 64)
	unregister := s.registerWatch(prefix)
	sub := &watchSubscription{
		prefix:     prefix,
		withPrevKV: opts.PrevKV,
		progress:   opts.Progress,
		live:       make(chan []Event, watchLiveBatchBuffer),
	}

	// Most Kubernetes watches start at the store's current revision. Register
	// those synchronously so an Apply immediately following Watch cannot turn
	// into a separate historical scan. Watches starting behind currentRev use
	// the replay/handoff path in watchLoop.
	s.watchHubMu.Lock()
	boundary := atomic.LoadInt64(&s.currentRev)
	registered := startRev >= boundary
	if registered {
		s.addWatchSubscriptionLocked(sub, startRev+1)
	}
	s.watchHubMu.Unlock()
	s.startWatchDispatcher(boundary + 1)

	s.watcherWg.Add(1)
	go s.watchLoop(ctx, prefix, startRev, opts.PrevKV, boundary, registered, ch, sub, unregister)
	return ch, nil
}

func (s *Store) addWatchSubscriptionLocked(sub *watchSubscription, nextRev int64) {
	if s.watchers == nil {
		s.watchers = make(map[uint64]*watchSubscription)
	}
	s.nextWatchID++
	sub.id = s.nextWatchID
	sub.nextRev = nextRev
	s.watchers[sub.id] = sub
	// Wake an idle dispatch loop. Close-and-replace so a waiter that captured
	// the channel before this registration observes the close.
	if s.watcherWake != nil {
		close(s.watcherWake)
		s.watcherWake = nil
	}
}

// watcherWakeChanLocked returns the current wake channel, creating it on first
// use. Callers must hold watchHubMu.
func (s *Store) watcherWakeChanLocked() chan struct{} {
	if s.watcherWake == nil {
		s.watcherWake = make(chan struct{})
	}
	return s.watcherWake
}

func (s *Store) removeWatchSubscription(sub *watchSubscription) {
	s.watchHubMu.Lock()
	if current, ok := s.watchers[sub.id]; ok && current == sub {
		delete(s.watchers, sub.id)
		close(sub.live)
	}
	s.watchHubMu.Unlock()
}

func (s *Store) registerWatch(prefix string) func() {
	s.mu.Lock()
	if s.watchPrefixes == nil {
		s.watchPrefixes = make(map[string]int)
	}
	s.watchPrefixes[prefix]++
	// Set the gauge under the lock: it is a snapshot of the map, so a Set that
	// landed out of order would latch a stale count.
	if metrics.WatchActive != nil {
		metrics.WatchActive.Inc()
		metrics.WatchActivePrefixes.Set(float64(len(s.watchPrefixes)))
	}
	s.mu.Unlock()

	return func() {
		s.mu.Lock()
		if n := s.watchPrefixes[prefix]; n <= 1 {
			delete(s.watchPrefixes, prefix)
		} else {
			s.watchPrefixes[prefix] = n - 1
		}
		if metrics.WatchActive != nil {
			metrics.WatchActive.Dec()
			metrics.WatchActivePrefixes.Set(float64(len(s.watchPrefixes)))
		}
		s.mu.Unlock()
	}
}

func (s *Store) watchLoop(
	ctx context.Context,
	prefix string,
	startRev int64,
	withPrevKV bool,
	boundary int64,
	registered bool,
	ch chan<- Event,
	sub *watchSubscription,
	unregister func(),
) {
	defer s.watcherWg.Done()
	defer unregister()
	defer close(ch)
	defer s.removeWatchSubscription(sub)

	if !registered {
		nextRev := startRev + 1
		if err := s.WaitForRevision(ctx, nextRev); err != nil {
			return
		}
		if boundary < nextRev {
			boundary = atomic.LoadInt64(&s.currentRev)
		}

		if !s.replayWatchRange(ctx, prefix, nextRev, boundary, withPrevKV, ch) {
			return
		}

		// Atomically choose a handoff revision and register only for later
		// revisions. The small gap is replayed below; concurrent Apply calls
		// queue revisions after handoff in sub.live, so there is no gap or
		// duplicate at the replay/live boundary.
		s.watchHubMu.Lock()
		handoff := atomic.LoadInt64(&s.currentRev)
		s.addWatchSubscriptionLocked(sub, handoff+1)
		s.watchHubMu.Unlock()

		if !s.replayWatchRange(ctx, prefix, boundary+1, handoff, withPrevKV, ch) {
			return
		}
		// Seal the replay the same way the dispatcher seals a live batch.
		if sub.progress && !s.sendWatchEvents(ctx, ch, []Event{progressEvent(handoff)}) {
			return
		}
	}

	for {
		select {
		case events, ok := <-sub.live:
			if !ok || !s.sendWatchEvents(ctx, ch, events) {
				return
			}
		case <-s.closed:
			return
		case <-ctx.Done():
			return
		}
	}
}

// replayWatchRange decodes [fromRev, toRev] in windows of watchReplayWindow
// revisions, sending each window before decoding the next, and reports false
// when the watch should end.
//
// The compaction check is per window rather than once for the whole range,
// because each window is only answerable from the records that were present
// when it was scanned. applyCompact raises compactRev before its deletions
// commit, so a scan that silently missed records sees it immediately after.
// Ending the watch there leaves the client to watch again from the last
// revision it received — past what was compacted away, so usually without the
// relist the all-or-nothing replay forced.
func (s *Store) replayWatchRange(ctx context.Context, prefix string, fromRev, toRev int64, withPrevKV bool, ch chan<- Event) bool {
	for from := fromRev; from <= toRev; from += watchReplayWindow {
		events, ok := s.scanWatchRange(prefix, from, min(from+watchReplayWindow-1, toRev), withPrevKV)
		if !ok {
			return false
		}
		if atomic.LoadInt64(&s.compactRev) > from {
			return false
		}
		if !s.sendWatchEvents(ctx, ch, events) {
			return false
		}
	}
	return true
}

func (s *Store) scanWatchRange(prefix string, fromRev, toRev int64, withPrevKV bool) ([]Event, bool) {
	if toRev < fromRev {
		return nil, true
	}
	start := time.Now()
	events, scanned, err := s.scanLog(prefix, fromRev, toRev, withPrevKV, false)
	if err != nil {
		return nil, false
	}
	recordWatchScanMetrics(time.Since(start), fromRev, toRev, scanned, len(events))
	return events, true
}

func (s *Store) sendWatchEvents(ctx context.Context, ch chan<- Event, events []Event) bool {
	for _, ev := range events {
		select {
		case ch <- ev:
		case <-s.closed:
			return false
		case <-ctx.Done():
			return false
		}
	}
	return true
}

func (s *Store) startWatchDispatcher(nextRev int64) {
	s.dispatchOnce.Do(func() {
		s.dispatchWg.Add(1)
		go s.watchDispatchLoop(nextRev)
	})
}

// watchDispatchLoop is the single live revision-log scanner for this Store.
// It is deliberately asynchronous from Apply: commits only wake the loop, and
// watch decoding, PrevKV reconstruction, and slow-consumer handling never add
// latency to WAL apply or follower acknowledgement.
func (s *Store) watchDispatchLoop(nextRev int64) {
	defer s.dispatchWg.Done()
	ctx := context.Background()
	// Pacing state for standalone markers: the revision last announced to
	// otherwise-silent watches, and when.
	var (
		lastMarkerRev int64
		lastMarkerAt  time.Time
	)

	for {
		// While no watch is subscribed, reset the scan cursor and block until a
		// watch registers instead of scanning every commit for no consumer. The
		// check, reset, and wake-channel capture happen under one lock hold: a
		// watch registers under watchHubMu, so it either predates the check
		// (map non-empty, no wait) or closes the captured wake channel after it.
		// A later watch replays its own requested range before joining live
		// delivery, so skipping the intervening history here loses nothing.
		s.watchHubMu.Lock()
		for len(s.watchers) == 0 {
			nextRev = atomic.LoadInt64(&s.currentRev) + 1
			wake := s.watcherWakeChanLocked()
			s.watchHubMu.Unlock()
			select {
			case <-wake:
			case <-s.closed:
				return
			}
			s.watchHubMu.Lock()
		}
		s.watchHubMu.Unlock()
		if err := s.WaitForRevision(ctx, nextRev); err != nil {
			return
		}
		toRev := atomic.LoadInt64(&s.currentRev)
		// Bound what one iteration decodes. Dispatch is deliberately
		// asynchronous from Apply, so a write burst — or a round of PrevKV
		// lookups and fan-out — lets the gap grow, and the scan holds every
		// event in it, values included, for the whole keyspace. Capping the
		// span costs another iteration and keeps the loop's footprint
		// independent of how far behind it fell.
		//
		// A capped toRev leaves caughtUp false, which is what it means: the
		// loop comes straight back round rather than blocking, so the marker
		// pacing below still has a later iteration to announce the newest
		// revision from.
		if toRev-nextRev+1 > watchReplayWindow {
			toRev = nextRev + watchReplayWindow - 1
		}
		start := time.Now()
		events, scanned, err := s.scanLog("", nextRev, toRev, false, false)
		if err != nil {
			return
		}
		// A compaction past the cursor, applied in the same batch as the
		// revisions it covers or before the loop reached them, may have removed
		// records the scan needed. As in replayWatchRange, watches that wanted
		// them end rather than receive the survivors as if nothing were
		// missing; applyCompact raises compactRev before its deletions commit.
		var lostBelow int64
		if c := atomic.LoadInt64(&s.compactRev); c > nextRev {
			lostBelow = c
		}
		// Standalone markers go to watches that matched nothing; watches that
		// did receive events carry their marker in the same batch for free and
		// are never gated here.
		//
		// Pacing bounds the cost under sustained writes, but it must never be
		// what leaves the newest revision unannounced: once the loop catches
		// up it blocks until the next commit, so a marker suppressed here
		// would have no later iteration to correct it and silent watches would
		// stay stale for as long as the store is quiet. Hence "paced, or
		// caught up".
		caughtUp := atomic.LoadInt64(&s.currentRev) <= toRev
		standalone := toRev > lastMarkerRev &&
			(caughtUp || time.Since(lastMarkerAt) >= watchProgressInterval)
		if standalone {
			lastMarkerRev, lastMarkerAt = toRev, time.Now()
		}
		matched := s.dispatchWatchEvents(events, toRev, standalone, lostBelow)
		recordWatchScanMetrics(time.Since(start), nextRev, toRev, scanned, matched)
		nextRev = toRev + 1
	}
}

// dispatchWatchEvents fans one shared decoded batch out in memory. A slow
// consumer cannot block other watches: when its bounded queue fills, that
// watch is closed and can reconnect from its last delivered revision.
//
// PrevKV reconstruction reads the Pebble revision log, which can miss the block
// cache and touch disk. Those reads run between two short watchHubMu holds
// rather than under one, so a cold lookup never stalls watch registration,
// teardown, or delivery to other watches. A watch registered after the snapshot
// has nextRev beyond every revision in this batch (the dispatcher only reaches
// here after scanning up to the committed revision), so it correctly receives
// nothing from this batch and joins from the next one.
//
// Watches whose first wanted revision in the batch is below lostBelow are
// ended instead: the batch may be missing records compaction removed.
func (s *Store) dispatchWatchEvents(events []Event, toRev int64, standalone bool, lostBelow int64) int {
	// snap is a copy of a subscription's routing fields plus a pointer back to
	// the subscription, taken so PrevKV disk reads below run without the lock.
	type snap struct {
		w          *watchSubscription
		id         uint64
		prefix     string
		withPrevKV bool
		progress   bool
		nextRev    int64
	}

	s.watchHubMu.Lock()
	snaps := make([]snap, 0, len(s.watchers))
	for id, w := range s.watchers {
		snaps = append(snaps, snap{
			w:          w,
			id:         id,
			prefix:     w.prefix,
			withPrevKV: w.withPrevKV,
			progress:   w.progress,
			nextRev:    w.nextRev,
		})
	}
	s.watchHubMu.Unlock()
	if len(snaps) == 0 {
		return 0
	}

	// Build each subscriber's batch without holding the hub lock, resolving
	// PrevKV lookups through a shared cache (this loop runs single-threaded).
	type prevKey struct {
		key string
		rev int64
	}
	prevCache := make(map[prevKey]*KeyValue)
	batches := make([][]Event, len(snaps))
	matched := 0
	for i, sn := range snaps {
		var batch []Event
		for j := range events {
			ev := events[j]
			if ev.KV.Revision < sn.nextRev ||
				(sn.prefix != "" && !strings.HasPrefix(ev.KV.Key, sn.prefix)) {
				continue
			}
			if sn.withPrevKV && ev.KV.PrevRevision > 0 {
				pk := prevKey{key: ev.KV.Key, rev: ev.KV.PrevRevision}
				prev, found := prevCache[pk]
				if !found {
					prev, _ = s.getLogEntry(pk.key, pk.rev)
					prevCache[pk] = prev
				}
				ev.PrevKV = prev
			}
			batch = append(batch, ev)
		}
		matched += len(batch)
		// A watch that received events carries its marker in the same batch,
		// even when its last event is already at toRev. The marker is what
		// tells the consumer that revision is complete: the channel carries
		// one event at a time, so without it a consumer that finds the channel
		// empty cannot tell a finished revision from one still being sent.
		if sn.progress && len(batch) > 0 {
			batch = append(batch, progressEvent(toRev))
		}
		batches[i] = batch
	}

	// Watches that matched nothing share one marker slice; every consumer only
	// reads it, so this is a single allocation for the whole fan-out.
	var silent []Event
	if standalone {
		silent = []Event{progressEvent(toRev)}
	}

	// Re-acquire only to publish batches and evict slow consumers. Skip any
	// watch that unsubscribed while batches were being built; IDs are never
	// reused, so an identity check reliably detects removal and prevents a
	// send on a closed channel.
	s.watchHubMu.Lock()
	for i, sn := range snaps {
		batch := batches[i]
		if sn.nextRev < lostBelow {
			if current, ok := s.watchers[sn.id]; ok && current == sn.w {
				delete(s.watchers, sn.id)
				close(sn.w.live)
			}
			continue
		}
		markerOnly := false
		if len(batch) == 0 {
			if silent == nil || !sn.progress {
				continue
			}
			batch, markerOnly = silent, true
		}
		if current, ok := s.watchers[sn.id]; !ok || current != sn.w {
			continue
		}
		select {
		case sn.w.live <- batch:
		default:
			// A full queue means this consumer is too slow for the event
			// stream, so it is evicted and can reconnect from its last
			// delivered revision. A marker is advisory and the next one
			// supersedes it, so dropping one must not cost a watch its
			// subscription — otherwise a watch on a quiet prefix could be
			// evicted by progress traffic alone.
			if markerOnly {
				continue
			}
			delete(s.watchers, sn.id)
			close(sn.w.live)
		}
	}
	s.watchHubMu.Unlock()
	return matched
}

func progressEvent(rev int64) Event {
	return Event{Type: EventProgress, Revision: rev}
}

func recordWatchScanMetrics(d time.Duration, fromRev, toRev int64, scanned, matched int) {
	if metrics.WatchScanDuration == nil {
		return
	}
	metrics.WatchScanDuration.Observe(d.Seconds())
	metrics.WatchScanRevisionSpan.Observe(float64(toRev - fromRev + 1))
	metrics.WatchScanEntriesTotal.WithLabelValues("scanned").Add(float64(scanned))
	metrics.WatchScanEntriesTotal.WithLabelValues("matched").Add(float64(matched))
}

// scanLog reads log entries in [fromRev, toRev] and returns events for keys
// matching prefix plus the number of log records scanned. When withPrevKV is
// false, the per-event PrevKV lookup is skipped; when keysOnly is set, event
// values are left nil. Records are decoded in place and only matching ones
// are copied out.
func (s *Store) scanLog(prefix string, fromRev, toRev int64, withPrevKV, keysOnly bool) ([]Event, int, error) {
	lower := logKey(fromRev)
	upper := logKey(toRev + 1)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("store: scan log iter: %w", err)
	}
	defer func() { _ = iter.Close() }()

	prefixBytes := []byte(prefix)
	var events []Event
	var scanned int
	for iter.First(); iter.Valid(); iter.Next() {
		scanned++
		r, err := decodeRecord(iter.Value())
		if err != nil {
			return nil, scanned, err
		}
		if !bytes.HasPrefix(r.key, prefixBytes) {
			continue
		}
		rev := decodeLogKey(iter.Key())
		if keysOnly {
			r.value = nil
		}
		kv := viewToKV(string(r.key), rev, &r)
		var prevKV *KeyValue
		if withPrevKV && r.prevRevision > 0 {
			prevKV, err = s.getLogEntry(kv.Key, r.prevRevision)
			if err != nil {
				// Previous entry may have been compacted; non-fatal.
				prevKV = nil
			}
		}
		et := EventPut
		if r.delete {
			et = EventDelete
		}
		events = append(events, Event{
			Type:   et,
			KV:     kv,
			PrevKV: prevKV,
		})
	}
	return events, scanned, iter.Error()
}

func recordVersion(r *record) int64 {
	return logVersion(r.version, r.delete)
}

// logVersion is a record's key version. Records written before versions were
// stored carry 0: 1 for a live key, 0 for a deletion.
func logVersion(version int64, deleted bool) int64 {
	if version > 0 {
		return version
	}
	if deleted {
		return 0
	}
	return 1
}

func entryVersion(version int64) int64 {
	if version > 0 {
		return version
	}
	return 1
}
