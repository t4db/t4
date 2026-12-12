// Package election implements S3-based leader election.
//
// The protocol uses atomic conditional PUT operations to safely resolve races:
//
//  1. Read the current lock object (with its ETag).
//     2a. If absent: PutIfAbsent — only one concurrent writer can succeed.
//     2b. If owned by another: become a follower.
//     2c. If owned by us (restart) or being taken over (TakeOver): PutIfMatch
//     using the observed ETag — only succeeds if no one wrote between our
//     Read and our Put.
//  3. On ErrPreconditionFailed: re-read and retry once to find the winner.
//
// There is no TTL on the lock. Liveness is detected via the WAL stream
// (followers attempt a TakeOver after the stream becomes unreachable).
// Leaders do an infrequent read-only watch to detect if they have been
// superseded and step down gracefully.
package election

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/t4db/t4/pkg/object"
)

// LockKey is the fixed object-storage key for the leader lock.
const LockKey = "leader-lock"

// FastTTL is how long a lock written in fast mode stays valid, and the
// liveness TTL of releases before ValidUntilNano existed: they back off while
// LastSeenNano is younger than this. Equal to peer.LeaderLivenessTTL.
const FastTTL = 6 * time.Second

// LockRecord is the content of the leader-lock object.
//
// RenewedNano and ValidUntilNano are written by every lock write of a leader
// and cleared when it releases the lock. LastSeenNano is kept at
// ValidUntilNano - FastTTL, so that nodes of earlier releases, which back off
// while LastSeenNano is younger than FastTTL, back off until ValidUntilNano.
type LockRecord struct {
	NodeID         string `json:"node_id"`
	Term           uint64 `json:"term"`
	LeaderAddr     string `json:"leader_addr"`                // follower peer-stream address
	LastSeenNano   int64  `json:"last_seen_nano"`             // Unix ns; ValidUntilNano - FastTTL, 0 once released
	CommittedRev   int64  `json:"committed_rev"`              // leader's highest committed revision; used as election fence
	RenewedNano    int64  `json:"renewed_nano,omitempty"`     // Unix ns (leader clock) the last lock write started
	ValidUntilNano int64  `json:"valid_until_nano,omitempty"` // Unix ns (leader clock) before which nobody else may take over

	// CommittedSeq and CommittedTerm are the leader's log position when it
	// wrote the lock: the sequence of its last applied entry and that entry's
	// term. Records of earlier releases carry neither and fence by
	// CommittedRev alone.
	CommittedSeq  int64  `json:"committed_seq,omitempty"`
	CommittedTerm uint64 `json:"committed_term,omitempty"`
	// ObjectStoreComplete is set while object storage holds every write the
	// leader acknowledged, so that a candidate may catch up from it past the
	// fence (docs/design/takeover-fence.md).
	ObjectStoreComplete bool `json:"object_store_complete,omitempty"`
	// InSync lists the followers that promise this leader not to take over
	// (see peer.PromiseTTL); the leader's lease depends on their promises
	// (docs/design/fast-takeover.md). Earlier releases drop it when they
	// write the lock, which unlists everyone.
	InSync []string `json:"in_sync,omitempty"`
	// HeartbeatNano is the leader's heartbeat interval, which sets how long
	// the promises of InSync last: a follower decides a takeover by it, not
	// by its own setting. 0 in records of earlier releases, which use 250 ms.
	HeartbeatNano int64 `json:"heartbeat_nano,omitempty"`
}

// Fence is a committed state the lock fences candidates against: a candidate
// that is behind it may lack acknowledged writes and must not take over.
type Fence struct {
	Rev  int64  // revision, for lock records of earlier releases
	Seq  int64  // WAL sequence of the last applied entry
	Term uint64 // term of that entry
}

// Fence returns the fence r records.
func (r *LockRecord) Fence() Fence {
	return Fence{Rev: r.CommittedRev, Seq: r.CommittedSeq, Term: r.CommittedTerm}
}

// Blocks reports whether r fences out a candidate whose committed state is c.
// Positions order by term, then sequence, so that a node holding a deposed
// leader's uncommitted entries ranks below the entries of the leader that
// replaced it. Records of earlier releases, which carry no sequence, fence by
// revision.
func (r *LockRecord) Blocks(c Fence) bool {
	if r.CommittedSeq == 0 && r.CommittedTerm == 0 {
		return r.CommittedRev > c.Rev
	}
	if r.CommittedTerm != c.Term {
		return r.CommittedTerm > c.Term
	}
	return r.CommittedSeq > c.Seq
}

// Released reports whether the leader released the lock on shutdown.
func (r *LockRecord) Released() bool {
	return r.LastSeenNano == 0 && r.RenewedNano == 0
}

// Renewed returns when the lock was last written by its leader. Records of
// earlier releases carry only LastSeenNano.
func (r *LockRecord) Renewed() time.Time {
	if r.RenewedNano != 0 {
		return time.Unix(0, r.RenewedNano)
	}
	return time.Unix(0, r.LastSeenNano)
}

// ValidUntil returns the time before which no node the leader does not know
// about may take over.
func (r *LockRecord) ValidUntil() time.Time {
	if r.ValidUntilNano != 0 {
		return time.Unix(0, r.ValidUntilNano)
	}
	return time.Unix(0, r.LastSeenNano).Add(FastTTL)
}

// stamp records a lock write that started at start and stays valid for ttl.
func (r *LockRecord) stamp(start time.Time, ttl time.Duration) {
	r.RenewedNano = start.UnixNano()
	r.ValidUntilNano = start.Add(ttl).UnixNano()
	r.LastSeenNano = r.ValidUntilNano - int64(FastTTL)
}

// lockWithETag pairs a decoded lock record with the ETag of the S3 object
// that was read, so that callers can use PutIfMatch for atomic updates.
type lockWithETag struct {
	rec  *LockRecord
	etag string // "" means the object was absent
}

// Lock manages leader election via a single S3 object.
type Lock struct {
	store         object.Store
	nodeID        string
	advertiseAddr string
	// conditional is non-nil when the store supports atomic conditional writes.
	conditional object.ConditionalStore
	// heartbeat is recorded in every lock this node writes as leader.
	heartbeat time.Duration
}

// SetHeartbeatInterval sets the heartbeat interval this node's lock records
// carry (LockRecord.HeartbeatNano).
func (l *Lock) SetHeartbeatInterval(d time.Duration) { l.heartbeat = d }

// NewLock creates a Lock.
// advertiseAddr is the address followers use to reach this node's peer stream.
func NewLock(store object.Store, nodeID, advertiseAddr string) *Lock {
	l := &Lock{
		store:         store,
		nodeID:        nodeID,
		advertiseAddr: advertiseAddr,
	}
	if cs, ok := store.(object.ConditionalStore); ok {
		l.conditional = cs
	}
	return l
}

// TryAcquire attempts to acquire the leader lock at startup.
//
// It writes only if the lock is absent or already owned by this node.
// If another node holds the lock, it returns (existing, false, nil) so the
// caller can become a follower of that node.
//
// floorTerm ensures the new term is always strictly greater than any
// previously observed term, preventing term regression after restart.
// fence is written into the lock so candidates can use it as the election
// fence (see TakeOver).
func (l *Lock) TryAcquire(ctx context.Context, floorTerm uint64, fence Fence) (*LockRecord, bool, error) {
	cur, err := l.readWithETag(ctx)
	if err != nil {
		return nil, false, err
	}

	// Another node holds the lock — become a follower.
	if cur.rec != nil && cur.rec.NodeID != l.nodeID {
		return cur.rec, false, nil
	}

	newTerm := floorTerm + 1
	if cur.rec != nil && cur.rec.Term >= newTerm {
		newTerm = cur.rec.Term + 1
	}

	return l.writeAtomic(ctx, newTerm, fence, cur)
}

// TakeOver forcefully attempts to acquire the lock, overwriting any existing
// owner. Called by a follower after it has determined the leader is
// unreachable.  Uses an atomic conditional PUT to resolve races between
// concurrent candidates: only the node that observed a specific ETag can
// overwrite it.
//
// If, by the time TakeOver reads the lock, a different node already holds a
// term higher than floorTerm, that node won a concurrent TakeOver race.
// Back off and return (winner, false) so the caller can follow the new leader.
//
// candidate is the caller's own committed state. If the current lock's fence
// blocks it, this node is behind the departing leader and must not take over
// — it would either discard those entries or be unable to serve reads that
// clients already received.
//
// allow, if not nil, decides whether the current holder's lock may be taken
// (see the leader-liveness rules in the caller). It is evaluated on the very
// record whose ETag the conditional write is based on, so the holder cannot
// renew between the check and the takeover.
func (l *Lock) TakeOver(ctx context.Context, floorTerm uint64, candidate Fence, allow func(*LockRecord) bool) (*LockRecord, bool, error) {
	cur, err := l.readWithETag(ctx)
	if err != nil {
		return nil, false, err
	}

	if cur.rec != nil && cur.rec.NodeID != l.nodeID {
		if allow != nil && !allow(cur.rec) {
			return cur.rec, false, nil
		}
		// Another node already took over at a higher term: back off.
		if cur.rec.Term > floorTerm {
			return cur.rec, false, nil
		}
		// Current leader has committed entries we haven't applied yet: back off
		// to prevent promoting a node that is missing data.
		if cur.rec.Blocks(candidate) {
			return cur.rec, false, nil
		}
	}

	newTerm := floorTerm + 1
	if cur.rec != nil && cur.rec.Term >= newTerm {
		newTerm = cur.rec.Term + 1
	}

	return l.writeAtomic(ctx, newTerm, candidate, cur)
}

// ErrNotOwner is returned by Relinquish when the lock no longer belongs to
// the caller at the given term.
var ErrNotOwner = errors.New("election: lock held by another leader")

// ErrBehindFence is returned when a lock write would lower the fence the
// lock already records, which only a node missing acknowledged writes
// attempts (#484).
var ErrBehindFence = errors.New("election: candidate is behind the fence recorded in the lock")

// Relinquish marks the lock as released by a leader that has stopped serving:
// LastSeenNano is cleared, so no candidate waits out the liveness TTL, while
// the fence keeps fencing out candidates that are behind. It writes only if
// the caller still owns the lock at term, conditionally on the ETag it read,
// and otherwise returns ErrNotOwner without touching a newer leader's lock.
func (l *Lock) Relinquish(ctx context.Context, term uint64, fence Fence) error {
	cur, err := l.readWithETag(ctx)
	if err != nil {
		return err
	}
	if cur.rec == nil || cur.rec.NodeID != l.nodeID || cur.rec.Term != term {
		return ErrNotOwner
	}
	rec := *cur.rec
	rec.LastSeenNano, rec.RenewedNano, rec.ValidUntilNano = 0, 0, 0
	if fence.Rev > rec.CommittedRev {
		rec.CommittedRev = fence.Rev
	}
	if fence.Term > rec.CommittedTerm || (fence.Term == rec.CommittedTerm && fence.Seq > rec.CommittedSeq) {
		rec.CommittedSeq, rec.CommittedTerm = fence.Seq, fence.Term
	}
	if l.conditional == nil || cur.etag == "" {
		return l.write(ctx, &rec)
	}
	b, err := json.Marshal(&rec)
	if err != nil {
		return err
	}
	if err := l.conditional.PutIfMatch(ctx, LockKey, bytes.NewReader(b), cur.etag); err != nil {
		if errors.Is(err, object.ErrPreconditionFailed) {
			return ErrNotOwner
		}
		return fmt.Errorf("election: relinquish lock: %w", err)
	}
	return nil
}

// Release deletes the lock. Safe to call if the lock is not held.
func (l *Lock) Release(ctx context.Context) error {
	return l.store.Delete(ctx, LockKey)
}

// Read returns the current lock record, or nil if none exists.
func (l *Lock) Read(ctx context.Context) (*LockRecord, error) {
	cur, err := l.readWithETag(ctx)
	if err != nil {
		return nil, err
	}
	return cur.rec, nil
}

// ReadETag returns the current lock record together with the S3 ETag of the
// object.  The ETag can be passed to TouchIfMatch to make the subsequent
// liveness touch conditional, closing the Read→Touch race.
// Returns ("", nil, nil) if the lock object is absent.
func (l *Lock) ReadETag(ctx context.Context) (*LockRecord, string, error) {
	cur, err := l.readWithETag(ctx)
	if err != nil {
		return nil, "", err
	}
	return cur.rec, cur.etag, nil
}

// readWithETag reads the lock and returns it together with its ETag.
func (l *Lock) readWithETag(ctx context.Context) (*lockWithETag, error) {
	if l.conditional != nil {
		res, err := l.conditional.GetETag(ctx, LockKey)
		if err == object.ErrNotFound {
			return &lockWithETag{}, nil
		}
		if err != nil {
			return nil, fmt.Errorf("election: read lock: %w", err)
		}
		defer res.Body.Close()
		var rec LockRecord
		if err := json.NewDecoder(res.Body).Decode(&rec); err != nil {
			return nil, fmt.Errorf("election: decode lock: %w", err)
		}
		return &lockWithETag{rec: &rec, etag: res.ETag}, nil
	}
	// Fallback: store doesn't support conditional ops.
	rc, err := l.store.Get(ctx, LockKey)
	if err == object.ErrNotFound {
		return &lockWithETag{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("election: read lock: %w", err)
	}
	defer rc.Close()
	var rec LockRecord
	if err := json.NewDecoder(rc).Decode(&rec); err != nil {
		return nil, fmt.Errorf("election: decode lock: %w", err)
	}
	return &lockWithETag{rec: &rec}, nil
}

// writeAtomic writes a new lock record for this node using a conditional PUT
// when possible.  If the store doesn't support conditional writes, it falls
// back to the old optimistic read-back approach.
//
// Stamps the record as renewed now, in fast mode, so that a freshly elected
// leader is immediately visible as alive to any follower checking liveness.
func (l *Lock) writeAtomic(ctx context.Context, newTerm uint64, fence Fence, observed *lockWithETag) (*LockRecord, bool, error) {
	// The fence only guarantees that a leader holds every acknowledged write
	// (docs/design/fast-takeover.md) while no lock write lowers it. TakeOver
	// checks this before it calls us, but only for a lock another node holds:
	// a node reclaiming its own lock after losing local state would otherwise
	// install a fence below what it had already acknowledged, and the
	// followers that still hold those writes would discard their logs to
	// follow it (#484).
	if observed.rec != nil && observed.rec.Blocks(fence) {
		return observed.rec, false, ErrBehindFence
	}

	rec := &LockRecord{
		NodeID:        l.nodeID,
		Term:          newTerm,
		LeaderAddr:    l.advertiseAddr,
		CommittedRev:  fence.Rev,
		CommittedSeq:  fence.Seq,
		CommittedTerm: fence.Term,
		HeartbeatNano: int64(l.heartbeat),
	}
	rec.stamp(time.Now(), FastTTL)
	b, err := json.Marshal(rec)
	if err != nil {
		return nil, false, err
	}

	if l.conditional != nil {
		var putErr error
		if observed.rec == nil {
			// Lock is absent: use If-None-Match: * — only one writer can win.
			putErr = l.conditional.PutIfAbsent(ctx, LockKey, bytes.NewReader(b))
		} else {
			// Lock exists: use If-Match: <etag> — only wins if nobody else
			// wrote between our Read and our Put.
			putErr = l.conditional.PutIfMatch(ctx, LockKey, bytes.NewReader(b), observed.etag)
		}
		if putErr == nil {
			return rec, true, nil
		}
		if errors.Is(putErr, object.ErrPreconditionFailed) {
			// Someone else won the race — re-read to find out who.
			winner, err := l.Read(ctx)
			if err != nil {
				return nil, false, err
			}
			return winner, false, nil
		}
		return nil, false, fmt.Errorf("election: conditional write: %w", putErr)
	}

	// Fallback: unconditional write + read-back (old behaviour).
	if err := l.store.Put(ctx, LockKey, bytes.NewReader(b)); err != nil {
		return nil, false, fmt.Errorf("election: write lock: %w", err)
	}
	time.Sleep(100 * time.Millisecond)
	verify, err := l.Read(ctx)
	if err != nil {
		return nil, false, err
	}
	if verify == nil || verify.NodeID != l.nodeID || verify.Term != newTerm {
		return verify, false, nil
	}
	return rec, true, nil
}

func (l *Lock) write(ctx context.Context, rec *LockRecord) error {
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if err := l.store.Put(ctx, LockKey, bytes.NewReader(b)); err != nil {
		return fmt.Errorf("election: write lock: %w", err)
	}
	return nil
}

// Renew rewrites the lock of the leader holding term, recording a renewal
// that started at start and stays valid for ttl, fence as the election fence,
// whether object storage holds every write it acknowledged, and the followers
// in sync with it. The write is conditional on etag, the ETag of the caller's
// preceding read, so that it fails with object.ErrPreconditionFailed
// (returned unwrapped) if another node wrote the lock in between. Without
// conditional writes (etag == "" or no ConditionalStore) it is unconditional.
func (l *Lock) Renew(ctx context.Context, term uint64, leaderAddr, etag string, fence Fence, objectStoreComplete bool, inSync []string, start time.Time, ttl time.Duration) error {
	rec := &LockRecord{
		NodeID:              l.nodeID,
		Term:                term,
		LeaderAddr:          leaderAddr,
		CommittedRev:        fence.Rev,
		CommittedSeq:        fence.Seq,
		CommittedTerm:       fence.Term,
		ObjectStoreComplete: objectStoreComplete,
		InSync:              inSync,
		HeartbeatNano:       int64(l.heartbeat),
	}
	rec.stamp(start, ttl)
	if l.conditional == nil || etag == "" {
		return l.write(ctx, rec)
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return l.conditional.PutIfMatch(ctx, LockKey, bytes.NewReader(b), etag)
}
