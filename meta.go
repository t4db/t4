package t4

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/t4db/t4/internal/peer"
	istore "github.com/t4db/t4/internal/store"
	"github.com/t4db/t4/internal/testhook"
	"github.com/t4db/t4/internal/wal"
)

// The meta keyspace holds unversioned node metadata next to the revisioned
// key-value data: a meta write has no history, produces no watch event, and
// does not advance the revision. It is replicated through the WAL like any
// other write and survives checkpoints, restores, and branches.
//
// Meta writes require WAL format 3, which older binaries refuse to read. Only
// databases created by a release that supports them have the meta keyspace
// enabled (see initMetaAtGenesis); in older databases meta writes fail with
// ErrMetaDisabled.

// metaFormatKey marks a database whose WAL may contain meta ops. It is the
// first entry of such a database and is reserved: user writes to it are
// rejected.
const metaFormatKey = "\x00t4/format"

// MetaKV is one entry of the meta keyspace.
type MetaKV struct {
	Key   string
	Value []byte
}

// MetaPut sets key to value in the meta keyspace. It returns ErrMetaDisabled
// until the database has been upgraded to support meta writes.
func (n *Node) MetaPut(ctx context.Context, key string, value []byte) error {
	if err := validateMetaKey(key); err != nil {
		return err
	}
	return n.writeMeta(ctx, wal.OpMetaPut, key, value)
}

// MetaDelete removes key from the meta keyspace. Deleting a missing key is not
// an error. It returns ErrMetaDisabled until the database has been upgraded to
// support meta writes.
func (n *Node) MetaDelete(ctx context.Context, key string) error {
	if err := validateMetaKey(key); err != nil {
		return err
	}
	return n.writeMeta(ctx, wal.OpMetaDelete, key, nil)
}

// MetaEnabled reports whether this database accepts meta keyspace writes.
func (n *Node) MetaEnabled() (bool, error) {
	on, _, err := n.metaMode()
	return on, err
}

// MetaEnabledSync is MetaEnabled for a node about to write, or to read with
// linearizability. A node that has applied no entry cannot tell the mode
// locally, since the format marker is a meta database's first entry: a
// follower then catches up with its leader first. Otherwise it would take the
// database for a legacy one and forward lease and auth state as data keys.
func (n *Node) MetaEnabledSync(ctx context.Context) (bool, error) {
	on, known, err := n.metaMode()
	if err != nil || known {
		return on, err
	}
	if err := n.syncAppliedWithLeader(ctx); err != nil {
		if isUnknownForwardOp(err) {
			// The leader predates the meta keyspace (a rolling upgrade
			// from v1.1), and such a leader only runs legacy databases.
			n.metaModeCache.Store(metaModeOff)
			return false, nil
		}
		return false, err
	}
	on, _, err = n.metaMode()
	return on, err
}

// isUnknownForwardOp reports whether err is a leader rejecting a forward op it
// does not know, as leaders before the meta keyspace reject its ops.
func isUnknownForwardOp(err error) bool {
	return err != nil && strings.Contains(err.Error(), "unknown forward op")
}

// Values of Node.metaModeCache.
const (
	metaModeUnknown int32 = iota
	metaModeOn
	metaModeOff
)

// metaMode reports whether the meta keyspace is enabled, and whether that is
// known. The format marker is a meta database's first entry and the mode never
// changes, so a node that has applied any entry knows it for good; one that
// has applied none does not, and answers off.
func (n *Node) metaMode() (on, known bool, err error) {
	if n.closed.Load() {
		return false, false, ErrClosed
	}
	switch n.metaModeCache.Load() {
	case metaModeOn:
		return true, true, nil
	case metaModeOff:
		return false, true, nil
	}
	db := n.db.Load()
	// Sequence first: if an entry was applied by then, the marker check below
	// sees the first entry.
	seq := db.LastSequence()
	on, err = db.MetaHas(metaFormatKey)
	switch {
	case err != nil:
		return false, false, err
	case on:
		n.metaModeCache.Store(metaModeOn)
		return true, true, nil
	case seq > 0:
		n.metaModeCache.Store(metaModeOff)
		return false, true, nil
	}
	return false, false, nil
}

// initMetaAtGenesis enables the meta keyspace in a database that has no WAL
// entries yet, so that every database created by this release uses it from
// its first write. Databases created by earlier releases keep their format:
// their lease and auth state stays in revisioned keys, and older releases can
// still open them. The format marker is written with writes paused, so it is
// the database's first entry.
//
// It runs in Open on a leader or single node, with the commit loop started
// and before the node serves writes, so a database's mode is fixed before its
// first write. A leader promoted later on an empty store (its predecessor
// never wrote) keeps the legacy format instead.
func (n *Node) initMetaAtGenesis(ctx context.Context) (err error) {
	if testhook.LegacyNewDatabases.Load() {
		return nil
	}
	if hook := testhook.BeforeMetaGenesis.Load(); hook != nil {
		(*hook)()
	}
	// Held exclusively until the marker is acknowledged: with waitQueued this
	// drains writes already in flight, so LastSequence covers every queued
	// entry, and keeps later writes behind the marker. stepDown and shutdown
	// wait for it as for any write, which holds fenceMu.RLock until
	// acknowledged.
	n.fenceMu.Lock()
	defer n.fenceMu.Unlock()
	n.waitQueued()
	if n.closed.Load() {
		return ErrClosed
	}
	if n.db.Load().LastSequence() != 0 {
		// A write forwarded by a follower got in first: the database keeps
		// the legacy format, which followers on earlier releases can read.
		if n.peerSrv != nil {
			if metaOn, err := n.db.Load().MetaHas(metaFormatKey); err == nil && !metaOn {
				n.peerSrv.SetMinFollowerWALFormat(0)
			}
		}
		return nil
	}

	start := time.Now()
	n.mu.Lock()
	if n.closed.Load() {
		n.mu.Unlock()
		return ErrClosed
	}
	e, _, _, _, _, metaToken, err := n.prepareTxn(TxnRequest{Success: []TxnOp{
		{Type: TxnMetaPut, Key: metaFormatKey, Value: []byte(strconv.Itoa(wal.WALFormatVersion))},
	}}, true)
	if err != nil {
		n.mu.Unlock()
		return fmt.Errorf("t4: enable meta keyspace: %w", err)
	}
	wr := newWriteReq(ctx, e)
	wr.metaToken = metaToken
	n.enqueue(wr)
	n.mu.Unlock()
	if _, err := n.await(ctx, wr, "txn", start, "", e.Revision); err != nil {
		return fmt.Errorf("t4: enable meta keyspace: %w", err)
	}
	n.log.Infof("t4: new database created with the meta keyspace (WAL format %d)", wal.WALFormatVersion)
	return nil
}

func validateMetaKey(key string) error {
	if key == "" {
		return errors.New("t4: meta key must not be empty")
	}
	if key == metaFormatKey {
		return fmt.Errorf("t4: meta key %q is reserved", key)
	}
	return nil
}

func (n *Node) writeMeta(ctx context.Context, op wal.Op, key string, value []byte) (err error) {
	ctx, span := n.tracer.Start(ctx, "t4."+opLabel(op))
	defer func() { endSpan(span, err) }()

	if n.closed.Load() {
		return ErrClosed
	}
	if n.loadRole() == roleFollower {
		fop := peer.ForwardMetaPut
		if op == wal.OpMetaDelete {
			fop = peer.ForwardMetaDelete
		}
		resp, err := n.forwardWrite(ctx, &peer.ForwardRequest{Op: fop, Key: peer.WireKey(key), Value: value})
		if err != nil {
			return err
		}
		return decodeErr(resp.ErrCode, resp.ErrMsg)
	}
	n.fenceMu.RLock()
	defer n.fenceMu.RUnlock()
	if err := n.checkLease(); err != nil {
		return err
	}
	start := time.Now()
	n.mu.Lock()
	if n.closed.Load() {
		n.mu.Unlock()
		return ErrClosed
	}
	// A write enters the queue only for a caller still waiting: once queued
	// it holds a revision and is committed whatever the caller does.
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return err
	}
	if err := n.requireMetaLocked(); err != nil {
		n.mu.Unlock()
		return err
	}
	// Like Compact, a meta entry carries the last assigned revision without
	// consuming a new one.
	e := wal.Entry{Revision: n.nextRev, Term: n.term, Op: op, Key: key, Value: value}
	metaToken, err := n.trackPendingMetaLocked(&e)
	if err != nil {
		n.mu.Unlock()
		return err
	}
	req := newWriteReq(ctx, e)
	req.metaToken = metaToken
	n.enqueue(req)
	n.mu.Unlock()
	_, err = n.await(ctx, req, opLabel(op), start, "", e.Revision)
	return err
}

// requireMetaLocked returns ErrMetaDisabled unless meta writes are enabled.
// Must be called under n.mu on the leader.
func (n *Node) requireMetaLocked() error {
	ok, err := n.metaExistsLocked(metaFormatKey)
	if err != nil {
		return err
	}
	if !ok {
		return ErrMetaDisabled
	}
	return nil
}

// metaExistsLocked reports whether key exists in the meta keyspace, including
// in-flight writes not yet applied. Must be called under n.mu on the leader.
func (n *Node) metaExistsLocked(key string) (bool, error) {
	exists, _, err := n.metaExistsObservedLocked(key)
	return exists, err
}

// metaExistsObservedLocked is metaExistsLocked that also returns the token of
// the in-flight write it answered from, or 0 if it answered from committed
// state. An answer from an in-flight write holds only if that write commits.
func (n *Node) metaExistsObservedLocked(key string) (exists bool, token uint64, err error) {
	if p, ok := n.pendingMeta[key]; ok {
		return !p.deleted, p.token, nil
	}
	exists, err = n.db.Load().MetaHas(key)
	return exists, 0, err
}

// trackPendingMetaLocked records e's meta ops in pendingMeta under a fresh
// token and returns it, or 0 when e has no meta ops. Must be called under n.mu.
func (n *Node) trackPendingMetaLocked(e *wal.Entry) (uint64, error) {
	// Most transactions hold only data ops; don't decode them to find out.
	if !e.HasMetaOps() {
		return 0, nil
	}
	var ops []wal.TxnSubOp
	switch {
	case e.Op.IsMeta():
		ops = []wal.TxnSubOp{{Op: e.Op, Key: e.Key}}
	case e.Op == wal.OpTxn:
		all, err := wal.DecodeTxnOps(e.Value)
		if err != nil {
			return 0, err
		}
		ops = all
	}
	var token uint64
	for _, op := range ops {
		if !op.Op.IsMeta() {
			continue
		}
		if token == 0 {
			n.metaTokenSeq++
			token = n.metaTokenSeq
		}
		n.pendingMeta[op.Key] = pendingMeta{token: token, deleted: op.Op == wal.OpMetaDelete}
	}
	return token, nil
}

// clearPendingMetaLocked drops key's pendingMeta entry if token still owns it;
// a newer in-flight write to the same key keeps its entry. Must be called
// under n.mu.
func (n *Node) clearPendingMetaLocked(key string, token uint64) {
	if p, ok := n.pendingMeta[key]; ok && p.token == token {
		delete(n.pendingMeta, key)
	}
}

// MetaGet returns the value of key in the meta keyspace from local state; ok
// is false when the key does not exist. On a follower the result may lag the
// leader; use LinearizableMetaGet for an up-to-date read.
func (n *Node) MetaGet(key string) (value []byte, ok bool, err error) {
	if n.closed.Load() {
		return nil, false, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return nil, false, ErrClosed
	}
	if key == metaFormatKey {
		return nil, false, nil // reserved: internal state, not user data
	}
	return n.db.Load().MetaGet(key)
}

// MetaList returns the meta keyspace entries whose key starts with prefix,
// sorted by key, from local state.
func (n *Node) MetaList(prefix string) ([]MetaKV, error) {
	if n.closed.Load() {
		return nil, ErrClosed
	}
	n.readMu.RLock()
	defer n.readMu.RUnlock()
	if n.closed.Load() {
		return nil, ErrClosed
	}
	kvs, err := n.db.Load().MetaList(prefix)
	if err != nil {
		return nil, err
	}
	out := make([]MetaKV, 0, len(kvs))
	for _, kv := range kvs {
		if kv.Key == metaFormatKey {
			continue // reserved: internal state, not user data
		}
		out = append(out, MetaKV(kv))
	}
	return out, nil
}

// LinearizableMetaGet is MetaGet with linearizability guaranteed: on a
// follower it first catches up with every write the leader has applied.
func (n *Node) LinearizableMetaGet(ctx context.Context, key string) ([]byte, bool, error) {
	ctx, span := n.tracer.Start(ctx, "t4.meta_get")
	defer span.End()
	if err := n.syncAppliedWithLeader(ctx); err != nil {
		span.RecordError(err)
		return nil, false, err
	}
	return n.MetaGet(key)
}

// LinearizableMetaList is MetaList with linearizability guaranteed.
func (n *Node) LinearizableMetaList(ctx context.Context, prefix string) ([]MetaKV, error) {
	ctx, span := n.tracer.Start(ctx, "t4.meta_list")
	defer span.End()
	if err := n.syncAppliedWithLeader(ctx); err != nil {
		span.RecordError(err)
		return nil, err
	}
	return n.MetaList(prefix)
}

// syncAppliedWithLeader is the ReadIndex step for reads that must observe
// entries taking no revision: meta writes, and compactions for reads at a
// past revision. syncWithLeader's revision wait would not observe them; this
// waits for the leader's applied WAL sequence instead.
func (n *Node) syncAppliedWithLeader(ctx context.Context) error {
	if n.raft != nil {
		return n.raftRead(ctx)
	}
	cli, err := n.readIndexClient()
	if cli == nil || err != nil {
		return err
	}
	resp, err := cli.ForwardWrite(ctx, &peer.ForwardRequest{Op: peer.ForwardGetSequence})
	if err != nil {
		if isLeaderUnavailable(err) {
			return ErrNoLeader
		}
		return fmt.Errorf("t4: read sync: %w", err)
	}
	if err := n.waitForSequence(ctx, resp.Revision); err != nil {
		return fmt.Errorf("t4: read sync: wait for local sequence %d: %w", resp.Revision, err)
	}
	return nil
}

func (n *Node) waitForSequence(ctx context.Context, seq int64) error {
	return n.waitForStore(ctx, func(db *istore.Store) error { return db.WaitForSequence(ctx, seq) })
}
