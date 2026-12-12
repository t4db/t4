package etcd

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/t4db/t4"
	"github.com/t4db/t4/etcd/auth"
)

// Range implements KVServer.Range (Get / List).
func (s *Server) Range(ctx context.Context, r *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	// A read at HEAD is pinned to the revision current when it starts, and
	// reports that revision. Reading HEAD and then CurrentRevision would let
	// a write land in between, and a client that watches from the reported
	// revision onwards would never see it. Compaction can pass the pinned
	// revision before the read gets to it; resolving HEAD again then finds a
	// revision it has not passed.
	for {
		resp, err := s.rangeOnce(ctx, r)
		if r.Revision == 0 && errors.Is(err, rpctypes.ErrGRPCCompacted) {
			continue
		}
		return resp, err
	}
}

func (s *Server) rangeOnce(ctx context.Context, r *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	key := string(r.Key)
	rangeEnd := string(r.RangeEnd)
	readRev := fromEtcdRevision(r.Revision, s.revBase())
	// Like etcd, the header reports the current revision even for a read at
	// an older one; clients that asked for a revision already know it.
	header := s.header

	// A read is linearizable when the client requests it AND the server is not
	// configured to force serializable reads.
	linearizable := !r.Serializable && s.node.ReadConsistency() != t4.ReadConsistencySerializable

	if r.Revision == 0 {
		headRev := s.node.CurrentRevision()
		if linearizable {
			rev, err := s.node.LinearizableRevision(ctx)
			if err != nil {
				return nil, kvError(err)
			}
			headRev = rev
			// The sync is done; the pinned read itself can be local.
			linearizable = false
		}
		header = func() *etcdserverpb.ResponseHeader { return s.headerAt(headRev) }
		if headRev == 0 {
			// Nothing has been written yet, and pinning to revision 0 would
			// read HEAD.
			return &etcdserverpb.RangeResponse{Header: header()}, nil
		}
		readRev = headRev
	}

	if r.Revision > 0 {
		if compactRev := s.node.CompactRevision(); compactRev > 0 && readRev < compactRev {
			return nil, rpctypes.ErrGRPCCompacted
		}
		if readRev == 0 {
			// Only on an older store's clock, where wire revision 1 is the
			// empty store before any write and maps to 0, which reads HEAD.
			return &etcdserverpb.RangeResponse{Header: header()}, nil
		}
	}

	if needsFullRead(r) && !r.CountOnly {
		return s.fullRange(ctx, r)
	}

	// Single-key lookup.
	if rangeEnd == "" {
		if isInternalKey(key) {
			return &etcdserverpb.RangeResponse{Header: header()}, nil
		}
		if r.CountOnly {
			exists, err := s.rangeExists(ctx, linearizable, key, readAt(readRev)...)
			if err != nil {
				return nil, kvError(err)
			}
			count := int64(0)
			if exists {
				count = 1
			}
			return &etcdserverpb.RangeResponse{Header: header(), Count: count}, nil
		}
		kv, err := s.rangeGet(ctx, linearizable, key, readAt(readRev)...)
		if err != nil {
			return nil, kvError(err)
		}
		resp := &etcdserverpb.RangeResponse{Header: header()}
		if kv != nil {
			resp.Kvs = []*mvccpb.KeyValue{kvToProtoForRange(kv, r, s.revBase())}
			resp.Count = 1
		}
		return resp, nil
	}

	// Range / prefix scan. When the range is prefix-shaped it is served by an
	// index seek scoped to [key, rangeEnd); otherwise fall back to listing the
	// whole keyspace and filtering with matchRange.
	if scanPrefix, ok := rangeScan(key, rangeEnd); ok {
		// FromKey pins the scan to the continuation point, so Count is the
		// number of keys remaining in the range — which is what Count and
		// More must report, and what apiserver surfaces as
		// RemainingItemCount.
		seek := []t4.ReadOption{t4.WithRevision(readRev), t4.WithFromKey(key)}

		if r.CountOnly {
			count, err := s.rangeCount(ctx, linearizable, scanPrefix, seek...)
			if err != nil {
				return nil, kvError(err)
			}
			return &etcdserverpb.RangeResponse{Header: header(), Count: count}, nil
		}

		// An unlimited read already materializes the whole range, so its
		// count comes from the result rather than a second scan.
		var total int64
		if r.Limit > 0 {
			count, err := s.rangeCount(ctx, linearizable, scanPrefix, seek...)
			if err != nil {
				return nil, kvError(err)
			}
			total = count
		}

		listOpts := append(seek, t4.WithLimit(r.Limit))
		if r.KeysOnly {
			// Served from the key index without loading values.
			listOpts = append(listOpts, t4.WithKeysOnly())
		}
		all, err := s.rangeList(ctx, linearizable, scanPrefix, listOpts...)
		if err != nil {
			return nil, kvError(err)
		}
		batch := newRangeBatch(all, s.revBase())
		kvs := make([]*mvccpb.KeyValue, 0, len(all))
		for _, kv := range all {
			kvs = append(kvs, batch.rangeKV(kv, r))
		}
		if r.Limit <= 0 {
			total = int64(len(kvs))
		}
		return &etcdserverpb.RangeResponse{
			Header: header(),
			Kvs:    kvs,
			Count:  total,
			More:   r.Limit > 0 && total > r.Limit,
		}, nil
	}

	fullOpts := readAt(readRev)
	if r.CountOnly || r.KeysOnly {
		// No values are returned, so skip loading them.
		fullOpts = append(fullOpts, t4.WithKeysOnly())
	}
	all, err := s.rangeList(ctx, linearizable, "", fullOpts...)
	if err != nil {
		return nil, kvError(err)
	}

	if r.CountOnly {
		var count int64
		for _, kv := range all {
			if matchRange(kv, key, rangeEnd) {
				count++
			}
		}
		return &etcdserverpb.RangeResponse{Header: header(), Count: count}, nil
	}

	total := int64(0)
	var matched []*t4.KeyValue
	for _, kv := range all {
		if !matchRange(kv, key, rangeEnd) {
			continue
		}
		total++
		if r.Limit > 0 && int64(len(matched)) >= r.Limit {
			continue
		}
		matched = append(matched, kv)
	}
	var kvs []*mvccpb.KeyValue
	if len(matched) > 0 {
		batch := newRangeBatch(matched, s.revBase())
		kvs = make([]*mvccpb.KeyValue, 0, len(matched))
		for _, kv := range matched {
			kvs = append(kvs, batch.rangeKV(kv, r))
		}
	}

	return &etcdserverpb.RangeResponse{
		Header: header(),
		Kvs:    kvs,
		Count:  total,
		More:   r.Limit > 0 && total > r.Limit,
	}, nil
}

// Put implements KVServer.Put.
func (s *Server) Put(ctx context.Context, r *etcdserverpb.PutRequest) (*etcdserverpb.PutResponse, error) {
	key := string(r.Key)
	if err := validateUserKey(key); err != nil {
		return nil, err
	}
	if r.Lease != 0 {
		if _, err := s.getLease(ctx, r.Lease, true); err != nil {
			return nil, err
		}
		if err := s.checkLeaseKeys(ctx, r.Lease, auth.WRITE); err != nil {
			return nil, err
		}
	}
	resp := &etcdserverpb.PutResponse{}

	if r.PrevKv {
		prev, err := s.node.Get(key)
		if err != nil {
			return nil, err
		}
		if prev != nil {
			resp.PrevKv = kvToProto(prev, s.revBase())
		}
	}

	commitRev, err := s.putKey(ctx, key, r.Value, r.Lease)
	if err != nil {
		return nil, kvError(err)
	}
	resp.Header = s.headerAt(commitRev)
	return resp, nil
}

// putKey writes key, guarded on its lease still existing when the write
// commits: one revoked after the lease was checked must not get the key.
func (s *Server) putKey(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	guards, err := s.leaseGuards(ctx, lease)
	if err != nil {
		return 0, err
	}
	if len(guards) == 0 {
		return s.node.Put(ctx, key, value, lease)
	}
	resp, err := s.node.Txn(ctx, t4.TxnRequest{
		Guards:  guards,
		Success: []t4.TxnOp{{Type: t4.TxnPut, Key: key, Value: value, Lease: lease}},
	})
	if errors.Is(err, t4.ErrTxnGuard) {
		return 0, errLeaseNotFound
	}
	return resp.Revision, err
}

// DeleteRange implements KVServer.DeleteRange.
func (s *Server) DeleteRange(ctx context.Context, r *etcdserverpb.DeleteRangeRequest) (*etcdserverpb.DeleteRangeResponse, error) {
	key := string(r.Key)
	rangeEnd := string(r.RangeEnd)

	// Single-key delete.
	if rangeEnd == "" {
		if err := validateUserKey(key); err != nil {
			return nil, err
		}
		resp := &etcdserverpb.DeleteRangeResponse{}
		if r.PrevKv {
			prev, err := s.node.Get(key)
			if err != nil {
				return nil, err
			}
			if prev != nil {
				resp.PrevKvs = []*mvccpb.KeyValue{kvToProto(prev, s.revBase())}
			}
		}
		// A txn, not Node.Delete: when the key is absent only because a
		// write not yet committed deleted it, the txn answers once that
		// write commits, at a revision where the key is absent.
		txnResp, err := s.node.Txn(ctx, t4.TxnRequest{Success: []t4.TxnOp{{Type: t4.TxnDelete, Key: key}}})
		if err != nil {
			return nil, kvError(err)
		}
		resp.Header = s.headerAt(txnResp.Revision)
		if _, ok := txnResp.DeletedKeys[key]; ok {
			resp.Deleted = 1
		}
		return resp, nil
	}

	// Range / prefix delete: list all keys in range and delete them in atomic
	// Txn batches. This is O(1) WAL entries per batch instead of O(n), and each
	// batch commits at a single revision.
	// The listing is only read for key names — matchRange compares keys and
	// the ops carry nothing else — so the values stay in the store unless the
	// client asked for them back. Loading them would put the whole collection
	// in memory to delete it, which is how a namespace teardown or a CRD
	// deletion arrives.
	listOpts := []t4.ReadOption{}
	if !r.PrevKv {
		listOpts = append(listOpts, t4.WithKeysOnly())
	}

	var all []*t4.KeyValue
	var err error
	if scanPrefix, ok := rangeScan(key, rangeEnd); ok {
		all, err = s.node.List(scanPrefix, append(listOpts, t4.WithFromKey(key))...)
	} else {
		all, err = s.node.List("", listOpts...)
	}
	if err != nil {
		return nil, err
	}

	matched := all[:0]
	for _, kv := range all {
		if !matchRange(kv, key, rangeEnd) {
			continue
		}
		matched = append(matched, kv)
	}

	resp := &etcdserverpb.DeleteRangeResponse{Header: s.header()}
	if len(matched) == 0 {
		return resp, nil
	}

	// Node.Txn caps at 65535 ops per branch; chunk to stay below.
	const maxTxnOps = 65535
	var lastCommitRev int64
	for i := 0; i < len(matched); i += maxTxnOps {
		end := min(i+maxTxnOps, len(matched))
		chunk := matched[i:end]
		ops := make([]t4.TxnOp, len(chunk))
		for j, kv := range chunk {
			ops[j] = t4.TxnOp{Type: t4.TxnDelete, Key: kv.Key}
		}
		txnResp, err := s.node.Txn(ctx, t4.TxnRequest{Success: ops})
		if err != nil {
			return nil, kvError(err)
		}
		lastCommitRev = txnResp.Revision
		for _, kv := range chunk {
			if _, ok := txnResp.DeletedKeys[kv.Key]; !ok {
				continue
			}
			if r.PrevKv {
				resp.PrevKvs = append(resp.PrevKvs, kvToProto(kv, s.revBase()))
			}
			resp.Deleted++
		}
	}
	if lastCommitRev > 0 {
		resp.Header = s.headerAt(lastCommitRev)
	}
	return resp, nil
}

// Txn implements KVServer.Txn.
//
// All Compare conditions are evaluated atomically. Write ops (Put /
// DeleteRange) in the selected branch are applied as a single atomic revision.
// Range ops in the selected branch are executed non-atomically after the write
// commits (reads see the post-transaction state).
func (s *Server) Txn(ctx context.Context, r *etcdserverpb.TxnRequest) (*etcdserverpb.TxnResponse, error) {
	// Convert conditions.
	conds := make([]t4.TxnCondition, 0, len(r.Compare))
	for _, cmp := range r.Compare {
		cond, err := convertCompare(cmp, s.revBase())
		if err != nil {
			return nil, err
		}
		conds = append(conds, cond)
	}

	// Convert both branches to t4 ops (write ops only).
	successOps, err := convertWriteOps(r.Success, 0, s.revBase())
	if err != nil {
		return nil, kvError(err)
	}
	failureOps, err := convertWriteOps(r.Failure, 0, s.revBase())
	if err != nil {
		return nil, err
	}

	// Validate leases referenced by Put ops in both branches.  This mirrors
	// the check in standalone Put and prevents phantom lease IDs from being
	// committed even if the branch that contains them is never selected.
	if err := s.validateTxnOpLeases(ctx, r.Success); err != nil {
		return nil, err
	}
	if err := s.validateTxnOpLeases(ctx, r.Failure); err != nil {
		return nil, err
	}

	// The checks above are not atomic with the write: guard on the leases
	// still existing when it commits.
	leases := txnOpLeases(slices.Concat(successOps, failureOps))
	guards, err := s.leaseGuards(ctx, leases...)
	if err != nil {
		return nil, err
	}

	// Execute the atomic write portion.
	txnResp, err := s.node.Txn(ctx, t4.TxnRequest{
		Guards:     guards,
		Conditions: conds,
		Success:    successOps,
		Failure:    failureOps,
	})
	if errors.Is(err, t4.ErrTxnGuard) {
		return nil, errLeaseNotFound
	}
	if err != nil {
		return nil, err
	}

	selectedBranch := r.Failure
	if txnResp.Succeeded {
		selectedBranch = r.Success
	}
	responses, err := s.buildTxnResponses(ctx, selectedBranch, txnResp)
	if err != nil {
		return nil, err
	}

	return &etcdserverpb.TxnResponse{
		Header:    s.headerAt(txnResp.Revision),
		Succeeded: txnResp.Succeeded,
		Responses: responses,
	}, nil
}

// convertCompare converts a single etcd Compare into a t4 TxnCondition.
// compareRevision maps the etcd wire revision on the right-hand side of a
// ModRevision/CreateRevision compare onto the store's clock so the compare
// gives etcd's answer. On etcd's own clock (base 0) the two are the same. On
// an older store's (base 1, see toEtcdRevision) an absent key compares as 0 in
// both, and a present key's wire revision is its internal one plus 1, so wire
// revisions >= 2 map exactly. The others have no internal equivalent and need
// care: wire 1 lies between "absent" and the first real revision, and negative
// values lie below every key.
func compareRevision(wire int64, result t4.TxnCondResult, base int64) int64 {
	if base == 0 {
		return wire
	}
	switch {
	case wire >= 2:
		return wire - 1
	case wire == 0:
		return 0
	case wire < 0:
		return -1 // below every key, absent ones included
	}
	switch result {
	case t4.TxnCondLess:
		return 1 // "< 1" holds exactly for absent keys
	case t4.TxnCondGreater:
		return 0 // "> 1" holds exactly for present keys
	default:
		return -1 // no key equals 1
	}
}

func convertCompare(cmp *etcdserverpb.Compare, base int64) (t4.TxnCondition, error) {
	if err := validateUserKey(string(cmp.Key)); err != nil {
		return t4.TxnCondition{}, err
	}
	c := t4.TxnCondition{Key: string(cmp.Key)}

	switch cmp.Result {
	case etcdserverpb.Compare_EQUAL:
		c.Result = t4.TxnCondEqual
	case etcdserverpb.Compare_NOT_EQUAL:
		c.Result = t4.TxnCondNotEqual
	case etcdserverpb.Compare_GREATER:
		c.Result = t4.TxnCondGreater
	case etcdserverpb.Compare_LESS:
		c.Result = t4.TxnCondLess
	default:
		return t4.TxnCondition{}, status.Errorf(codes.Unimplemented, "unsupported compare result %v", cmp.Result)
	}

	switch cmp.Target {
	case etcdserverpb.Compare_MOD:
		c.Target = t4.TxnCondMod
		c.ModRevision = compareRevision(cmp.GetModRevision(), c.Result, base)
	case etcdserverpb.Compare_VERSION:
		c.Target = t4.TxnCondVersion
		c.Version = cmp.GetVersion()
	case etcdserverpb.Compare_CREATE:
		c.Target = t4.TxnCondCreate
		c.CreateRevision = compareRevision(cmp.GetCreateRevision(), c.Result, base)
	case etcdserverpb.Compare_VALUE:
		c.Target = t4.TxnCondValue
		c.Value = []byte(cmp.GetValue())
	case etcdserverpb.Compare_LEASE:
		c.Target = t4.TxnCondLease
		c.Lease = cmp.GetLease()
	default:
		return t4.TxnCondition{}, status.Errorf(codes.Unimplemented, "unsupported compare target %v", cmp.Target)
	}

	return c, nil
}

// convertWriteOps extracts the write ops (Put / DeleteRange / nested Txn)
// from a list of RequestOps and converts them to t4.TxnOps.  Range ops are
// skipped here and handled later by buildTxnResponses.
//
// depth counts enclosing transactions. The core refuses a transaction nested
// deeper than t4.MaxTxnDepth, but the check belongs here too: this function
// recurses over client input, and a request is bounded only by the message
// size, so thousands of near-empty nested ops would otherwise exhaust the
// stack before the core saw them.
func convertWriteOps(ops []*etcdserverpb.RequestOp, depth int, base int64) ([]t4.TxnOp, error) {
	if depth > t4.MaxTxnDepth {
		return nil, rpctypes.ErrGRPCTooManyOps
	}
	var result []t4.TxnOp
	for _, op := range ops {
		switch v := op.GetRequest().(type) {
		case *etcdserverpb.RequestOp_RequestPut:
			if err := validateUserKey(string(v.RequestPut.Key)); err != nil {
				return nil, err
			}
			result = append(result, t4.TxnOp{
				Type:  t4.TxnPut,
				Key:   string(v.RequestPut.Key),
				Value: v.RequestPut.Value,
				Lease: v.RequestPut.Lease,
			})
		case *etcdserverpb.RequestOp_RequestDeleteRange:
			key := string(v.RequestDeleteRange.Key)
			if err := validateUserKey(key); err != nil {
				return nil, err
			}
			rangeEnd := string(v.RequestDeleteRange.RangeEnd)
			if err := validateBranchDeleteRange(key, rangeEnd); err != nil {
				return nil, err
			}
			result = append(result, t4.TxnOp{Type: t4.TxnDelete, Key: key, RangeEnd: rangeEnd})
		case *etcdserverpb.RequestOp_RequestRange:
			// Range ops are read-only; handled separately in buildTxnResponses.
		case *etcdserverpb.RequestOp_RequestTxn:
			sub, err := convertTxn(v.RequestTxn, depth+1, base)
			if err != nil {
				return nil, err
			}
			result = append(result, t4.TxnOp{Type: t4.TxnNested, Txn: sub})
		}
	}
	return result, nil
}

// validateBranchDeleteRange refuses a range delete inside a transaction
// branch whose range could reach T4's own keys.
//
// A standalone DeleteRange filters those out as it lists, but a branch's
// range is resolved in the core, under the write lock, where the reserved
// prefixes are not a concept — so the range is checked here instead. Both
// reserved prefixes ("\x00t4/" and "\x00auth/") live in the NUL-prefixed
// region, and a range starting at or below it would sweep them in. Refusing
// is the loud answer; etcd has no such keys and would delete everything, so
// a client that really wants the whole keyspace gone should call DeleteRange
// on its own, which filters and commits in batches.
func validateBranchDeleteRange(key, rangeEnd string) error {
	if rangeEnd == "" {
		return nil // single-key delete
	}
	if key == "" || key[0] == 0 {
		return status.Error(codes.InvalidArgument,
			"a range delete in a transaction branch must start above the reserved \x00 prefix")
	}
	return nil
}

// convertTxn converts a nested TxnRequest. Its conditions are evaluated in
// the same atomic step as the enclosing transaction's; its leases are
// validated and guarded at the top level, so the returned request carries no
// Guards of its own.
func convertTxn(r *etcdserverpb.TxnRequest, depth int, base int64) (*t4.TxnRequest, error) {
	conds := make([]t4.TxnCondition, 0, len(r.Compare))
	for _, cmp := range r.Compare {
		cond, err := convertCompare(cmp, base)
		if err != nil {
			return nil, err
		}
		conds = append(conds, cond)
	}
	success, err := convertWriteOps(r.Success, depth, base)
	if err != nil {
		return nil, err
	}
	failure, err := convertWriteOps(r.Failure, depth, base)
	if err != nil {
		return nil, err
	}
	return &t4.TxnRequest{Conditions: conds, Success: success, Failure: failure}, nil
}

// buildTxnResponses builds the ResponseOp list for the selected transaction
// branch. Write ops get responses based on the committed state; Range ops are
// executed and their results included.
//
// commitRev pins the inner Put / DeleteRange response headers to the actual
// txn commit revision so callers (kube-apiserver) compute the new resource
// version from a value that matches the key's mod_revision.
func (s *Server) buildTxnResponses(ctx context.Context, ops []*etcdserverpb.RequestOp, txnResp t4.TxnResponse) ([]*etcdserverpb.ResponseOp, error) {
	commitRev, deletedKeys := txnResp.Revision, txnResp.DeletedKeys
	// Like etcd, the ops run in order against one snapshot: the state the
	// conditions were evaluated on. A txn that wrote committed at commitRev,
	// directly on top of that state, so the snapshot is commitRev-1 plus the
	// writes of the ops executed so far; a txn that wrote nothing reports
	// the snapshot's revision itself.
	snapRev := commitRev
	if len(deletedKeys) > 0 || branchHasPut(ops, txnResp.Nested) {
		snapRev = commitRev - 1
	}
	// written collects the keys written by the ops before the current one,
	// nested transactions included. A branch writes each key at most once
	// (t4 rejects duplicates), so a written key's state as of the current op
	// is its state at commitRev.
	var written []string
	hdr := s.headerAt(commitRev)
	// nested is consumed in order: t4 reports one result per nested op in the
	// branch it took, which is the order these ops are walked in.
	nested := txnResp.Nested

	var build func(ops []*etcdserverpb.RequestOp) ([]*etcdserverpb.ResponseOp, error)
	build = func(ops []*etcdserverpb.RequestOp) ([]*etcdserverpb.ResponseOp, error) {
		responses := make([]*etcdserverpb.ResponseOp, 0, len(ops))
		for _, op := range ops {
			switch v := op.GetRequest().(type) {
			case *etcdserverpb.RequestOp_RequestPut:
				written = append(written, string(v.RequestPut.Key))
				responses = append(responses, &etcdserverpb.ResponseOp{
					Response: &etcdserverpb.ResponseOp_ResponsePut{
						ResponsePut: &etcdserverpb.PutResponse{Header: hdr},
					},
				})
			case *etcdserverpb.RequestOp_RequestDeleteRange:
				removed := deletedInRange(deletedKeys,
					string(v.RequestDeleteRange.Key), string(v.RequestDeleteRange.RangeEnd))
				// Every key this op removed, so a read later in the branch
				// sees it gone rather than reading it from the snapshot the
				// conditions were evaluated on.
				written = append(written, removed...)
				deleted := int64(len(removed))
				responses = append(responses, &etcdserverpb.ResponseOp{
					Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{
						ResponseDeleteRange: &etcdserverpb.DeleteRangeResponse{Header: hdr, Deleted: deleted},
					},
				})
			case *etcdserverpb.RequestOp_RequestRange:
				resp, err := s.txnRange(ctx, v.RequestRange, snapRev, commitRev, written)
				if err != nil {
					return nil, err
				}
				responses = append(responses, &etcdserverpb.ResponseOp{
					Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: resp},
				})
			case *etcdserverpb.RequestOp_RequestTxn:
				if len(nested) == 0 {
					// The core reports a result for every nested op in the
					// branch it took, so running out means the two walks
					// disagree; answering with a guess would misreport
					// whether a compare-and-set won.
					return nil, fmt.Errorf("etcd: txn response is missing a nested result")
				}
				res := nested[0]
				nested = nested[1:]
				branch := v.RequestTxn.Failure
				if res.Succeeded {
					branch = v.RequestTxn.Success
				}
				outer := nested
				nested = res.Nested
				subResponses, err := build(branch)
				if err != nil {
					return nil, err
				}
				nested = outer
				responses = append(responses, &etcdserverpb.ResponseOp{
					Response: &etcdserverpb.ResponseOp_ResponseTxn{
						ResponseTxn: &etcdserverpb.TxnResponse{
							Header:    hdr,
							Succeeded: res.Succeeded,
							Responses: subResponses,
						},
					},
				})
			}
		}
		return responses, nil
	}
	return build(ops)
}

// deletedInRange names the keys the transaction removed within one delete
// op's range, in order. For a range delete the count is what the response's
// Deleted field reports, which a single-key lookup could not give.
func deletedInRange(deletedKeys map[string]struct{}, key, rangeEnd string) []string {
	if rangeEnd == "" {
		if _, ok := deletedKeys[key]; ok {
			return []string{key}
		}
		return nil
	}
	var names []string
	for k := range deletedKeys {
		if k >= key && (rangeEnd == "\x00" || k < rangeEnd) {
			names = append(names, k)
		}
	}
	slices.Sort(names)
	return names
}

// branchHasPut reports whether the branch the transaction actually took holds
// a put, descending only into the nested branches that ran. results mirrors
// the nested ops in order, as t4.TxnResponse.Nested does.
func branchHasPut(ops []*etcdserverpb.RequestOp, results []t4.TxnResult) bool {
	for _, op := range ops {
		switch v := op.GetRequest().(type) {
		case *etcdserverpb.RequestOp_RequestPut:
			return true
		case *etcdserverpb.RequestOp_RequestTxn:
			if len(results) == 0 {
				// Cannot tell which branch ran; assume it wrote, which keeps
				// a read in this transaction on the pre-write snapshot.
				return true
			}
			res := results[0]
			results = results[1:]
			branch := v.RequestTxn.Failure
			if res.Succeeded {
				branch = v.RequestTxn.Success
			}
			if branchHasPut(branch, res.Nested) {
				return true
			}
		}
	}
	return false
}

// txnRange serves a Range op inside a transaction: at snapRev, except that
// the keys in written (those the preceding ops wrote) are read at commitRev.
// A Range that names its own revision is served as asked.
func (s *Server) txnRange(ctx context.Context, r *etcdserverpb.RangeRequest, snapRev, commitRev int64, written []string) (*etcdserverpb.RangeResponse, error) {
	if r.Revision > 0 {
		return s.Range(ctx, r)
	}
	// The txn may have been forwarded to the leader and committed there;
	// this node's reads must include commitRev before they can serve it.
	if err := s.node.WaitForRevision(ctx, commitRev); err != nil {
		return nil, kvError(err)
	}
	key, rangeEnd := string(r.Key), string(r.RangeEnd)
	var touched []string
	for _, k := range written {
		if k == key || (rangeEnd != "" && matchRange(&t4.KeyValue{Key: k}, key, rangeEnd)) {
			touched = append(touched, k)
		}
	}

	snap := proto.Clone(r).(*etcdserverpb.RangeRequest)
	snap.Revision = toEtcdRevision(snapRev, s.revBase())
	if len(touched) == 0 {
		return s.Range(ctx, snap)
	}

	// Merge the snapshot with the touched keys' committed state, then apply
	// the sort, filters, Limit, CountOnly and KeysOnly to the merged result.
	clearFullReadOptions(snap)
	snap.CountOnly = false
	resp, err := s.Range(ctx, snap)
	if err != nil {
		return nil, err
	}
	isTouched := make(map[string]bool, len(touched))
	for _, k := range touched {
		isTouched[k] = true
	}
	kvs := resp.Kvs[:0]
	for _, kv := range resp.Kvs {
		if !isTouched[string(kv.Key)] {
			kvs = append(kvs, kv)
		}
	}
	for _, k := range touched {
		cur, err := s.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(k), Revision: toEtcdRevision(commitRev, s.revBase()), Serializable: r.Serializable})
		if err != nil {
			return nil, err
		}
		kvs = append(kvs, cur.Kvs...)
	}
	sort.Slice(kvs, func(i, j int) bool { return bytes.Compare(kvs[i].Key, kvs[j].Key) < 0 })
	sortKVs(kvs, r)

	resp.Count = int64(len(kvs))
	if r.CountOnly {
		resp.Kvs = nil
		return resp, nil
	}
	kvs = filterKVs(kvs, r)
	if r.Limit > 0 && int64(len(kvs)) > r.Limit {
		kvs, resp.More = kvs[:r.Limit], true
	}
	if r.KeysOnly {
		for _, kv := range kvs {
			applyKeysOnly(kv, r)
		}
	}
	resp.Kvs = kvs
	return resp, nil
}

// Compact implements KVServer.Compact.
func (s *Server) Compact(ctx context.Context, r *etcdserverpb.CompactionRequest) (*etcdserverpb.CompactionResponse, error) {
	if err := s.node.Compact(ctx, fromEtcdRevision(r.Revision, s.revBase())); err != nil {
		return nil, kvError(err)
	}
	return &etcdserverpb.CompactionResponse{Header: s.header()}, nil
}

// ── helpers ──────────────────────────────────────────────────────────────────

// rangeGet / rangeExists / rangeList / rangeCount dispatch to the linearizable
// or local variant of each read, removing the repeated if/else fork from Range.
// readAt returns the options for a read at internal revision rev: none for
// HEAD (rev 0), so the common current read doesn't allocate an option and
// can take the node's no-options path.
func readAt(rev int64) []t4.ReadOption {
	if rev == 0 {
		return nil
	}
	return []t4.ReadOption{t4.WithRevision(rev)}
}

func (s *Server) rangeGet(ctx context.Context, lin bool, key string, opts ...t4.ReadOption) (*t4.KeyValue, error) {
	if lin {
		return s.node.LinearizableGet(ctx, key, opts...)
	}
	return s.node.Get(key, opts...)
}

func (s *Server) rangeExists(ctx context.Context, lin bool, key string, opts ...t4.ReadOption) (bool, error) {
	if lin {
		return s.node.LinearizableExists(ctx, key, opts...)
	}
	return s.node.Exists(key, opts...)
}

func (s *Server) rangeList(ctx context.Context, lin bool, prefix string, opts ...t4.ReadOption) ([]*t4.KeyValue, error) {
	if lin {
		return s.node.LinearizableList(ctx, prefix, opts...)
	}
	return s.node.List(prefix, opts...)
}

func (s *Server) rangeCount(ctx context.Context, lin bool, prefix string, opts ...t4.ReadOption) (int64, error) {
	if lin {
		return s.node.LinearizableCount(ctx, prefix, opts...)
	}
	return s.node.Count(prefix, opts...)
}

func kvError(err error) error {
	switch {
	case errors.Is(err, t4.ErrNoLeader):
		return rpctypes.ErrGRPCNoLeader
	case errors.Is(err, t4.ErrClosed):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, t4.ErrTimeout):
		// Unavailable, which etcd clients do not send again for a write.
		return rpctypes.ErrGRPCTimeout
	case errors.Is(err, t4.ErrCompacted):
		return rpctypes.ErrGRPCCompacted
	case errors.Is(err, t4.ErrFutureRevision):
		return rpctypes.ErrGRPCFutureRev
	case errors.Is(err, t4.ErrTxnTooDeep):
		return rpctypes.ErrGRPCTooManyOps
	default:
		return err
	}
}

func kvToProtoForRange(kv *t4.KeyValue, r *etcdserverpb.RangeRequest, base int64) *mvccpb.KeyValue {
	pb := kvToProto(kv, base)
	if r.KeysOnly {
		applyKeysOnly(pb, r)
	}
	return pb
}

// rangeKV is kvToProtoForRange building from the batch.
func (b *protoBatch) rangeKV(kv *t4.KeyValue, r *etcdserverpb.RangeRequest) *mvccpb.KeyValue {
	pb := b.kv(kv)
	if r.KeysOnly {
		applyKeysOnly(pb, r)
	}
	return pb
}

// rangeSortOrder returns the order r's results must be re-sorted in, or NONE
// when the key-ascending order they are read in already is the answer. As in
// etcd, a target other than KEY with no order sorts ascending.
func rangeSortOrder(r *etcdserverpb.RangeRequest) etcdserverpb.RangeRequest_SortOrder {
	switch {
	case r.SortTarget != etcdserverpb.RangeRequest_KEY && r.SortOrder == etcdserverpb.RangeRequest_NONE:
		return etcdserverpb.RangeRequest_ASCEND
	case r.SortTarget == etcdserverpb.RangeRequest_KEY && r.SortOrder == etcdserverpb.RangeRequest_ASCEND:
		return etcdserverpb.RangeRequest_NONE
	}
	return r.SortOrder
}

// needsFullRead reports whether r must read its whole range before Limit
// applies: its results are re-sorted, or filtered by revision.
func needsFullRead(r *etcdserverpb.RangeRequest) bool {
	return rangeSortOrder(r) != etcdserverpb.RangeRequest_NONE ||
		r.MinModRevision != 0 || r.MaxModRevision != 0 ||
		r.MinCreateRevision != 0 || r.MaxCreateRevision != 0
}

// clearFullReadOptions strips the options fullRange applies itself from r,
// leaving a plain key-ascending read of the whole range.
func clearFullReadOptions(r *etcdserverpb.RangeRequest) {
	r.Limit, r.KeysOnly = 0, false
	r.SortOrder, r.SortTarget = etcdserverpb.RangeRequest_NONE, etcdserverpb.RangeRequest_KEY
	r.MinModRevision, r.MaxModRevision = 0, 0
	r.MinCreateRevision, r.MaxCreateRevision = 0, 0
}

// fullRange serves a range that must be read whole. Like etcd, it filters
// the range by revision, sorts it, and applies Limit afterwards, so a
// descending read with a limit returns the last keys. Count is taken before
// the filters, as etcd does, so it stays the number of keys in the range.
func (s *Server) fullRange(ctx context.Context, r *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	all := proto.Clone(r).(*etcdserverpb.RangeRequest)
	clearFullReadOptions(all)
	resp, err := s.Range(ctx, all)
	if err != nil {
		return nil, err
	}
	resp.Kvs = filterKVs(resp.Kvs, r)
	sortKVs(resp.Kvs, r)
	if r.Limit > 0 && int64(len(resp.Kvs)) > r.Limit {
		resp.Kvs, resp.More = resp.Kvs[:r.Limit], true
	}
	if r.KeysOnly {
		for _, kv := range resp.Kvs {
			applyKeysOnly(kv, r)
		}
	}
	return resp, nil
}

// filterKVs drops the kvs outside r's mod and create revision bounds; a zero
// bound is unset.
func filterKVs(kvs []*mvccpb.KeyValue, r *etcdserverpb.RangeRequest) []*mvccpb.KeyValue {
	return slices.DeleteFunc(kvs, func(kv *mvccpb.KeyValue) bool {
		return (r.MinModRevision != 0 && kv.ModRevision < r.MinModRevision) ||
			(r.MaxModRevision != 0 && kv.ModRevision > r.MaxModRevision) ||
			(r.MinCreateRevision != 0 && kv.CreateRevision < r.MinCreateRevision) ||
			(r.MaxCreateRevision != 0 && kv.CreateRevision > r.MaxCreateRevision)
	})
}

// sortKVs re-sorts key-ascending kvs as r asks. The sort is stable, so ties
// stay in key order; etcd leaves their order unspecified.
func sortKVs(kvs []*mvccpb.KeyValue, r *etcdserverpb.RangeRequest) {
	order := rangeSortOrder(r)
	if order == etcdserverpb.RangeRequest_NONE {
		return
	}
	var compare func(a, b *mvccpb.KeyValue) int
	switch r.SortTarget {
	case etcdserverpb.RangeRequest_KEY:
		compare = func(a, b *mvccpb.KeyValue) int { return bytes.Compare(a.Key, b.Key) }
	case etcdserverpb.RangeRequest_VERSION:
		compare = func(a, b *mvccpb.KeyValue) int { return cmp.Compare(a.Version, b.Version) }
	case etcdserverpb.RangeRequest_CREATE:
		compare = func(a, b *mvccpb.KeyValue) int { return cmp.Compare(a.CreateRevision, b.CreateRevision) }
	case etcdserverpb.RangeRequest_MOD:
		compare = func(a, b *mvccpb.KeyValue) int { return cmp.Compare(a.ModRevision, b.ModRevision) }
	case etcdserverpb.RangeRequest_VALUE:
		compare = func(a, b *mvccpb.KeyValue) int { return bytes.Compare(a.Value, b.Value) }
	default:
		return
	}
	if order == etcdserverpb.RangeRequest_DESCEND {
		asc := compare
		compare = func(a, b *mvccpb.KeyValue) int { return asc(b, a) }
	}
	slices.SortStableFunc(kvs, compare)
}

func applyKeysOnly(pb *mvccpb.KeyValue, r *etcdserverpb.RangeRequest) {
	pb.Value = nil
	// etcd serves keys-only reads from its in-memory index, which has no
	// lease, unless the results must be sorted by value.
	if r.SortTarget != etcdserverpb.RangeRequest_VALUE {
		pb.Lease = 0
	}
}

// rangeScan maps an etcd [key, rangeEnd) range onto a t4 prefix scan seeked
// to key.
//
// Whenever rangeEnd is the exclusive upper bound of some prefix P — that is,
// P with its last byte incremented — the keys in [key, rangeEnd) are exactly
// the keys under P that are >= key. Such a range can be served by seeking
// into P's index (Node.List with WithFromKey/WithLimit) instead of listing
// the whole keyspace and filtering in memory.
//
// Kubernetes paginated LISTs have precisely this shape: the first page sends
// key == P, and every continuation page repeats the same rangeEnd with key
// advanced to the continue token. Without the seek, page two onwards would
// scan every object in the database.
//
// ok is false for ranges that are not prefix-shaped (rangeEnd == "\x00",
// explicit non-prefix bounds, key below the prefix) and for the reserved
// internal keyspace; those callers fall back to a full scan filtered by
// matchRange.
func rangeScan(key, rangeEnd string) (prefix string, ok bool) {
	if key == "" || key[0] == '\x00' || rangeEnd == "" {
		return "", false
	}
	// Invert prefixRangeEnd. A trailing 0x00 has no predecessor, so such an
	// end (notably "\x00", meaning "all keys >= key") is not prefix-shaped.
	last := rangeEnd[len(rangeEnd)-1]
	if last == 0 {
		return "", false
	}
	prefix = rangeEnd[:len(rangeEnd)-1] + string([]byte{last - 1})
	if key < prefix {
		return "", false
	}
	return prefix, true
}

func matchRange(kv *t4.KeyValue, key, rangeEnd string) bool {
	if kv == nil || isInternalKey(kv.Key) {
		return false
	}
	if rangeEnd == "\x00" {
		return kv.Key >= key
	}
	return kv.Key >= key && kv.Key < rangeEnd
}

// validateTxnOpLeases checks that every Put op in ops that carries a non-zero
// Lease ID refers to an existing lease.  This mirrors the check in standalone
// Put and prevents phantom lease IDs from being written inside a transaction.
// validateTxnOpLeases checks every lease a Put in these ops references, in
// nested transactions too: a phantom lease must be refused whether or not the
// branch holding it is the one that runs.
func (s *Server) validateTxnOpLeases(ctx context.Context, ops []*etcdserverpb.RequestOp) error {
	for _, op := range ops {
		switch v := op.GetRequest().(type) {
		case *etcdserverpb.RequestOp_RequestPut:
			if v.RequestPut.Lease != 0 {
				if _, err := s.getLease(ctx, v.RequestPut.Lease, true); err != nil {
					return err
				}
				if err := s.checkLeaseKeys(ctx, v.RequestPut.Lease, auth.WRITE); err != nil {
					return err
				}
			}
		case *etcdserverpb.RequestOp_RequestTxn:
			if err := s.validateTxnOpLeases(ctx, v.RequestTxn.Success); err != nil {
				return err
			}
			if err := s.validateTxnOpLeases(ctx, v.RequestTxn.Failure); err != nil {
				return err
			}
		}
	}
	return nil
}

// txnOpLeases collects the leases every Put in ops references, nested
// transactions included, so the guards cover each one.
func txnOpLeases(ops []t4.TxnOp) []int64 {
	var leases []int64
	for _, op := range ops {
		switch op.Type {
		case t4.TxnPut:
			leases = append(leases, op.Lease)
		case t4.TxnNested:
			if op.Txn != nil {
				leases = append(leases, txnOpLeases(op.Txn.Success)...)
				leases = append(leases, txnOpLeases(op.Txn.Failure)...)
			}
		}
	}
	return leases
}
