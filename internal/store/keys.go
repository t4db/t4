// Package store implements the Pebble-backed key-value state machine.
//
// Pebble is used as an ordered, persistent (or in-memory) KV store. The WAL
// is the source of truth for durability; Pebble is the queryable index.
package store

import (
	"encoding/binary"
	"fmt"
)

// Key space layout (single-byte prefix preserves lexicographic order):
//
//	'l' + rev(8B BE)  → serialised entry  (append-only change log)
//	'i' + key bytes   → index value        (current modRevision per live key; see encodeIdx)
//	'm' + name bytes  → metadata value     (compact rev, current rev, etc.)
//	'e' + lease(8B BE) + key bytes → empty (live keys attached to a lease; see lease_index.go)
//	's' + key bytes   → meta keyspace value (replicated via OpMetaPut/OpMetaDelete;
//	                     unversioned, never watched, no revision)
const (
	prefixLog    = byte('l')
	prefixIdx    = byte('i')
	prefixMeta   = byte('m')
	prefixLease  = byte('e')
	prefixMetaKV = byte('s')
)

var (
	metaCompactKey = []byte{prefixMeta, 'c', 'o', 'm', 'p', 'a', 'c', 't'}
	// metaCurrentRevKey persists the highest revision committed to this store.
	// Written in every Apply/Recover batch so loadMeta recovers the exact
	// current revision even when the last WAL entry was an OpCompact (which
	// does not write a log key). See encodeCurrentRev for its value.
	metaCurrentRevKey = []byte{prefixMeta, 'r', 'e', 'v'}
	// metaLastSeqKey persists the highest WAL/peer-stream sequence applied.
	// Used by replayRemote to validate the WAL stream is contiguous starting
	// from the next sequence after the last persisted one. Diverges from
	// metaCurrentRevKey after Compact entries (which consume a sequence but
	// not a revision).
	metaLastSeqKey = []byte{prefixMeta, 's', 'e', 'q'}
	// metaClockKey records that this store is on etcd's revision clock. The
	// same fact rides on metaCurrentRevKey as etcdClockFlag, but that key is
	// written NoSync on every Apply, so a hard kill can lose it; a store that
	// comes back without it falls back to the older clock and then reports
	// every revision one above the rest of the cluster, silently, for as long
	// as it runs (#491). This key is written once with Sync and never
	// rewritten, because which clock a store is on is fixed when it is
	// created. Its absence means nothing on its own: stores created before it
	// existed carry the flag on metaCurrentRevKey alone.
	metaClockKey = []byte{prefixMeta, 'c', 'l', 'k'}

	revisionSamplePrefix = []byte{prefixMeta, 'r', 't'}
	revisionSampleLower  = []byte{prefixMeta, 'r', 't'}
	revisionSampleUpper  = []byte{prefixMeta, 'r', 'u'}

	// Iteration bounds.
	logLower    = []byte{prefixLog, 0, 0, 0, 0, 0, 0, 0, 0}
	logUpper    = []byte{prefixLog + 1}
	idxUpper    = []byte{prefixIdx + 1}
	metaKVLower = []byte{prefixMetaKV}
	metaKVUpper = []byte{prefixMetaKV + 1}
)

// metaKVKey encodes a meta keyspace key as a pebble key.
func metaKVKey(key string) []byte {
	k := make([]byte, 1+len(key))
	k[0] = prefixMetaKV
	copy(k[1:], key)
	return k
}

const (
	flagCreate = byte(1 << 0)
	flagDelete = byte(1 << 1)
)

// record is the in-memory representation of a pebble log entry.
type record struct {
	key            string
	value          []byte
	createRevision int64
	prevRevision   int64
	version        int64
	lease          int64
	create         bool
	delete         bool
}

// logKey encodes a revision as a pebble log key.
func logKey(rev int64) []byte {
	k := make([]byte, 9)
	putLogKey(k, rev)
	return k
}

// putLogKey encodes rev as a log key into the 9-byte k.
func putLogKey(k []byte, rev int64) {
	k[0] = prefixLog
	binary.BigEndian.PutUint64(k[1:], uint64(rev))
}

// logKeyWithSub encodes a revision + sub-index as a pebble log key.
// Used to store individual operations within an OpTxn entry; all sub-keys
// for a given revision sort between logKey(rev) and logKey(rev+1).
func logKeyWithSub(rev int64, sub uint16) []byte {
	k := make([]byte, 11)
	k[0] = prefixLog
	binary.BigEndian.PutUint64(k[1:], uint64(rev))
	binary.BigEndian.PutUint16(k[9:], sub)
	return k
}

// decodeLogKey extracts the revision from a log key (9 or 11 bytes).
func decodeLogKey(k []byte) int64 {
	return int64(binary.BigEndian.Uint64(k[1:9]))
}

func idxKey(key string) []byte {
	k := make([]byte, 1+len(key))
	k[0] = prefixIdx
	copy(k[1:], key)
	return k
}

func idxKeyUpper(prefix string) []byte {
	ub := upperBound([]byte(prefix))
	if ub == nil {
		return idxUpper
	}
	k := make([]byte, 1+len(ub))
	k[0] = prefixIdx
	copy(k[1:], ub)
	return k
}

func upperBound(prefix []byte) []byte {
	b := make([]byte, len(prefix))
	copy(b, prefix)
	for i := len(b) - 1; i >= 0; i-- {
		b[i]++
		if b[i] != 0 {
			return b[:i+1]
		}
	}
	return nil
}

func encodeRev(rev int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(rev))
	return b
}

func decodeRev(b []byte) int64 {
	return int64(binary.BigEndian.Uint64(b))
}

// leaseIdxMaintained follows the revision in metaCurrentRevKey's value when
// the batch that wrote it kept the lease index up to date. Binaries that
// predate the lease index read only the revision and write it back without
// the flag, so a store they applied writes to is detected on Open and its
// lease index rebuilt (see ensureLeaseIdx). Riding on a key every batch
// writes anyway keeps the flag free on the write path.
const leaseIdxMaintained = byte(1)

// etcdClockFlag follows leaseIdxMaintained in metaCurrentRevKey's value when
// this store's clock reserves revision 1 for the store before any write, as
// etcd's does (#483), so its first write took revision 2. A store written
// before that took revision 1 for its first write and carries no flag; the
// etcd API adds 1 to its revisions, keeping the wire revisions it served
// before the upgrade (see Store.RevisionBase). Older binaries read the
// revision and the lease flag and ignore the rest.
const etcdClockFlag = byte(1)

// encodeCurrentRev encodes metaCurrentRevKey's value:
// rev(8) + leaseIdxMaintained, then etcdClockFlag on an etcd-clock store.
func encodeCurrentRev(rev int64, etcdClock bool) []byte {
	b := make([]byte, 9, 10)
	binary.BigEndian.PutUint64(b, uint64(rev))
	b[8] = leaseIdxMaintained
	if etcdClock {
		b = append(b, etcdClockFlag)
	}
	return b
}

// hasEtcdClock reports whether metaCurrentRevKey's value v carries the flag.
func hasEtcdClock(v []byte) bool { return len(v) > 9 && v[9] == etcdClockFlag }

// Index values. The first 8 bytes are always the key's modRevision, which is
// all a legacy (v1) value holds and all older binaries read, so v2 values
// stay readable after a rollback and the two formats can be mixed freely.
//
//	v1: rev(8)
//	v2: rev(8) + createRev(8) + version(8) + sub(2)
//	v3: v2 + prevRev(8) + lease(8) + value
//
// v2 carries what a keys-only read returns, so such reads are served from the
// index without loading the log record, and sub locates the record directly:
// the sub-op index of a txn record at logKeyWithSub(rev, sub), or idxSubNone
// for a single-op record at logKey(rev). v3, written for values up to
// SetInlineValueMax, carries the rest of the record, so full reads skip the
// log too; binaries that know only v2 read its first 26 bytes as v2.
const (
	idxValueSizeV2 = 26
	idxValueSizeV3 = idxValueSizeV2 + 16
	// idxSubNone marks a single-op record. A txn holds at most 65535 ops, so
	// sub-op indexes stop at 65534 and never collide with it.
	idxSubNone = uint16(0xFFFF)
)

// idxEntry is a decoded index value. Only rev is set for a v1 value; the
// fields after v2 only for a v3 value, whose value aliases the decoded buffer.
type idxEntry struct {
	rev            int64
	createRevision int64
	version        int64
	sub            uint16
	v2             bool

	prevRevision int64
	lease        int64
	value        []byte
	inline       bool
}

func encodeIdx(rev, createRev, version int64, sub uint16) []byte {
	b := make([]byte, idxValueSizeV2)
	binary.BigEndian.PutUint64(b[0:8], uint64(rev))
	binary.BigEndian.PutUint64(b[8:16], uint64(createRev))
	binary.BigEndian.PutUint64(b[16:24], uint64(version))
	binary.BigEndian.PutUint16(b[24:26], sub)
	return b
}

// encodeIdxInline encodes a v3 index value: r's record inline after the v2
// fields.
func encodeIdxInline(rev int64, sub uint16, r *record) []byte {
	b := make([]byte, idxValueSizeV3+len(r.value))
	copy(b, encodeIdx(rev, r.createRevision, r.version, sub))
	binary.BigEndian.PutUint64(b[26:34], uint64(r.prevRevision))
	binary.BigEndian.PutUint64(b[34:42], uint64(r.lease))
	copy(b[idxValueSizeV3:], r.value)
	return b
}

func decodeIdx(b []byte) idxEntry {
	e := idxEntry{rev: decodeRev(b)}
	if len(b) >= idxValueSizeV2 {
		e.createRevision = int64(binary.BigEndian.Uint64(b[8:16]))
		e.version = int64(binary.BigEndian.Uint64(b[16:24]))
		e.sub = binary.BigEndian.Uint16(b[24:26])
		e.v2 = true
	}
	if len(b) >= idxValueSizeV3 {
		e.prevRevision = int64(binary.BigEndian.Uint64(b[26:34]))
		e.lease = int64(binary.BigEndian.Uint64(b[34:42]))
		e.value = b[idxValueSizeV3:]
		e.inline = true
	}
	return e
}

// leaseIdxKey is the lease index entry recording that key is attached to
// lease.
func leaseIdxKey(lease int64, key string) []byte {
	k := make([]byte, 9+len(key))
	k[0] = prefixLease
	binary.BigEndian.PutUint64(k[1:9], uint64(lease))
	copy(k[9:], key)
	return k
}

// leaseIdxBounds returns the iteration bounds of lease's index entries.
func leaseIdxBounds(lease int64) (lower, upper []byte) {
	return leaseIdxKey(lease, ""), leaseIdxKey(lease+1, "")
}

func revisionSampleKey(unixNano int64) []byte {
	k := make([]byte, len(revisionSamplePrefix)+8)
	copy(k, revisionSamplePrefix)
	binary.BigEndian.PutUint64(k[len(revisionSamplePrefix):], uint64(unixNano))
	return k
}

func decodeRevisionSampleKey(k []byte) int64 {
	return int64(binary.BigEndian.Uint64(k[len(revisionSamplePrefix):]))
}

// entryHeaderSizeV1: flags(1) + createRev(8) + prevRev(8) + lease(8) + keyLen(4) = 29
// entryHeaderSize: entryHeaderSizeV1 + version(8) = 37
const (
	entryHeaderSizeV1 = 29
	entryHeaderSize   = entryHeaderSizeV1 + 8
)

func marshalRecord(r *record) []byte {
	var flags byte
	if r.create {
		flags |= flagCreate
	}
	if r.delete {
		flags |= flagDelete
	}
	buf := make([]byte, entryHeaderSize+len(r.key)+len(r.value))
	buf[0] = flags
	binary.BigEndian.PutUint64(buf[1:9], uint64(r.createRevision))
	binary.BigEndian.PutUint64(buf[9:17], uint64(r.prevRevision))
	binary.BigEndian.PutUint64(buf[17:25], uint64(r.lease))
	binary.BigEndian.PutUint64(buf[25:33], uint64(r.version))
	binary.BigEndian.PutUint32(buf[33:37], uint32(len(r.key)))
	copy(buf[37:], r.key)
	copy(buf[37+len(r.key):], r.value)
	return buf
}

// recordView is a log record decoded in place: key and value alias the
// source buffer and are only valid while it is. Scans that inspect and
// discard most records use it to avoid copying each one.
type recordView struct {
	key            []byte
	value          []byte
	createRevision int64
	prevRevision   int64
	version        int64
	lease          int64
	create         bool
	delete         bool
}

func decodeRecord(b []byte) (recordView, error) {
	var r recordView
	if len(b) < entryHeaderSizeV1 {
		return r, fmt.Errorf("store: record too short (%d bytes)", len(b))
	}
	flags := b[0]
	r.create = flags&flagCreate != 0
	r.delete = flags&flagDelete != 0
	r.createRevision = int64(binary.BigEndian.Uint64(b[1:9]))
	r.prevRevision = int64(binary.BigEndian.Uint64(b[9:17]))
	r.lease = int64(binary.BigEndian.Uint64(b[17:25]))
	headerSize := entryHeaderSizeV1
	if len(b) >= entryHeaderSize {
		version := int64(binary.BigEndian.Uint64(b[25:33]))
		klen := int(binary.BigEndian.Uint32(b[33:37]))
		if versionRecordHeaderLooksValid(version, r.createRevision, r.prevRevision, r.delete) && len(b) >= entryHeaderSize+klen {
			r.version = version
			headerSize = entryHeaderSize
		}
	}
	klen := int(binary.BigEndian.Uint32(b[headerSize-4 : headerSize]))
	if len(b) < headerSize+klen {
		return r, fmt.Errorf("store: record key truncated")
	}
	r.key = b[headerSize : headerSize+klen]
	r.value = b[headerSize+klen:]
	return r, nil
}

func unmarshalRecord(b []byte) (*record, error) {
	v, err := decodeRecord(b)
	if err != nil {
		return nil, err
	}
	return &record{
		key:            string(v.key),
		value:          cloneValue(v.value),
		createRevision: v.createRevision,
		prevRevision:   v.prevRevision,
		version:        v.version,
		lease:          v.lease,
		create:         v.create,
		delete:         v.delete,
	}, nil
}

// cloneValue copies a value out of a pebble-owned buffer. Empty values stay
// nil.
func cloneValue(raw []byte) []byte {
	if len(raw) == 0 {
		return nil
	}
	v := make([]byte, len(raw))
	copy(v, raw)
	return v
}

func versionRecordHeaderLooksValid(version, createRev, prevRev int64, deleted bool) bool {
	if version <= 0 {
		return false
	}
	if prevRev == 0 {
		return version == 1
	}
	maxVersion := prevRev - createRev + 1
	if !deleted {
		maxVersion++
	}
	return maxVersion > 0 && version <= maxVersion
}
