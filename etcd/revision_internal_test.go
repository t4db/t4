package etcd

import (
	"testing"

	"github.com/t4db/t4"
)

// TestCompareRevisionLegacyBase: on a store created before T4 reserved
// revision 1 for the empty state, the etcd API adds 1 to its revisions, so the
// right-hand side of a ModRevision/CreateRevision compare has to come back the
// other way. Wire revisions from 2 up map exactly; the rest have no internal
// equivalent, and the compare must still give etcd's answer. A store on etcd's
// own clock (base 0) passes the wire value through.
func TestCompareRevisionLegacyBase(t *testing.T) {
	for _, tc := range []struct {
		wire   int64
		result t4.TxnCondResult
		want   int64
	}{
		{wire: 7, result: t4.TxnCondEqual, want: 6},
		{wire: 2, result: t4.TxnCondEqual, want: 1},
		{wire: 0, result: t4.TxnCondEqual, want: 0},   // absent in both clocks
		{wire: -3, result: t4.TxnCondLess, want: -1},  // below every key
		{wire: 1, result: t4.TxnCondLess, want: 1},    // "< 1": absent keys only
		{wire: 1, result: t4.TxnCondGreater, want: 0}, // "> 1": present keys only
		{wire: 1, result: t4.TxnCondEqual, want: -1},  // no key equals 1
	} {
		if got := compareRevision(tc.wire, tc.result, 1); got != tc.want {
			t.Errorf("compareRevision(%d, %v, 1) = %d, want %d", tc.wire, tc.result, got, tc.want)
		}
		if got := compareRevision(tc.wire, tc.result, 0); got != tc.wire {
			t.Errorf("compareRevision(%d, %v, 0) = %d, want %d", tc.wire, tc.result, got, tc.wire)
		}
	}
}
