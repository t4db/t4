package t4

import (
	"slices"
	"testing"
	"time"

	"github.com/t4db/t4/internal/peer"
)

func TestNextMembership(t *testing.T) {
	start := time.Unix(1000, 0)
	self := Member{ID: "a", Addr: "a:1"}
	ms := func(ids ...string) []Member {
		var out []Member
		for _, id := range ids {
			out = append(out, Member{ID: id, Addr: id + ":1"})
		}
		return out
	}
	up := func(id string, ack int64) peer.MemberInfo {
		return peer.MemberInfo{ID: id, Addr: id + ":1", Connected: true, LastAck: ack}
	}
	down := func(id string, at time.Time) peer.MemberInfo {
		return peer.MemberInfo{ID: id, Addr: id + ":1", DepartedAt: at}
	}
	late := start.Add(memberTimeout)

	cases := []struct {
		name     string
		cur      Membership
		peers    []peer.MemberInfo
		caughtUp int64
		now      time.Time
		want     Membership
		why      string
	}{
		{name: "bootstrap", now: start,
			want: Membership{Voters: ms("a")}, why: "add leader a as voter"},
		{name: "leader was a learner", cur: Membership{Voters: ms("b"), Learners: ms("a")}, now: start,
			want: Membership{Voters: ms("b", "a"), Learners: []Member{}}, why: "add leader a as voter"},
		{name: "leader moved", cur: Membership{Voters: []Member{{ID: "a", Addr: "old"}}}, now: start,
			want: Membership{Voters: ms("a")}, why: "update address of a"},
		{name: "follower joins as learner", cur: Membership{Voters: ms("a")}, peers: []peer.MemberInfo{up("b", 0)}, caughtUp: 10, now: start,
			want: Membership{Voters: ms("a"), Learners: ms("b")}, why: "add b as learner"},
		{name: "legacy follower joins without address", cur: Membership{Voters: ms("a")},
			peers: []peer.MemberInfo{{ID: "b", Connected: true}}, caughtUp: 10, now: start,
			want: Membership{Voters: ms("a"), Learners: []Member{{ID: "b"}}}, why: "add b as learner"},
		{name: "lagging learner stays", cur: Membership{Voters: ms("a"), Learners: ms("b")}, peers: []peer.MemberInfo{up("b", 9)}, caughtUp: 10, now: start,
			want: Membership{Voters: ms("a"), Learners: ms("b")}},
		{name: "caught-up learner promoted", cur: Membership{Voters: ms("a"), Learners: ms("b")}, peers: []peer.MemberInfo{up("b", 10)}, caughtUp: 10, now: start,
			want: Membership{Voters: ms("a", "b"), Learners: []Member{}}, why: "promote b to voter"},
		{name: "disconnected learner not promoted", cur: Membership{Voters: ms("a"), Learners: ms("b")}, peers: []peer.MemberInfo{down("b", start)}, caughtUp: 10, now: start,
			want: Membership{Voters: ms("a"), Learners: ms("b")}},
		{name: "voter cap", cur: Membership{Voters: ms("a", "b", "c", "d", "e"), Learners: ms("f")},
			peers: []peer.MemberInfo{up("b", 10), up("c", 10), up("d", 10), up("e", 10), up("f", 10)}, caughtUp: 10, now: start,
			want: Membership{Voters: ms("a", "b", "c", "d", "e"), Learners: ms("f")}},
		{name: "address change", cur: Membership{Voters: ms("a", "b")}, peers: []peer.MemberInfo{{ID: "b", Addr: "new", Connected: true}}, now: start,
			want: Membership{Voters: []Member{self, {ID: "b", Addr: "new"}}}, why: "update address of b"},
		{name: "gone learner removed", cur: Membership{Voters: ms("a"), Learners: ms("b")}, peers: []peer.MemberInfo{down("b", start)}, now: late,
			want: Membership{Voters: ms("a"), Learners: []Member{}}, why: "remove learner b"},
		{name: "learner not gone yet", cur: Membership{Voters: ms("a"), Learners: ms("b")}, peers: []peer.MemberInfo{down("b", start.Add(time.Second))}, now: late,
			want: Membership{Voters: ms("a"), Learners: ms("b")}},
		{name: "never-seen voter gone since leader start", cur: Membership{Voters: ms("a", "b", "c", "d")},
			peers: []peer.MemberInfo{up("b", 0), up("c", 0)}, now: late,
			want: Membership{Voters: ms("a", "b", "c")}, why: "remove voter d"},
		{name: "voters kept at three", cur: Membership{Voters: ms("a", "b", "c")}, peers: []peer.MemberInfo{up("b", 0)}, now: late,
			want: Membership{Voters: ms("a", "b", "c")}},
		{name: "replacement promoted before removal", cur: Membership{Voters: ms("a", "b", "c"), Learners: ms("d")},
			peers: []peer.MemberInfo{up("b", 10), up("d", 10)}, caughtUp: 10, now: late,
			want: Membership{Voters: ms("a", "b", "c", "d"), Learners: []Member{}}, why: "promote d to voter"},
		{name: "steady", cur: Membership{Voters: ms("a", "b", "c")}, peers: []peer.MemberInfo{up("b", 10), up("c", 10)}, caughtUp: 10, now: late,
			want: Membership{Voters: ms("a", "b", "c")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, why := nextMembership(tc.cur, self, tc.peers, tc.caughtUp, start, tc.now)
			if why != tc.why {
				t.Fatalf("change %q, want %q", why, tc.why)
			}
			if !slices.Equal(got.Voters, tc.want.Voters) || !slices.Equal(got.Learners, tc.want.Learners) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestOwnTermFirst(t *testing.T) {
	cur := Membership{Voters: []Member{{ID: "a"}, {ID: "b"}, {ID: "c"}}}
	next := Membership{Voters: cur.Voters, Learners: []Member{{ID: "d"}}}
	const change = "add d as learner"
	cases := []struct {
		name     string
		cur      Membership
		why      string
		majority bool
		lastTerm uint64
		want     Membership
		wantWhy  string
	}{
		{"own term applied", cur, change, true, 5, next, change},
		{"quorum mode", cur, change, false, 4, next, change},
		{"bootstrap", Membership{}, change, true, 4, next, change},
		{"no change", cur, "", true, 4, next, ""},
		{"previous term", cur, change, true, 4, cur, "commit an entry of this term before changing membership"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, why := ownTermFirst(tc.cur, next, tc.why, tc.majority, tc.lastTerm, 5)
			if why != tc.wantWhy || !slices.Equal(got.Learners, tc.want.Learners) {
				t.Fatalf("got %+v %q, want %+v %q", got, why, tc.want, tc.wantWhy)
			}
		})
	}
}
