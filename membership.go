package t4

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/t4db/t4/internal/metrics"
	"github.com/t4db/t4/internal/peer"
	"github.com/t4db/t4/internal/wal"
)

// The leader records the cluster membership in the meta keyspace, so that it
// replicates through the log and survives restarts, checkpoints and failover.
// Followers join as learners and become voters once caught up; a member the
// leader has not heard for memberTimeout is removed. Each change is a write a
// quorum commits before the next one is proposed. Nothing reads the record
// for quorum or elections yet: majority mode will.

// membersKey holds the membership, as JSON Membership. Reserved.
const membersKey = "\x00t4/members"

// Tests shorten these.
var (
	membershipTick = 5 * time.Second
	memberTimeout  = 5 * time.Minute
)

const (
	// minAutoVoters is the fewest voters removal leaves: going from three to
	// two adds no fault tolerance, only churn when the node returns.
	minAutoVoters = 3
	// maxVoters caps promotion; further caught-up members stay learners,
	// since each voter adds to write latency.
	maxVoters = 5
)

// Member is one node of the cluster membership.
type Member struct {
	ID   string `json:"id"`
	Addr string `json:"addr,omitempty"` // peer address; empty for followers that predate it
}

// Membership is the cluster membership the leader records.
type Membership struct {
	Voters   []Member `json:"voters"`
	Learners []Member `json:"learners,omitempty"`
}

// Members returns the cluster membership this node has applied. It is empty
// until a leader has recorded one, and in databases without the meta keyspace.
func (n *Node) Members() (Membership, error) {
	var m Membership
	if n.closed.Load() {
		return m, ErrClosed
	}
	b, ok, err := n.db.Load().MetaGet(membersKey)
	if err != nil || !ok {
		return m, err
	}
	return m, json.Unmarshal(b, &m)
}

// membershipLoop runs on the leader for its term, making at most one
// membership change per tick.
func (n *Node) membershipLoop(ctx context.Context) {
	t := time.NewTicker(membershipTick)
	defer t.Stop()
	start := time.Now()
	self := Member{ID: n.cfg.NodeID, Addr: n.cfg.AdvertisePeerAddr}
	caughtUp := int64(math.MaxInt64) // no promotion before a position is sampled
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		cur, err := n.Members()
		if err != nil {
			n.log.Warnf("t4: read cluster membership: %v", err)
			continue
		}
		next, why := nextMembership(cur, self, n.peerSrv.Members(), caughtUp, start, time.Now())
		next, why = ownTermFirst(cur, next, why, n.cfg.FollowerWaitMode == FollowerWaitMajority,
			n.db.Load().LastPosition().Term, n.currentTerm())
		// Sampled after the snapshot: a learner is caught up once its ACKs
		// reach where the leader was a tick earlier.
		caughtUp = n.db.Load().LastSequence()
		if why == "" {
			setMembershipMetrics(cur)
			continue
		}
		b, err := json.Marshal(next)
		if err != nil {
			n.log.Errorf("t4: encode cluster membership: %v", err)
			return
		}
		wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = n.writeMeta(wctx, wal.OpMetaPut, membersKey, b)
		cancel()
		if errors.Is(err, ErrMetaDisabled) {
			n.log.Infof("t4: cluster membership not recorded: this database predates the meta keyspace")
			return
		}
		if err != nil {
			n.log.Warnf("t4: record cluster membership (%s): %v", why, err)
			continue
		}
		n.log.Infof("t4: cluster membership: %s (%d voters, %d learners)", why, len(next.Voters), len(next.Learners))
		setMembershipMetrics(next)
	}
}

func setMembershipMetrics(m Membership) {
	metrics.ClusterMembers.WithLabelValues("voter").Set(float64(len(m.Voters)))
	metrics.ClusterMembers.WithLabelValues("learner").Set(float64(len(m.Learners)))
}

// nextMembership returns cur with at most one change applied and a
// description of it, or an empty description when nothing changes. peers is
// what the leader knows of its followers; one a record member never streamed
// to this leader counts as gone since leaderStart. A connected learner whose
// ACKs reached caughtUp is caught up.
func nextMembership(cur Membership, self Member, peers []peer.MemberInfo, caughtUp int64, leaderStart, now time.Time) (Membership, string) {
	next := Membership{Voters: slices.Clone(cur.Voters), Learners: slices.Clone(cur.Learners)}
	byID := make(map[string]peer.MemberInfo, len(peers))
	for _, p := range peers {
		byID[p.ID] = p
	}
	vi := slices.IndexFunc(next.Voters, func(m Member) bool { return m.ID == self.ID })
	li := slices.IndexFunc(next.Learners, func(m Member) bool { return m.ID == self.ID })

	// The leader is a voter: it holds the log. In lock mode any node can win
	// the lock, so it may find itself a learner or absent.
	if vi < 0 {
		if li >= 0 {
			next.Learners = slices.Delete(next.Learners, li, li+1)
		}
		next.Voters = append(next.Voters, self)
		return next, "add leader " + self.ID + " as voter"
	}
	if next.Voters[vi].Addr != self.Addr {
		next.Voters[vi].Addr = self.Addr
		return next, "update address of " + self.ID
	}

	// A member that reconnects from a new address.
	for _, list := range [][]Member{next.Voters, next.Learners} {
		for i, m := range list {
			if p, ok := byID[m.ID]; ok && p.Connected && p.Addr != "" && p.Addr != m.Addr {
				list[i].Addr = p.Addr
				return next, "update address of " + m.ID
			}
		}
	}

	// A follower not in the record joins as a learner.
	known := func(id string) bool {
		return slices.ContainsFunc(next.Voters, func(m Member) bool { return m.ID == id }) ||
			slices.ContainsFunc(next.Learners, func(m Member) bool { return m.ID == id })
	}
	ids := make([]string, 0, len(peers))
	for _, p := range peers {
		ids = append(ids, p.ID)
	}
	slices.Sort(ids) // deterministic order
	for _, id := range ids {
		if p := byID[id]; p.Connected && !known(id) {
			next.Learners = append(next.Learners, Member{ID: id, Addr: p.Addr})
			return next, "add " + id + " as learner"
		}
	}

	// A caught-up learner becomes a voter.
	if len(next.Voters) < maxVoters {
		for i, m := range next.Learners {
			if p, ok := byID[m.ID]; ok && p.Connected && p.LastAck >= caughtUp {
				next.Learners = slices.Delete(next.Learners, i, i+1)
				next.Voters = append(next.Voters, m)
				return next, "promote " + m.ID + " to voter"
			}
		}
	}

	// A member gone for memberTimeout is removed.
	gone := func(id string) bool {
		since := leaderStart
		if p, ok := byID[id]; ok {
			if p.Connected {
				return false
			}
			if p.DepartedAt.After(since) {
				since = p.DepartedAt
			}
		}
		return now.Sub(since) >= memberTimeout
	}
	for i, m := range next.Learners {
		if gone(m.ID) {
			next.Learners = slices.Delete(next.Learners, i, i+1)
			return next, "remove learner " + m.ID
		}
	}
	if len(next.Voters) > minAutoVoters {
		for i, m := range next.Voters {
			if m.ID != self.ID && gone(m.ID) {
				next.Voters = slices.Delete(next.Voters, i, i+1)
				return next, "remove voter " + m.ID
			}
		}
	}
	return cur, ""
}

// ownTermFirst holds back a membership change in majority mode until the
// leader has applied an entry of its own term, and writes the record unchanged
// to get one. This is Raft's fix for single-server changes: a change the
// previous leader appended but never committed may count on a majority that
// does not overlap the one this leader's change would use.
func ownTermFirst(cur, next Membership, why string, majority bool, lastTerm, term uint64) (Membership, string) {
	if why == "" || !majority || len(cur.Voters) == 0 || lastTerm >= term {
		return next, why
	}
	return cur, "commit an entry of this term before changing membership"
}

// majorityVoters returns the voters whose majority must hold a batch in
// majority mode, or nil while the mode is off or not active: the record
// needs at least minAutoVoters voters including this leader, so a cluster
// that is still forming keeps the quorum behaviour and its object storage
// fallback.
func (n *Node) majorityVoters() []string {
	if n.peerSrv == nil {
		return nil
	}
	return n.recordedVoters()
}

// recordedVoters is majorityVoters for a node that may not lead yet.
func (n *Node) recordedVoters() []string {
	if n.cfg.FollowerWaitMode != FollowerWaitMajority {
		return nil
	}
	m, err := n.Members()
	if err != nil || len(m.Voters) < minAutoVoters ||
		!slices.ContainsFunc(m.Voters, func(v Member) bool { return v.ID == n.cfg.NodeID }) {
		return nil
	}
	ids := make([]string, len(m.Voters))
	for i, v := range m.Voters {
		ids[i] = v.ID
	}
	return ids
}

// waitMode is the peer wait mode for batches outside majority mode, which
// falls back to quorum until it is active.
func (n *Node) waitMode() peer.WaitMode {
	if n.cfg.FollowerWaitMode == FollowerWaitMajority {
		return peer.WaitQuorum
	}
	return peer.WaitMode(n.cfg.FollowerWaitMode)
}
