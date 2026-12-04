package t4

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/t4db/t4/internal/checkpoint"
	"github.com/t4db/t4/internal/election"
	"github.com/t4db/t4/internal/metrics"
	"github.com/t4db/t4/internal/peer"
	"github.com/t4db/t4/internal/raftnode"
	"github.com/t4db/t4/pkg/object"
)

// Raft mode membership is automatic, as for #448: nothing lists the members.
//
//   - The first node to start on an object store founds the cluster: it
//     creates raftClusterKey, conditionally, and starts as its only voter.
//   - Any other node is a joiner: it asks the members the record lists to
//     add it, and the leader adds it as a learner. A node gets a new Raft ID
//     whenever it starts without its log (raftnode.LoadID), so the leader
//     first removes a member of the same name: its old incarnation.
//   - The leader promotes a learner whose log caught up, up to maxVoters,
//     and removes a member it has not heard for raftMemberTimeout, never
//     going below minAutoVoters. A removed node that comes back finds no
//     leader, asks to join again, and catches up from its own log.
//
// Each change is a Raft membership change, one at a time, so the policy
// only decides what to propose; Raft keeps every change safe.

// raftClusterKey is the object holding a Raft mode cluster's record. Its
// presence also marks the store as Raft mode's (checkConsensusMarker).
const raftClusterKey = "raft/cluster"

// Tests shorten these.
var (
	raftMembershipTick = time.Second
	raftMemberTimeout  = 5 * time.Minute
	raftJoinRetry      = time.Second
)

const (
	// minAutoVoters is the fewest voters removal leaves: going from three to
	// two adds no fault tolerance, only churn when the node returns.
	minAutoVoters = 3
	// maxVoters caps promotion; further caught-up members stay learners,
	// since each voter adds to write latency.
	maxVoters = 5
)

// raftClusterRecord is what raftClusterKey holds: where to find the
// members. The leader rewrites it after each change; the membership itself
// is in the Raft log, and the record may lag it.
type raftClusterRecord struct {
	Mode    string              `json:"mode"`
	Members []raftClusterMember `json:"members"`
}

type raftClusterMember struct {
	ID    uint64 `json:"id"`
	Name  string `json:"name"`
	Addr  string `json:"addr"`
	Voter bool   `json:"voter"`
}

func readRaftCluster(ctx context.Context, store object.Store) (*raftClusterRecord, error) {
	rc, err := store.Get(ctx, raftClusterKey)
	if errors.Is(err, object.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("t4: read %s: %w", raftClusterKey, err)
	}
	defer func() { _ = rc.Close() }()
	var rec raftClusterRecord
	if err := json.NewDecoder(rc).Decode(&rec); err != nil {
		return nil, fmt.Errorf("t4: decode %s: %w", raftClusterKey, err)
	}
	return &rec, nil
}

func recordOf(m raftnode.Membership) raftClusterRecord {
	rec := raftClusterRecord{Mode: string(ConsensusRaft)}
	for _, v := range m.Voters {
		rec.Members = append(rec.Members, raftClusterMember{ID: v.ID, Name: v.Name, Addr: v.Addr, Voter: true})
	}
	for _, l := range m.Learners {
		rec.Members = append(rec.Members, raftClusterMember{ID: l.ID, Name: l.Name, Addr: l.Addr})
	}
	return rec
}

// checkConsensusMarker refuses an object store another mode writes: Raft
// mode's record in lock mode, a lock mode lock or checkpoint in Raft mode.
// Errors reading the store are left to the paths that need it.
func checkConsensusMarker(ctx context.Context, cfg Config) error {
	exists := func(key string) bool {
		rc, err := cfg.ObjectStore.Get(ctx, key)
		if err != nil {
			return false
		}
		_ = rc.Close()
		return true
	}
	m, err := checkpoint.New(nil).ReadManifest(ctx, cfg.ObjectStore)
	if err != nil {
		return fmt.Errorf("t4: read manifest: %w", err)
	}
	raftManifest := m != nil && m.Consensus == string(ConsensusRaft)
	if cfg.Consensus == ConsensusRaft {
		if exists(election.LockKey) || (m != nil && !raftManifest) {
			return errors.New("t4: the object store holds a lock mode cluster; Raft mode cannot open it (see t4 convert-to-raft)")
		}
		return nil
	}
	if exists(raftClusterKey) || raftManifest {
		return fmt.Errorf("t4: the object store holds a Raft mode cluster; open it with Consensus %q", ConsensusRaft)
	}
	return nil
}

// raftFound decides, on a node with an empty Raft log, whether it founds
// the cluster: it does if it creates the record. It returns the record
// either way.
func raftFound(ctx context.Context, store object.Store, self raftnode.Member) (rec *raftClusterRecord, founder bool, err error) {
	rec, err = readRaftCluster(ctx, store)
	if err != nil || rec != nil {
		return rec, false, err
	}
	cs, ok := store.(object.ConditionalStore)
	if !ok {
		return nil, false, errors.New("t4: Raft mode needs an object store with conditional writes")
	}
	mine := raftClusterRecord{Mode: string(ConsensusRaft), Members: []raftClusterMember{{ID: self.ID, Name: self.Name, Addr: self.Addr, Voter: true}}}
	b, err := json.Marshal(mine)
	if err != nil {
		return nil, false, err
	}
	switch err := cs.PutIfAbsent(ctx, raftClusterKey, bytes.NewReader(b)); {
	case err == nil:
		return &mine, true, nil
	case errors.Is(err, object.ErrPreconditionFailed):
		// Another node founded it first.
		rec, err = readRaftCluster(ctx, store)
		if err == nil && rec == nil {
			err = fmt.Errorf("t4: %s vanished after a refused create", raftClusterKey)
		}
		return rec, false, err
	default:
		return nil, false, fmt.Errorf("t4: create %s: %w", raftClusterKey, err)
	}
}

// raftSelf is this node as the membership records it.
func (n *Node) raftSelf() raftnode.Member {
	return raftnode.Member{ID: n.raft.id, Name: n.cfg.NodeID, Addr: n.cfg.AdvertisePeerAddr}
}

func isMember(m raftnode.Membership, id uint64) bool {
	has := func(ms []raftnode.Member) bool {
		return slices.ContainsFunc(ms, func(x raftnode.Member) bool { return x.ID == id })
	}
	return has(m.Voters) || has(m.Learners)
}

// raftJoinLoop asks to be added whenever this node is not a member, as a
// joiner on its first start, or hears no leader: its log may not hold its
// removal, made while it was gone. A member asking is told nothing changes.
func (n *Node) raftJoinLoop(ctx context.Context) {
	r := n.raft
	self := n.raftSelf()
	t := time.NewTicker(raftJoinRetry)
	defer t.Stop()
	heard := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if r.node.Leader() != 0 {
			heard = time.Now()
		}
		if isMember(r.node.Membership(), r.id) && time.Since(heard) < 3*raftJoinRetry {
			continue
		}
		addrs := map[string]bool{}
		if rec, err := readRaftCluster(ctx, r.store); err == nil && rec != nil {
			for _, m := range rec.Members {
				addrs[m.Addr] = true
			}
		}
		mem := r.node.Membership()
		for _, m := range append(mem.Voters, mem.Learners...) {
			addrs[m.Addr] = true
		}
		delete(addrs, self.Addr)
		req := &peer.RaftJoinRequest{ID: self.ID, Name: self.Name, Addr: self.Addr}
		for addr := range addrs {
			if err := n.raftSendJoin(ctx, addr, req); err == nil {
				n.log.Infof("t4: asked %s to add this node to the Raft cluster", addr)
				break
			}
		}
	}
}

func (n *Node) raftSendJoin(ctx context.Context, addr string, req *peer.RaftJoinRequest) error {
	creds := n.cfg.PeerClientTLS
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds), grpc.WithDefaultCallOptions(grpc.ForceCodec(peer.Codec{})))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return peer.RaftJoin(ctx, conn, req)
}

// raftJoin handles a join request: the leader adds the node as a learner;
// another member passes it to the leader it knows.
func (n *Node) raftJoin(ctx context.Context, req *peer.RaftJoinRequest) error {
	if req.ID == 0 || req.Name == "" || req.Addr == "" {
		return status.Error(codes.InvalidArgument, "t4: join needs an ID, a name and an address")
	}
	r := n.raft
	if n.loadRole() != roleLeader {
		lead := r.node.Leader()
		for _, m := range r.node.Membership().Voters {
			if m.ID == lead && lead != r.id && m.Addr != "" {
				return n.raftSendJoin(ctx, m.Addr, req)
			}
		}
		return status.Error(codes.Unavailable, "t4: not the Raft leader")
	}
	mem := r.node.Membership()
	if isMember(mem, req.ID) {
		return nil
	}
	for _, old := range append(mem.Voters, mem.Learners...) {
		if old.Name == req.Name && old.ID != r.id {
			// The same node, started again without its log. It asks again
			// once its old incarnation is gone.
			n.log.Warnf("t4: %s came back as a new Raft member; removing its old incarnation %x", req.Name, old.ID)
			return r.node.ProposeMembership(ctx, &pb.ConfChange{Type: pb.ConfChangeType_ConfChangeRemoveNode.Enum(), NodeId: &old.ID})
		}
	}
	id := req.ID
	m := raftnode.Member{ID: id, Name: req.Name, Addr: req.Addr}
	n.log.Infof("t4: adding %s (%s) to the Raft cluster as a learner", req.Name, req.Addr)
	return r.node.ProposeMembership(ctx, &pb.ConfChange{Type: pb.ConfChangeType_ConfChangeAddLearnerNode.Enum(), NodeId: &id, Context: m.Context()})
}

// raftMembershipChanged is raftnode's OnMembership: the leader rewrites the
// cluster record so joiners find the members.
func (n *Node) raftMembershipChanged(m raftnode.Membership) {
	n.log.Infof("t4: Raft membership: %d voters, %d learners", len(m.Voters), len(m.Learners))
	metrics.RaftMembers.WithLabelValues("voter").Set(float64(len(m.Voters)))
	metrics.RaftMembers.WithLabelValues("learner").Set(float64(len(m.Learners)))
	<-n.raft.started
	lead := n.raft.node.Leader()
	n.raftSetLeaderClient(lead)
	if lead == n.raft.id {
		go n.raftWriteRecord()
	}
}

// raftWriteRecord writes the membership this node has applied to the
// cluster record.
func (n *Node) raftWriteRecord() {
	r := n.raft
	r.recordMu.Lock()
	defer r.recordMu.Unlock()
	b, err := json.Marshal(recordOf(r.node.Membership()))
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(n.bgCtx, 30*time.Second)
	defer cancel()
	if err := r.store.Put(ctx, raftClusterKey, bytes.NewReader(b)); err != nil && n.bgCtx.Err() == nil {
		n.log.Warnf("t4: write %s: %v", raftClusterKey, err)
	}
}

// raftMembershipLoop runs on every node and acts while it leads: at most
// one membership change per tick.
func (n *Node) raftMembershipLoop(ctx context.Context) {
	r := n.raft
	t := time.NewTicker(raftMembershipTick)
	defer t.Stop()
	var (
		leading  bool
		start    time.Time
		lastSeen map[uint64]time.Time
		caughtUp uint64
	)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n.loadRole() != roleLeader {
			leading = false
			continue
		}
		now := time.Now()
		st := r.node.Status()
		if !leading {
			// No promotion before a position is sampled.
			leading, start, lastSeen, caughtUp = true, now, map[uint64]time.Time{}, 0
		}
		match := map[uint64]uint64{}
		for id, p := range st.Progress {
			match[id] = p.Match
			if p.RecentActive || id == r.id {
				lastSeen[id] = now
			}
		}
		cc, why := nextRaftMembership(r.id, r.node.Membership(), match, lastSeen, caughtUp, start, now)
		// Sampled after the decision: a learner is caught up once it holds
		// what was committed a tick earlier.
		caughtUp = st.GetCommit()
		if cc == nil {
			continue
		}
		n.log.Infof("t4: Raft membership: %s", why)
		if err := r.node.ProposeMembership(ctx, cc); err != nil {
			n.log.Warnf("t4: propose Raft membership change (%s): %v", why, err)
		}
	}
}

// nextRaftMembership returns the next membership change, and why, or nil.
// match holds how far the leader knows each member's log matches its own; lastSeen when the
// leader last heard each one since it started leading at start; caughtUp is
// what a learner must hold to be promoted, 0 for no promotion.
func nextRaftMembership(self uint64, cur raftnode.Membership, match map[uint64]uint64, lastSeen map[uint64]time.Time, caughtUp uint64, start, now time.Time) (*pb.ConfChange, string) {
	byID := func(ms []raftnode.Member) []raftnode.Member {
		out := slices.Clone(ms)
		slices.SortFunc(out, func(a, b raftnode.Member) int { return cmp.Compare(a.ID, b.ID) })
		return out
	}
	voters, learners := byID(cur.Voters), byID(cur.Learners)
	change := func(t pb.ConfChangeType, id uint64) *pb.ConfChange {
		return &pb.ConfChange{Type: t.Enum(), NodeId: &id}
	}

	// A caught-up learner becomes a voter.
	if len(voters) < maxVoters && caughtUp > 0 {
		for _, m := range learners {
			if match[m.ID] >= caughtUp {
				return change(pb.ConfChangeType_ConfChangeAddNode, m.ID), "promote " + m.Name + " to voter"
			}
		}
	}

	// A member gone for raftMemberTimeout is removed.
	gone := func(id uint64) bool {
		since := start
		if s, ok := lastSeen[id]; ok && s.After(since) {
			since = s
		}
		return id != self && now.Sub(since) >= raftMemberTimeout
	}
	for _, m := range learners {
		if gone(m.ID) {
			return change(pb.ConfChangeType_ConfChangeRemoveNode, m.ID), "remove learner " + m.Name
		}
	}
	if len(voters) > minAutoVoters {
		for _, m := range voters {
			if gone(m.ID) {
				return change(pb.ConfChangeType_ConfChangeRemoveNode, m.ID), "remove voter " + m.Name
			}
		}
	}
	return nil, ""
}
