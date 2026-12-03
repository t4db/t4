// Package raftnode runs Raft mode's consensus: etcd's Raft library, its log
// in internal/raftlog, and the peer.Raft stream between nodes. It hands
// committed entries to the caller in order and knows nothing of what they
// hold.
package raftnode

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"

	"github.com/t4db/t4/internal/raftlog"
)

// Config configures a Node.
type Config struct {
	// ID is this node's Raft ID; see ID.
	ID uint64
	// Peers maps the Raft ID of every member, this node included, to its
	// peer address. Membership is static.
	Peers map[uint64]string
	// Dir holds the Raft log.
	Dir string
	// Applied is the index of the last entry the caller applied before a
	// restart; entries up to it are not handed to Apply again.
	Applied uint64
	// Tick is the Raft tick; default 100 ms.
	Tick time.Duration
	// ElectionTicks is the election timeout in ticks; default 10.
	ElectionTicks int
	// Apply receives committed entries in log order, empty ones included
	// (a new leader's first entry). An error stops the node.
	Apply func([]*pb.Entry) error
	// OnLeader, if set, is told the leader and term whenever the leader
	// this node knows of changes (0 for none), before the entries of the
	// same Ready are applied. It runs on the Ready loop and must not block.
	OnLeader func(lead, term uint64)
	// ClientTLS secures connections to peers; nil means plaintext.
	ClientTLS credentials.TransportCredentials
	// Logger receives the Raft library's logs; nil means its default.
	Logger raft.Logger
}

// ID derives a Raft ID from a T4 node ID.
func ID(nodeID string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(nodeID))
	if id := h.Sum64(); id != 0 {
		return id
	}
	return 1
}

// Node is one member of a Raft mode cluster.
type Node struct {
	cfg   Config
	raft  raft.Node
	store *raftlog.Storage
	tr    *transport

	leader atomic.Uint64

	stopOnce sync.Once
	stopc    chan struct{}
	done     chan struct{}
	err      error // set before done closes
}

// Start opens the Raft log in cfg.Dir and starts the node.
func Start(cfg Config) (*Node, error) {
	if cfg.ID == 0 {
		return nil, errors.New("raftnode: ID is 0")
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("raftnode: ID %x is not among the peers", cfg.ID)
	}
	if cfg.Apply == nil {
		return nil, errors.New("raftnode: no Apply")
	}
	if cfg.Tick == 0 {
		cfg.Tick = 100 * time.Millisecond
	}
	if cfg.ElectionTicks == 0 {
		cfg.ElectionTicks = 10
	}
	voters := slices.Sorted(maps.Keys(cfg.Peers))
	store, err := raftlog.Open(cfg.Dir, voters)
	if err != nil {
		return nil, err
	}
	_, cs, _ := store.InitialState()
	if have := slices.Sorted(slices.Values(cs.GetVoters())); !slices.Equal(have, voters) {
		_ = store.Close()
		return nil, fmt.Errorf("raftnode: the Raft log's members %x differ from the configured %x", have, voters)
	}
	rc := &raft.Config{
		ID:                        cfg.ID,
		ElectionTick:              cfg.ElectionTicks,
		HeartbeatTick:             1,
		Storage:                   store,
		Applied:                   cfg.Applied,
		MaxSizePerMsg:             1 << 20,
		MaxInflightMsgs:           256,
		MaxUncommittedEntriesSize: 1 << 30,
		CheckQuorum:               true,
		PreVote:                   true,
		// A proposal carries what its leader prepared on its own state, so
		// one made on a node that is no longer leader must fail there, not
		// reach the new leader.
		DisableProposalForwarding: true,
		ReadOnlyOption:            raft.ReadOnlySafe,
		Logger:                    cfg.Logger,
	}
	n := &Node{
		cfg:   cfg,
		store: store,
		stopc: make(chan struct{}),
		done:  make(chan struct{}),
	}
	// The storage holds the membership, so a first start and a restart
	// are the same.
	n.raft = raft.RestartNode(rc)
	n.tr = newTransport(cfg.ID, cfg.Peers, cfg.ClientTLS, n.raft)
	go n.run()
	return n, nil
}

func (n *Node) run() {
	defer close(n.done)
	ticker := time.NewTicker(n.cfg.Tick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.raft.Tick()
		case rd := <-n.raft.Ready():
			if err := n.handle(rd); err != nil {
				n.err = err
				return
			}
			n.raft.Advance()
		case <-n.stopc:
			return
		}
	}
}

// handle persists, sends and applies one Ready, in that order: a message may
// promise what the log holds, so the log is synced first.
func (n *Node) handle(rd raft.Ready) error {
	if err := n.store.Save(rd.HardState, rd.Entries, rd.Snapshot); err != nil {
		return err
	}
	if rd.SoftState != nil && rd.Lead != n.leader.Swap(rd.Lead) && n.cfg.OnLeader != nil {
		n.cfg.OnLeader(rd.Lead, n.raft.Status().GetTerm())
	}
	n.tr.send(rd.Messages)
	if !raft.IsEmptySnap(rd.Snapshot) {
		// shortcut: no snapshots until a node can restore a checkpoint (phase 5).
		return fmt.Errorf("raftnode: snapshot at %d received; restoring one is not implemented", rd.Snapshot.GetMetadata().GetIndex())
	}
	for _, e := range rd.CommittedEntries {
		if e.GetType() != pb.EntryType_EntryNormal {
			return fmt.Errorf("raftnode: entry %d is a membership change; membership is static", e.GetIndex())
		}
	}
	if len(rd.CommittedEntries) > 0 {
		if err := n.cfg.Apply(rd.CommittedEntries); err != nil {
			return fmt.Errorf("raftnode: apply: %w", err)
		}
	}
	return nil
}

// Propose asks the cluster to commit data. It returns once this node, as
// leader, has it in its log, or an error if this node is not the leader;
// commit shows up in Apply.
func (n *Node) Propose(ctx context.Context, data []byte) error {
	return n.raft.Propose(ctx, data)
}

// StepRaft takes a message from a peer (peer.RaftHandler).
func (n *Node) StepRaft(ctx context.Context, data []byte) error {
	m := &pb.Message{}
	if err := proto.Unmarshal(data, m); err != nil {
		return fmt.Errorf("raftnode: decode message: %w", err)
	}
	if _, ok := n.cfg.Peers[m.GetFrom()]; !ok || m.GetTo() != n.cfg.ID {
		return fmt.Errorf("raftnode: message from %x to %x is not for this cluster", m.GetFrom(), m.GetTo())
	}
	err := n.raft.Step(ctx, m)
	if errors.Is(err, raft.ErrStopped) {
		return nil
	}
	return err
}

// Leader returns the Raft ID of the leader this node knows of, or 0.
func (n *Node) Leader() uint64 { return n.leader.Load() }

// Status returns the Raft library's view of this node.
func (n *Node) Status() raft.Status { return n.raft.Status() }

// Done is closed when the node stops, by Stop or on an error; Err says which.
func (n *Node) Done() <-chan struct{} { return n.done }

// Err returns the error that stopped the node, after Done is closed.
func (n *Node) Err() error {
	<-n.done
	return n.err
}

// Stop stops the node and closes the Raft log.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopc)
		<-n.done
		n.raft.Stop()
		n.tr.stop()
		_ = n.store.Close()
	})
}
