package raftnode

import (
	"context"
	"errors"
	"math"
	"sync"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/t4db/t4/internal/peer"
)

// queueLen is how many messages wait for a slow peer before new ones are
// dropped; Raft resends what it needs.
const queueLen = 4096

type outMsg struct {
	data []byte
	snap bool
}

// transport sends Raft messages, one stream and one goroutine per peer, so a
// slow or unreachable peer never holds up the Ready loop. Peers come and go
// with membership changes.
type transport struct {
	self  uint64
	creds credentials.TransportCredentials
	node  raft.Node
	ctx   context.Context

	mu     sync.Mutex
	peers  map[uint64]*sender
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type sender struct {
	id     uint64
	addr   string
	conn   *grpc.ClientConn
	q      chan outMsg
	cancel context.CancelFunc
}

func newTransport(self uint64, creds credentials.TransportCredentials, node raft.Node) *transport {
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &transport{self: self, creds: creds, node: node, ctx: ctx, peers: map[uint64]*sender{}, cancel: cancel}
}

// setAddr sends id's messages to addr from now on.
func (t *transport) setAddr(id uint64, addr string) {
	if id == t.self || addr == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if s, ok := t.peers[id]; ok {
		if s.addr == addr {
			return
		}
		t.stopSender(s)
	}
	// NewClient only fails on a malformed target; such a peer counts as
	// unreachable.
	conn, _ := grpc.NewClient(addr,
		grpc.WithTransportCredentials(t.creds),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(peer.Codec{}), grpc.MaxCallSendMsgSize(math.MaxInt32)))
	ctx, cancel := context.WithCancel(t.ctx)
	s := &sender{id: id, addr: addr, conn: conn, q: make(chan outMsg, queueLen), cancel: cancel}
	t.peers[id] = s
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.run(ctx, s)
		if s.conn != nil {
			_ = s.conn.Close()
		}
	}()
}

// remove stops sending to id.
func (t *transport) remove(id uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s, ok := t.peers[id]; ok {
		t.stopSender(s)
	}
}

func (t *transport) stopSender(s *sender) {
	s.cancel()
	delete(t.peers, s.id)
}

// send queues msgs. It marshals them here, in the Ready loop, because the
// library may reuse what they point to after Advance.
func (t *transport) send(msgs []*pb.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range msgs {
		s, ok := t.peers[m.GetTo()]
		if !ok {
			// No address yet: a member the log has not named.
			t.node.ReportUnreachable(m.GetTo())
			continue
		}
		snap := m.GetType() == pb.MessageType_MsgSnap
		data, err := proto.Marshal(m)
		if err == nil {
			select {
			case s.q <- outMsg{data: data, snap: snap}:
				continue
			default:
			}
		}
		t.node.ReportUnreachable(s.id)
		if snap {
			t.node.ReportSnapshot(s.id, raft.SnapshotFailure)
		}
	}
}

func (t *transport) run(ctx context.Context, s *sender) {
	var stream peer.RaftSendClient
	for {
		var m outMsg
		select {
		case <-ctx.Done():
			return
		case m = <-s.q:
		}
		err := errNoConn
		if s.conn != nil {
			if stream == nil {
				stream, err = peer.NewRaftStream(ctx, s.conn)
			}
			if stream != nil {
				err = stream.Send(m.data)
			}
		}
		if err != nil {
			if stream != nil {
				// A failed Send ends the stream; RecvMsg returns its
				// status and frees it. The next message opens a new one.
				_ = stream.RecvMsg(new(peer.RaftMsg))
				stream = nil
			}
			t.node.ReportUnreachable(s.id)
			if m.snap {
				t.node.ReportSnapshot(s.id, raft.SnapshotFailure)
			}
			continue
		}
		if m.snap {
			t.node.ReportSnapshot(s.id, raft.SnapshotFinish)
		}
	}
}

func (t *transport) stop() {
	t.cancel()
	t.wg.Wait()
}

var errNoConn = errors.New("raftnode: no connection")
