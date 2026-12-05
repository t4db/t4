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
// slow or unreachable peer never holds up the Ready loop.
type transport struct {
	node   raft.Node
	peers  map[uint64]*sender
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type sender struct {
	id   uint64
	conn *grpc.ClientConn
	q    chan outMsg
}

func newTransport(self uint64, addrs map[uint64]string, creds credentials.TransportCredentials, node raft.Node) *transport {
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	ctx, cancel := context.WithCancel(context.Background())
	t := &transport{node: node, peers: map[uint64]*sender{}, cancel: cancel}
	for id, addr := range addrs {
		if id == self {
			continue
		}
		// NewClient only fails on a malformed target; such a peer counts
		// as unreachable.
		conn, _ := grpc.NewClient(addr,
			grpc.WithTransportCredentials(creds),
			grpc.WithDefaultCallOptions(grpc.ForceCodec(peer.Codec{}), grpc.MaxCallSendMsgSize(math.MaxInt32)))
		s := &sender{id: id, conn: conn, q: make(chan outMsg, queueLen)}
		t.peers[id] = s
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			t.run(ctx, s)
		}()
	}
	return t
}

// send queues msgs. It marshals them here, in the Ready loop, because the
// library may reuse what they point to after Advance.
func (t *transport) send(msgs []*pb.Message) {
	for _, m := range msgs {
		s, ok := t.peers[m.GetTo()]
		if !ok {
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
	for _, s := range t.peers {
		if s.conn != nil {
			_ = s.conn.Close()
		}
	}
}

var errNoConn = errors.New("raftnode: no connection")
