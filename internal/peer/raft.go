package peer

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
)

// RaftMsg carries one marshalled raftpb.Message between Raft mode nodes. The
// codec sends Data as is.
type RaftMsg struct {
	Data []byte
}

// RaftHandler takes the Raft messages a peer sends.
type RaftHandler interface {
	StepRaft(ctx context.Context, data []byte) error
}

const raftSendMethod = "/peer.Raft/Send"

var raftServiceDesc = grpc.ServiceDesc{
	ServiceName: "peer.Raft",
	HandlerType: (*RaftHandler)(nil),
	Streams: []grpc.StreamDesc{
		{StreamName: "Send", Handler: raftSendHandler, ClientStreams: true},
	},
	Metadata: "peer/peer.proto",
}

// RegisterRaftServer registers h with a grpc.Server, which must use Codec.
func RegisterRaftServer(s *grpc.Server, h RaftHandler) {
	s.RegisterService(&raftServiceDesc, h)
}

// raftSendHandler steps every message of the stream until the sender closes
// it. A message the handler refuses ends the stream; the sender reopens it.
func raftSendHandler(srv interface{}, stream grpc.ServerStream) error {
	h := srv.(RaftHandler)
	for {
		m := new(RaftMsg)
		if err := stream.RecvMsg(m); err != nil {
			if errors.Is(err, io.EOF) {
				return stream.SendMsg(&RaftMsg{})
			}
			return err
		}
		if err := h.StepRaft(stream.Context(), m.Data); err != nil {
			return err
		}
	}
}

// RaftSendClient is the sending side of a Raft stream.
type RaftSendClient interface {
	Send(data []byte) error
	grpc.ClientStream
}

type raftSendClient struct{ grpc.ClientStream }

func (c *raftSendClient) Send(data []byte) error { return c.SendMsg(&RaftMsg{Data: data}) }

// NewRaftStream opens a Raft stream to the peer behind cc, which must use
// Codec.
func NewRaftStream(ctx context.Context, cc grpc.ClientConnInterface, opts ...grpc.CallOption) (RaftSendClient, error) {
	s, err := cc.NewStream(ctx, &raftServiceDesc.Streams[0], raftSendMethod, opts...)
	if err != nil {
		return nil, err
	}
	return &raftSendClient{s}, nil
}
