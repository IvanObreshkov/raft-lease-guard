package transport

import (
	"context"
	"errors"
	"fmt"

	"github.com/IvanObreshkov/raft-lease-guard/internal/raft/core"
	raftpb "github.com/IvanObreshkov/raft-lease-guard/internal/raft/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

type gRPCInboundTransport struct {
	raftpb.UnimplementedRaftRPCServer
	grpcServer *grpc.Server
	inbound    chan *raftpb.RaftMessage
}

// Send handles incoming RaftRPC messages from peers and forwards them to the inbound channel.
func (t *gRPCInboundTransport) Send(ctx context.Context, msg *raftpb.RaftMessage) (*emptypb.Empty, error) {
	select {
	case t.inbound <- msg:
		return &emptypb.Empty{}, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

// Inbound returns the channel of messages received from peers.
func (t *gRPCInboundTransport) Inbound() <-chan *raftpb.RaftMessage {
	return t.inbound
}

// NewGRPCInboundTransport creates a gRPC server registered to receive RaftRPC messages.
func NewGRPCInboundTransport(inboundChannelSize int) *gRPCInboundTransport {
	transport := &gRPCInboundTransport{
		grpcServer: grpc.NewServer(),
		inbound:    make(chan *raftpb.RaftMessage, inboundChannelSize),
	}
	raftpb.RegisterRaftRPCServer(transport.grpcServer, transport)

	return transport
}

type gRPCOutboundTransport struct {
	selfID core.ServerID
	peers  map[core.ServerID]*grpc.ClientConn
}

// NewGRPCOutboundTransport creates lazy gRPC client connections for each peer address.
func NewGRPCOutboundTransport(selfID core.ServerID, addresses map[core.ServerID]string) (*gRPCOutboundTransport, error) {
	peers := make(map[core.ServerID]*grpc.ClientConn, len(addresses))
	for id, address := range addresses {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, fmt.Errorf("create client for server %d at %s: %w", id, address, err)
		}

		peers[id] = conn
	}

	return &gRPCOutboundTransport{selfID: selfID, peers: peers}, nil
}

// Dispatch sends msg to the peer in msg.To. Messages addressed to selfID are ignored.
func (t *gRPCOutboundTransport) Dispatch(ctx context.Context, msg *raftpb.RaftMessage) error {
	to := core.ServerID(msg.GetTo())
	if to == t.selfID {
		return nil
	}

	conn, ok := t.peers[to]
	if !ok {
		return fmt.Errorf("no peer with ID %d", to)
	}

	_, err := raftpb.NewRaftRPCClient(conn).Send(ctx, msg)

	return err
}

// Close closes all peer connections.
func (t *gRPCOutboundTransport) Close() error {
	var closeErrors []error
	for id, conn := range t.peers {
		if err := conn.Close(); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("close connection to server %d: %w", id, err))
		}
	}

	return errors.Join(closeErrors...)
}

// GRPCTransport implements raft.Transport over gRPC.
type GRPCTransport struct {
	*gRPCInboundTransport
	*gRPCOutboundTransport
}

// NewGRPCTransport creates a GRPCTransport for selfID with connections to the given peer addresses.
// The embedded gRPC server must still be started on a listener before peers can send messages.
func NewGRPCTransport(
	selfID core.ServerID,
	inboundChannelSize int,
	addresses map[core.ServerID]string,
) (*GRPCTransport, error) {
	outbound, err := NewGRPCOutboundTransport(selfID, addresses)
	if err != nil {
		return nil, err
	}

	return &GRPCTransport{
		gRPCInboundTransport:  NewGRPCInboundTransport(inboundChannelSize),
		gRPCOutboundTransport: outbound,
	}, nil
}

// Close stops the gRPC server and closes all outbound peer connections.
func (t *GRPCTransport) Close() error {
	t.grpcServer.Stop()

	return t.gRPCOutboundTransport.Close()
}
