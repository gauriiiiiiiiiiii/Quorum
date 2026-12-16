package real

import (
	"context"
	"log/slog"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/gauriiiiiiiiiiii/quorum/internal/raft"
	"github.com/gauriiiiiiiiiiii/quorum/internal/real/raftpb"
)

const (
	// outboxSize is how many messages may wait for a slow peer. More are
	// dropped, which Raft handles like any other lost message.
	outboxSize = 1024
	// maxMessageSize is far more than Raft ever sends at once: 1 MiB of entries,
	// or one larger entry, or a chunk of a snapshot.
	maxMessageSize = 16 << 20

	reconnectPause = 100 * time.Millisecond
)

// transport sends Raft messages over one gRPC stream per peer and direction.
type transport struct {
	raftpb.UnimplementedRaftServer
	log     *slog.Logger
	deliver func(raft.Message)
	outbox  map[raft.NodeID]chan raft.Message
	server  *grpc.Server
	done    context.Context
}

// startTransport serves on l and connects to the peers until ctx is done.
func startTransport(ctx context.Context, l net.Listener, id raft.NodeID, peers map[raft.NodeID]string,
	deliver func(raft.Message), log *slog.Logger) (*transport, error) {
	t := &transport{
		log: log, deliver: deliver, done: ctx,
		outbox: map[raft.NodeID]chan raft.Message{},
		server: grpc.NewServer(
			grpc.MaxRecvMsgSize(maxMessageSize),
			grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		),
	}
	raftpb.RegisterRaftServer(t.server, t)
	for peer, addr := range peers {
		if peer == id {
			continue
		}
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMessageSize)),
			// The default backoff grows to two minutes. A restarted peer should
			// get its heartbeats again much sooner than that.
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.5, Jitter: 0.2, MaxDelay: time.Second},
				MinConnectTimeout: time.Second,
			}),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 2 * time.Second}),
		)
		if err != nil {
			t.server.Stop()
			return nil, err
		}
		outbox := make(chan raft.Message, outboxSize)
		t.outbox[peer] = outbox
		go t.feed(peer, conn, outbox)
	}
	go t.server.Serve(l)
	return t, nil
}

// send queues a message and never blocks.
func (t *transport) send(m raft.Message) {
	select {
	case t.outbox[m.To] <- m:
	default:
	}
}

// feed moves messages from the outbox to the peer, reconnecting as needed.
func (t *transport) feed(peer raft.NodeID, conn *grpc.ClientConn, outbox <-chan raft.Message) {
	defer conn.Close()
	connected := false
	for t.done.Err() == nil {
		err := t.stream(conn, outbox, func() {
			if !connected {
				connected = true
				t.log.Info("connected to peer", "peer", peer)
			}
		})
		if connected && t.done.Err() == nil {
			connected = false
			t.log.Warn("lost connection to peer", "peer", peer, "err", err)
		}
		select {
		case <-t.done.Done():
		case <-time.After(reconnectPause):
		}
	}
}

// stream sends messages until the connection breaks.
func (t *transport) stream(conn *grpc.ClientConn, outbox <-chan raft.Message, onSent func()) error {
	ctx, cancel := context.WithCancel(t.done)
	defer cancel()
	stream, err := raftpb.NewRaftClient(conn).Deliver(ctx)
	if err != nil {
		return err
	}
	for {
		select {
		case <-stream.Context().Done():
			return context.Cause(stream.Context())
		case m := <-outbox:
			if err := stream.Send(toWire(m)); err != nil {
				return err
			}
			onSent()
		}
	}
}

// Deliver receives a peer's messages. It implements raftpb.RaftServer.
func (t *transport) Deliver(stream raftpb.Raft_DeliverServer) error {
	for {
		w, err := stream.Recv()
		if err != nil {
			return err
		}
		t.deliver(fromWire(w))
	}
}

func (t *transport) stop() { t.server.Stop() }
