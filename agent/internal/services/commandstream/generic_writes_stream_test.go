package commandstream

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

// openedStream is what the API sees when the agent opens CommandStream.
type openedStream struct {
	genericWrites bool
	authorization []string
}

// capabilityRecordingAPI records, for every CommandStream the agent opens,
// what the API reads from the stream's incoming metadata, then accepts it.
// It ends the first stream as a rolling deploy does, once the agent's first
// message arrived, so the reconnector opens another.
type capabilityRecordingAPI struct {
	v1.UnimplementedAgentCommandServer
	mu     sync.Mutex
	opens  []openedStream
	opened chan struct{}
}

func (s *capabilityRecordingAPI) CommandStream(stream v1.AgentCommand_CommandStreamServer) error {
	md, _ := metadata.FromIncomingContext(stream.Context())
	s.mu.Lock()
	s.opens = append(s.opens, openedStream{
		genericWrites: agentwire.HasCommandCapability(stream.Context(), v1.CapabilityGenericWritesV2),
		authorization: md.Get("authorization"),
	})
	first := len(s.opens) == 1
	s.mu.Unlock()
	s.opened <- struct{}{}
	if err := stream.Send(&v1.Command{Id: "accepted", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}); err != nil {
		return err
	}
	if first {
		if _, err := stream.Recv(); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "API replica shutting down")
	}
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
	}
}

func (s *capabilityRecordingAPI) snapshot() []openedStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]openedStream(nil), s.opens...)
}

// The API converts a legacy write to its generic form only on a CommandStream
// whose agent advertised generic-writes-v2 when it opened it, and reads that
// from the stream's incoming metadata. The agent advertises it on every
// stream it opens, the first and every reopen by the reconnector, next to
// its bearer token: the capability is added to the stream's context, and the
// connection's interceptors (saas.Dial) add the bearer beside it, never
// replacing it (docs/specs/kubernetes-writes.md, criterion 48).
func TestEveryOpenedCommandStreamAdvertisesGenericWritesV2(t *testing.T) {
	api := &capabilityRecordingAPI{opened: make(chan struct{}, 4)}
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, api)
	listener := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	defer listener.Close()
	conn := dialBufconn(t, listener, &testTokens{token: "agent-token"})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sm := testStreamManager(t, v1.NewAgentCommandClient(conn))
	sm.run.set(ctx)
	sm.wg = &background.Group{}
	sm.reconnector.InitialSpread = -1
	defer func() { cancel(); sm.CloseStream(); _ = sm.wg.Wait(context.Background()) }()
	awaitOpen := func(which string) {
		t.Helper()
		select {
		case <-api.opened:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s stream never reached the API", which)
		}
	}

	require.NoError(t, sm.createStream(sm.run.get()))
	_, generation := sm.mgr.Snapshot()
	sm.StartReceiving()
	awaitOpen("first")
	// The API ended the first stream; the reconnector reopens it.
	awaitOpen("reopened")
	require.Eventually(t, func() bool { return !sm.mgr.IsCurrentGeneration(generation) && sm.IsStreamHealthy() }, 5*time.Second, time.Millisecond)

	opens := api.snapshot()
	require.Len(t, opens, 2)
	for i, open := range opens {
		require.Truef(t, open.genericWrites, "stream %d opened without generic-writes-v2", i+1)
		require.Equalf(t, []string{"Bearer agent-token"}, open.authorization, "stream %d lost its bearer", i+1)
	}
}
