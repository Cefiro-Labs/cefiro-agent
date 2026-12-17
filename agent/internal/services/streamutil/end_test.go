package streamutil

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// endingAPI receives one CommandStream and reports how it ended. It answers
// the end only when told to.
type endingAPI struct {
	v1.UnimplementedAgentCommandServer
	received chan string
	ended    chan error
	answer   chan struct{}
}

func (s *endingAPI) CommandStream(stream v1.AgentCommand_CommandStreamServer) error {
	for {
		message, err := stream.Recv()
		if err != nil {
			s.ended <- err
			<-s.answer
			return nil
		}
		s.received <- message.CommandId
	}
}

func newEndingAPI(t *testing.T) (*endingAPI, *Manager[v1.CommandResult, v1.Command]) {
	t.Helper()
	api := &endingAPI{received: make(chan string, 8), ended: make(chan error, 1), answer: make(chan struct{})}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, api)
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///api", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close(); server.Stop(); listener.Close() })
	client := v1.NewAgentCommandClient(conn)
	manager := NewManager(func(ctx context.Context) (grpc.BidiStreamingClient[v1.CommandResult, v1.Command], error) {
		return client.CommandStream(ctx)
	}, 0)
	return api, manager
}

// readUntilEnd is the stream's reader, as the owning service runs it.
func readUntilEnd(stream grpc.BidiStreamingClient[v1.CommandResult, v1.Command]) <-chan error {
	done := make(chan error, 1)
	go func() {
		for {
			if _, err := stream.Recv(); err != nil {
				done <- err
				return
			}
		}
	}()
	return done
}

// End is how the agent leaves (agent-connection criterion 12): the API sees
// a half-close, not a reset, after the send in flight and before nothing
// else is sent; End returns once the API has answered; and the stream is
// never reopened.
func TestEndHalfClosesAfterTheSendsAndWaitsForTheAPI(t *testing.T) {
	api, manager := newEndingAPI(t)
	stream, err := manager.Open(t.Context())
	require.NoError(t, err)
	reader := readUntilEnd(stream)
	require.NoError(t, manager.Send(t.Context(), &v1.CommandResult{CommandId: "before"}))
	require.Equal(t, "before", <-api.received)

	ended := make(chan struct{})
	go func() { manager.End(context.Background()); close(ended) }()
	select {
	case err := <-api.ended:
		require.ErrorIs(t, err, io.EOF, "the API must see the agent's half-close, not a reset")
	case <-time.After(5 * time.Second):
		t.Fatal("the API never saw the stream end")
	}
	require.True(t, manager.Ending())
	sendCtx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	require.Error(t, manager.Send(sendCtx, &v1.CommandResult{CommandId: "after"}), "nothing is sent after the half-close")
	select {
	case <-ended:
		t.Fatal("End returned before the API answered")
	default:
	}

	close(api.answer)
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("End did not return once the API answered")
	}
	require.ErrorIs(t, <-reader, io.EOF)
	installed, _ := manager.Snapshot()
	require.Nil(t, installed)
	_, err = manager.Open(t.Context())
	require.ErrorIs(t, err, ErrSuperseded, "no stream opens after End")
	require.Empty(t, api.received)
}

// An API that never answers costs the shutdown at most End's budget; the
// stream is then reset. A second End waits for the first, and End without a
// stream returns at once.
func TestEndIsBounded(t *testing.T) {
	api, manager := newEndingAPI(t)
	defer close(api.answer)
	stream, err := manager.Open(t.Context())
	require.NoError(t, err)
	reader := readUntilEnd(stream)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	second := make(chan struct{})
	go func() {
		<-api.ended
		manager.End(context.Background())
		close(second)
	}()
	start := time.Now()
	manager.End(ctx)
	require.Less(t, time.Since(start), 5*time.Second)
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	select {
	case <-second:
	case <-time.After(5 * time.Second):
		t.Fatal("a second End did not return after the first")
	}
	select {
	case err := <-reader:
		require.False(t, errors.Is(err, io.EOF), "the unanswered stream is reset")
	case <-time.After(5 * time.Second):
		t.Fatal("the stream was not reset")
	}

	_, idle := newEndingAPI(t)
	start = time.Now()
	idle.End(t.Context())
	require.Less(t, time.Since(start), time.Second)
	_, err = idle.Open(t.Context())
	require.ErrorIs(t, err, ErrSuperseded)
}
