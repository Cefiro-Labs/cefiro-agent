package commandstream

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// leavingAPI accepts command streams; once the agent half-closes one, it
// still sends commands (late, or one list request without a delivery ID)
// before it ends the stream. Results submitted over SubmitCommandResult go to
// submitted.
type leavingAPI struct {
	v1.UnimplementedAgentCommandServer
	opened    atomic.Int32
	received  chan string
	ended     chan error
	late      []*v1.Command
	submitted chan *v1.CommandResult
}

func (s *leavingAPI) CommandStream(stream v1.AgentCommand_CommandStreamServer) error {
	s.opened.Add(1)
	if err := stream.Send(&v1.Command{Id: "server-ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}); err != nil {
		return err
	}
	for {
		message, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				late := s.late
				if late == nil {
					late = []*v1.Command{{Id: "late", Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: &v1.ListResourcesRequest{}}}}
				}
				for _, command := range late {
					_ = stream.Send(command)
				}
			}
			s.ended <- err
			return nil
		}
		s.received <- message.CommandId
	}
}

func (s *leavingAPI) SubmitCommandResult(_ context.Context, result *v1.CommandResult) (*v1.CommandResultReceipt, error) {
	s.submitted <- result
	return &v1.CommandResultReceipt{DeliveryId: result.ResultDeliveryId}, nil
}

// serveLeavingAPI serves api over an in-memory connection and returns a
// stream manager whose command stream is open and accepted.
func serveLeavingAPI(t *testing.T, api *leavingAPI) *StreamManager {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, api)
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///api", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close(); server.Stop(); listener.Close() })
	return testStreamManager(t, v1.NewAgentCommandClient(conn))
}

// The ordered shutdown's end of the command stream (lifecycle step 6): the API
// sees a half-close; a command it sends meanwhile is not started; the reader
// takes the end as the shutdown's, so nothing reconnects and the connection
// monitor hears of no disconnect.
func TestEndedCommandStreamStartsNothingAndIsNotReopened(t *testing.T) {
	api := &leavingAPI{received: make(chan string, 8), ended: make(chan error, 1)}
	sm := serveLeavingAPI(t, api)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sm.run.set(ctx)
	commands := make(chan receivedCommand, 4)
	sm.commandChan, sm.lanes.results = commands, make(chan outgoingResult, 4)
	var reconnects atomic.Int32
	sm.reconnector.Launch = func(func()) bool { reconnects.Add(1); return false }
	require.NoError(t, sm.createStream(sm.run.get()))
	sm.StartReceiving()
	require.Equal(t, "initial", <-api.received)
	require.Eventually(t, sm.IsStreamHealthy, 5*time.Second, 10*time.Millisecond, "the API's first message accepts the stream")

	requireCounted(t, metrics.DropCommand, "stopping", func() {
		sm.EndStream(t.Context())
		require.ErrorIs(t, <-api.ended, io.EOF)
		require.Eventually(t, func() bool {
			sm.receiverMu.Lock()
			defer sm.receiverMu.Unlock()
			return !sm.receiverActive
		}, 5*time.Second, 10*time.Millisecond, "the reader leaves once the API ended the stream")
	})
	require.Empty(t, commands, "a command that arrives after the half-close is not started")
	for len(sm.controlResults) > 0 {
		// Only the pong to the API's first ping: a command without a delivery
		// ID cannot be answered once End holds the send turn, so it is counted.
		require.Equal(t, "server-ping", (<-sm.controlResults).result.CommandId)
	}
	require.Zero(t, reconnects.Load())
	require.Zero(t, sm.reconnector.DownSince(), "the connection monitor finds the stream ended, not down")
	require.EqualValues(t, 1, api.opened.Load())
}

// A command the API sends between the agent's half-close and its own end of
// the stream is not started, and never left silent (agent-commands criterion
// 22): one with a delivery ID is answered over SubmitCommandResult, which End's
// hold on the stream's send turn does not block, and a mutation whose ID
// nothing holds is flagged mutation_not_started, so the API settles it as a
// confirmed rejection and its waiter stops holding the identity lease
// (agent-connection criterion 12). A duplicate of an ID in flight and a read
// claim nothing; a command without a delivery ID is counted as stopping; a
// ping needs no answer.
func TestCommandAfterHalfCloseIsAnsweredWithoutRunning(t *testing.T) {
	inFlight := admissionMutation("in-flight", time.Minute)
	inFlight.ResultDeliveryId = "delivery-in-flight-2"
	api := &leavingAPI{received: make(chan string, 8), ended: make(chan error, 1), submitted: make(chan *v1.CommandResult, 8),
		late: []*v1.Command{
			{Id: "server-ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}},
			admissionMutation("late-mutation", time.Minute),
			inFlight,
			admissionRead("late-read"),
			{Id: "late-unanswerable", Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: &v1.ListResourcesRequest{}}},
		}}
	sm := serveLeavingAPI(t, api)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sm.run.set(ctx)
	cp, _ := spyProcessor(ctx, &effectSpy{})
	cp.noteQueued(inFlight.Id) // its first delivery is still being processed
	sm.commands = cp
	commands := make(chan receivedCommand, 8)
	sm.commandChan, sm.lanes.results = commands, make(chan outgoingResult, 4)
	sm.reconnector.Launch = func(func()) bool { return false }
	require.NoError(t, sm.createStream(sm.run.get()))
	sm.StartReceiving()
	sm.StartSending()
	require.Equal(t, "initial", <-api.received)
	require.Eventually(t, sm.IsStreamHealthy, 5*time.Second, 10*time.Millisecond, "the API's first message accepts the stream")

	requireCounted(t, metrics.DropCommand, "stopping", func() {
		sm.EndStream(t.Context())
		require.ErrorIs(t, <-api.ended, io.EOF)
	})

	answers := map[string]*v1.CommandResult{}
	for len(answers) < 3 {
		select {
		case result := <-api.submitted:
			answers[result.CommandId] = result
		case <-time.After(5 * time.Second):
			t.Fatalf("answered only %v over SubmitCommandResult", answers)
		}
	}
	for _, want := range []struct {
		id, deliveryID string
		notStarted     bool
	}{
		{"late-mutation", "delivery-late-mutation", true},
		{"in-flight", "delivery-in-flight-2", false},
		{"late-read", "delivery-late-read", false},
	} {
		answer := answers[want.id]
		require.NotNil(t, answer, want.id)
		require.Equal(t, want.deliveryID, answer.ResultDeliveryId, want.id)
		require.Contains(t, answer.GetErrorResponse().GetError(), "agent shutting down", want.id)
		require.Equal(t, want.notStarted, answer.MutationNotStarted, want.id)
	}
	require.Empty(t, commands, "nothing received after the half-close is started")
	select {
	case extra := <-api.submitted:
		t.Fatalf("unexpected answer %s", extra.CommandId)
	case <-time.After(100 * time.Millisecond):
	}
}
