package commandstream

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/instance"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type receiptTestServer struct {
	v1.UnimplementedAgentCommandServer
	calls atomic.Int32
	want  *v1.CommandResult
}

func (s *receiptTestServer) SubmitCommandResult(ctx context.Context, result *v1.CommandResult) (*v1.CommandResultReceipt, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if !proto.Equal(result, s.want) || len(md.Get("authorization")) != 1 || md.Get(agentwire.InstanceIDHeader)[0] != instance.ID() {
		return nil, status.Error(codes.InvalidArgument, "unexpected identity or changed result")
	}
	if s.calls.Add(1) == 1 {
		return nil, status.Error(codes.Unavailable, "receipt lost after receiving result")
	}
	return &v1.CommandResultReceipt{DeliveryId: result.ResultDeliveryId}, nil
}

func TestResultReceiptRetriesOverGRPCWithoutCommandStreamOrReexecution(t *testing.T) {
	executor := &countingAdmin{}
	processor := NewCommandProcessor(slog.Default(), nil, withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, executor, newRunContext(t.Context()))), newRunContext(t.Context()), commandQueues{})
	results := make(chan outgoingResult, 1)
	processor.commandChan, processor.resultChan = nil, results
	cmd := &v1.Command{Id: uuid.NewString(), ResultDeliveryId: uuid.NewString(), ResultDeadlineUnixMilli: time.Now().Add(5 * time.Second).UnixMilli(), Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "osd_set_flag", Args: map[string]string{"flag": "noout"}}}}
	processor.processCommand(cmd)
	result := (<-results).result
	handler := &receiptTestServer{want: result}
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, handler)
	listener := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); listener.Close() })
	// The bearer token and the instance identity come from the connection's
	// interceptors, on the connection saas.Dial builds.
	conn := dialBufconn(t, listener, &testTokens{token: "agent-token"})
	sm := testStreamManager(t, v1.NewAgentCommandClient(conn))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	input := make(chan outgoingResult, 1)
	input <- outgoingResult{result: result}
	done := make(chan struct{})
	go func() { defer close(done); sm.lanes.scheduleDeliveries(ctx, input, 1) }()
	require.Eventually(t, func() bool { return handler.calls.Load() == 2 }, 4*time.Second, time.Millisecond)
	cancel()
	<-done
	require.EqualValues(t, 2, handler.calls.Load(), "retry after lost receipt")
	require.EqualValues(t, 1, executor.calls.Load(), "result delivery must never run the mutation again")
	// Delivery IDs rotate independently of operation identity, including a replay
	// from the existing command ledger. The persisted outcome stays undecorated.
	cmd.ResultDeliveryId = uuid.NewString()
	processor.processCommand(cmd)
	replayed := (<-results).result
	require.Equal(t, cmd.ResultDeliveryId, replayed.ResultDeliveryId)
	require.EqualValues(t, 1, executor.calls.Load())
}

type unavailableReceiptClient struct {
	v1.AgentCommandClient
	calls atomic.Int32
}

func (c *unavailableReceiptClient) SubmitCommandResult(context.Context, *v1.CommandResult, ...grpc.CallOption) (*v1.CommandResultReceipt, error) {
	c.calls.Add(1)
	return nil, status.Error(codes.Unavailable, "offline")
}

func TestResultReceiptRetentionEndsAtCallerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &unavailableReceiptClient{}
		sm := testStreamManager(t, client)
		started := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		input := make(chan outgoingResult, 1)
		input <- outgoingResult{result: &v1.CommandResult{CommandId: "command", ResultDeliveryId: uuid.NewString(), ResultDeadlineUnixMilli: started.Add(20 * time.Second).UnixMilli()}}
		go sm.lanes.scheduleDeliveries(ctx, input, 1)
		time.Sleep(20 * time.Second)
		synctest.Wait()
		calls := client.calls.Load()
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, calls, client.calls.Load(), "no attempts after original deadline")
		require.Greater(t, calls, int32(1))
		require.Less(t, calls, int32(15), "retry budget must not hot-loop")
		cancel()
		synctest.Wait()
	})
}

func TestIncomingResultBudgetIgnoresAPIClockSkew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		commands := make(chan receivedCommand, 1)
		sm.commandChan = commands
		cmd := &v1.Command{Id: "command", ResultDeliveryId: uuid.NewString(), ResultDeadlineUnixMilli: time.Now().Add(-time.Hour).UnixMilli(), ResultRetryBudgetMillis: 60000, Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
		started := time.Now()
		require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), cmd))
		time.Sleep(10 * time.Second)
		received := <-commands
		require.Equal(t, started.Add(time.Minute).UnixMilli(), received.cmd.ResultDeadlineUnixMilli)
		require.Equal(t, 50*time.Second, time.Until(time.UnixMilli(received.cmd.ResultDeadlineUnixMilli)), "queue time must consume the budget")
		require.Equal(t, 50*time.Second, time.Until(received.deadline), "the monotonic deadline is the same instant")
		require.NotEqual(t, cmd.ResultDeadlineUnixMilli, received.cmd.ResultDeadlineUnixMilli)
	})
}

// The node's clock can step (NTP, a manual fix) while a command waits. Only
// the wall-clock copy of its local result deadline, the wire value, moves with
// it; the test moves that copy by hand, as a step would. A backward step must
// not let a queued mutation start after the API stopped waiting, and a
// forward step must not drop the result of a command that ran
// (agent-mutation-lifecycle criterion 30).
func TestLocalDeadlineIgnoresWallClockStep(t *testing.T) {
	receive := func(t *testing.T, sm *StreamManager, command *v1.Command) receivedCommand {
		t.Helper()
		routed := make(chan receivedCommand, 1)
		sm.commandChan = routed
		require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), command))
		return <-routed
	}
	t.Run("a backward step does not extend the deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			received := receive(t, testStreamManager(t, nil), admissionMutation("stepped", 10*time.Second))
			received.cmd.ResultDeadlineUnixMilli += (3 * time.Minute).Milliseconds() // The clock stepped back 3m.
			time.Sleep(11 * time.Second)                                             // Queued past the API's 10s wait.
			spy := &effectSpy{}
			cp, results := spyProcessor(ctx, spy)
			cp.processReceived(received)
			require.Empty(t, spy.snapshot(), "the mutation started after the API stopped waiting")
			require.Equal(t, resultDeadlinePassedMessage, (<-results).result.GetErrorResponse().GetError())
		})
	})
	t.Run("a backward step during the policy fence wait does not extend it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			spy := &effectSpy{}
			d := spyDispatcher(context.Background(), spy)
			d.policy.require = true
			held, err := d.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
			require.NoError(t, err)
			write := admissionMutation("fenced", 10*time.Second)
			write.ManagementMode, write.PolicyRevision = "imperative", 2
			received := localResultDeadline(write)
			received.cmd.ResultDeadlineUnixMilli += (3 * time.Minute).Milliseconds() // The clock stepped back 3m.
			done := make(chan *v1.CommandResult, 1)
			go func() { done <- d.dispatchReceived(received) }()

			time.Sleep(20 * time.Second) // The fence admits it after the deadline, before its 60s bound.
			synctest.Wait()
			held()
			require.Equal(t, resultDeadlinePassedMessage, (<-done).GetErrorResponse().GetError())
			require.Empty(t, spy.snapshot(), "the write started after the API stopped waiting")
		})
	})
	t.Run("the wall-clock copy still ends it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			// A suspend the monotonic clock did not count: the wall clock says
			// the API's wait is over.
			received := receive(t, testStreamManager(t, nil), admissionMutation("suspended", time.Minute))
			received.cmd.ResultDeadlineUnixMilli = time.Now().Add(-time.Second).UnixMilli()
			spy := &effectSpy{}
			cp, results := spyProcessor(ctx, spy)
			cp.processReceived(received)
			require.Empty(t, spy.snapshot())
			require.Equal(t, resultDeadlinePassedMessage, (<-results).result.GetErrorResponse().GetError())
		})
	})
	t.Run("a forward step does not drop a fresh result", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client := &receiptClient{err: status.Error(codes.Unavailable, "owner slow")}
			sm := testStreamManager(t, client)
			received := receive(t, sm, admissionRead("fresh"))                        // A 1m budget.
			received.cmd.ResultDeadlineUnixMilli -= (50 * time.Second).Milliseconds() // The clock stepped forward 50s.
			cp := NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(ctx))), newRunContext(ctx), commandQueues{})
			results := make(chan outgoingResult, 1)
			cp.commandChan, cp.resultChan = nil, results
			cp.processReceived(received)
			drops := commandDropDelta(t)
			go sm.lanes.scheduleDeliveries(ctx, results, 1)
			time.Sleep(20 * time.Second) // Past the stepped wall-clock deadline, within the budget.
			synctest.Wait()
			require.Empty(t, drops(), "a fresh result was dropped")

			client.mu.Lock()
			client.err = nil
			client.mu.Unlock()
			time.Sleep(time.Minute) // Past the budget: a result still held would be dropped now.
			synctest.Wait()
			require.Empty(t, drops(), "the result was delivered")
		})
	})
}
