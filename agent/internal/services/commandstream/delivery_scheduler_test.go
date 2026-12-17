package commandstream

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

type selectiveDeliveryClient struct {
	v1.AgentCommandClient
	delivered chan string
	active    atomic.Int32
	maximum   atomic.Int32
}

func (c *selectiveDeliveryClient) SubmitCommandResult(ctx context.Context, r *v1.CommandResult, _ ...grpc.CallOption) (*v1.CommandResultReceipt, error) {
	n := c.active.Add(1)
	defer c.active.Add(-1)
	for old := c.maximum.Load(); n > old && !c.maximum.CompareAndSwap(old, n); old = c.maximum.Load() {
		// Retry with the latest maximum when another delivery wins the CAS.
	}
	if r.CommandId != "healthy" {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
			return nil, status.Error(codes.Unavailable, "owner unavailable")
		}
	}
	c.delivered <- r.CommandId
	return &v1.CommandResultReceipt{DeliveryId: r.ResultDeliveryId}, nil
}

func TestDeliverySchedulerIsolatesFailingOwnersAndTelemetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := &selectiveDeliveryClient{delivered: make(chan string, 1)}
		sm := testStreamManager(t, client)
		sm.run.set(ctx)
		sm.wg = &background.Group{}
		input := make(chan outgoingResult, 6)
		telemetry := make(chan *v1.CommandResult, 1)
		sm.lanes.results = input
		sm.lanes.telemetry = telemetry
		stream := &sendRecorderStream{sent: make(chan *v1.CommandResult, 1)}
		installStream(t, sm, stream)
		for i := 0; i < 4; i++ {
			input <- outgoingResult{result: &v1.CommandResult{CommandId: fmt.Sprint(i), ResultDeliveryId: fmt.Sprint(i), ResultDeadlineUnixMilli: time.Now().Add(2 * time.Minute).UnixMilli()}}
		}
		input <- outgoingResult{result: &v1.CommandResult{CommandId: "healthy", ResultDeliveryId: "healthy", ResultDeadlineUnixMilli: time.Now().Add(20 * time.Second).UnixMilli()}}
		sm.StartSending()
		synctest.Wait()
		telemetry <- &v1.CommandResult{CommandId: "telemetry"}
		synctest.Wait()
		require.Equal(t, "telemetry", (<-stream.sent).CommandId)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		select {
		case got := <-client.delivered:
			require.Equal(t, "healthy", got)
		default:
			t.Fatal("healthy owner starved behind retries")
		}
		require.LessOrEqual(t, client.maximum.Load(), int32(4))
		cancel()
		_ = sm.wg.Wait(context.Background())
		require.Zero(t, client.active.Load(), "shutdown drains active attempts")
	})
}

func TestControlReaderStaysResponsiveWithFullResultQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		results := make(chan outgoingResult, 1)
		results <- outgoingResult{result: &v1.CommandResult{CommandId: "full"}}
		sm.lanes.results = results
		now := time.Now()
		require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), &v1.Command{Id: "ping", ResultDeliveryId: "receipt", ResultRetryBudgetMillis: 60000, Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}))
		require.Equal(t, now, time.Now(), "reader must not wait for result admission")
		require.Equal(t, "ping", (<-sm.controlResults).result.CommandId)
		shutdown := make(chan struct{})
		sm.controlHandler = func(receivedCommand) { close(shutdown) }
		require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), &v1.Command{Payload: &v1.Command_ShutdownNotification{ShutdownNotification: &v1.ShutdownNotification{}}}))
		<-shutdown
	})
}

// A control reply the full queue cannot hold retires the current generation
// at once; the reader is not blocked and keeps draining.
func TestControlCapacityExhaustionRetiresStreamWithoutWaiting(t *testing.T) {
	sm := testStreamManager(t, nil)
	for i := 0; i < cap(sm.controlResults); i++ {
		sm.controlResults <- outgoingResult{result: &v1.CommandResult{}}
	}
	var recovery bool
	sm.reconnector.Launch = func(func()) bool { recovery = true; return false }
	require.True(t, sm.queueControlResult(t.Context(), currentGeneration(sm), outgoingResult{result: &v1.CommandResult{CommandId: "overflow"}}), "the reader keeps draining")
	require.True(t, recovery)
}

func TestControlDeliveryHasCapacityWhileNormalAttemptsAreBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client := &selectiveDeliveryClient{delivered: make(chan string, 1)}
		sm := testStreamManager(t, client)
		sm.run.set(ctx)
		sm.wg = &background.Group{}
		input := make(chan outgoingResult, 4)
		sm.lanes.results = input
		for i := 0; i < 4; i++ {
			input <- outgoingResult{result: &v1.CommandResult{CommandId: fmt.Sprint(i), ResultDeliveryId: fmt.Sprint(i), ResultDeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli()}}
		}
		sm.StartSending()
		synctest.Wait()
		require.EqualValues(t, 4, client.active.Load())
		require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), &v1.Command{Id: "healthy", ResultDeliveryId: "control", ResultRetryBudgetMillis: 10000, Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}))
		synctest.Wait()
		select {
		case <-client.delivered:
		default:
			t.Fatal("normal result RPCs exhausted control capacity")
		}
		cancel()
		_ = sm.wg.Wait(context.Background())
		require.Zero(t, client.active.Load())
	})
}

// largeResult is a delivery-ID result carrying logs, as big as a list result
// at its 8 MiB cap.
func largeResult(id, logs string) outgoingResult {
	return outgoingResult{result: &v1.CommandResult{CommandId: id, ResultDeliveryId: id, ResultDeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli(),
		Payload: &v1.CommandResult_GetLogsResponse{GetLogsResponse: &v1.GetLogsResponse{Logs: logs}}}}
}

func attempted(client *receiptClient, id string) bool {
	for _, r := range client.results() {
		if r.CommandId == id {
			return true
		}
	}
	return false
}

// A result larger than the room left under the byte budget is admitted: the
// budget closes admission, it never drops a result. Seven list results wait
// for receipts (56 MiB) when an 8.5 MiB result arrives; it used to be dropped
// at once as delivery_failed although the lane had room seconds later.
func TestDeliveryAdmitsResultLargerThanRemainingRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &receiptClient{err: status.Error(codes.Unavailable, "owner slow")}
		sm := testStreamManager(t, client)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		input := make(chan outgoingResult, 8)
		list := strings.Repeat("x", 8<<20)
		for i := range 7 {
			input <- largeResult(fmt.Sprint(i), list)
		}
		input <- largeResult("big", strings.Repeat("y", 8<<20+512<<10))
		drops := commandDropDelta(t)
		go sm.lanes.scheduleDeliveries(ctx, input, 4)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Empty(t, drops(), "a result larger than the remaining room was dropped")
		require.True(t, attempted(client, "big"), "the larger result is delivered like any other")
	})
}

// Once the retained bytes reach the budget, admission closes: the next result
// waits in its producer's queue, not dropped, and is admitted once retained
// results leave.
func TestDeliveryClosesAdmissionAtBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &receiptClient{err: status.Error(codes.Unavailable, "owner slow")}
		sm := testStreamManager(t, client)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		input := make(chan outgoingResult, 9)
		list := strings.Repeat("x", 8<<20)
		for i := range 8 { // 8 × (8 MiB + framing): one result over the budget
			input <- largeResult(fmt.Sprint(i), list)
		}
		input <- outgoingResult{result: &v1.CommandResult{CommandId: "small", ResultDeliveryId: "small", ResultDeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli()}}
		drops := commandDropDelta(t)
		go sm.lanes.scheduleDeliveries(ctx, input, 4)
		synctest.Wait()
		require.Len(t, input, 1, "admission closes once the retained bytes reach the budget")
		require.Empty(t, drops())

		client.mu.Lock()
		client.err = nil // Receipts arrive: the retained results leave.
		client.mu.Unlock()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Empty(t, input)
		require.True(t, attempted(client, "small"))
		require.Empty(t, drops())
	})
}
