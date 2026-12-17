package commandstream

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// A Kubernetes write that waited at the policy fence past its local result
// deadline is not started: the API has already recorded it as unknown.
func TestFenceWaitPastResultDeadlineNeverStartsWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spy := &effectSpy{}
		d := spyDispatcher(context.Background(), spy)
		d.policy.require = true
		held, err := d.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
		require.NoError(t, err)

		cmd := fuzzCommand(5, "Deployment", "api", "ns", "apps", "", "", false, false)
		cmd.ManagementMode, cmd.PolicyRevision = "imperative", 2
		cmd.ResultDeliveryId, cmd.ResultRetryBudgetMillis = "delivery", 10_000
		cmd.ResultDeadlineUnixMilli = time.Now().Add(10 * time.Second).UnixMilli()
		done := make(chan *v1.CommandResult, 1)
		go func() { done <- d.Dispatch(cmd) }()

		time.Sleep(20 * time.Second) // Fence admits after the deadline, before its 60s bound.
		synctest.Wait()
		held()
		result := <-done
		require.Equal(t, resultDeadlinePassedMessage, result.GetErrorResponse().GetError())
		require.False(t, result.MutationNotStarted, "criterion 30: the flag stays false")
		require.Empty(t, spy.snapshot(), "the write must not start")
	})
}

// abandonedMetric is a collector whose cefiro_storage_agent_command_handlers_abandoned_total
// a test reads, by handler type, through abandoned.
type abandonedMetric struct {
	collector *metrics.Collector
	g         *metricstest.Gatherer
}

func newAbandonedMetric(t *testing.T) abandonedMetric {
	t.Helper()
	collector, g := metricstest.New(t)
	return abandonedMetric{collector: collector, g: g}
}

func (m abandonedMetric) abandoned(t *testing.T) map[string]int64 {
	t.Helper()
	counts := map[string]int64{}
	for handler, n := range m.g.By("cefiro_storage_agent_command_handlers_abandoned_total", "type") {
		counts[handler] = int64(n)
	}
	return counts
}

// A handler still running at the 3m bound is abandoned and counted in
// cefiro_storage_agent_command_handlers_abandoned_total under its command type; one
// instant earlier nothing is counted (criteria 17 and 29).
func TestAbandonedHandlerIsCountedInMetric(t *testing.T) {
	metric := newAbandonedMetric(t)
	synctest.Test(t, func(t *testing.T) {
		spy := &effectSpy{enter: make(chan struct{}), release: make(chan struct{})}
		defer close(spy.release)
		d := spyDispatcher(context.Background(), spy)
		d.metrics = metric.collector
		start := time.Now()
		done := make(chan *v1.CommandResult, 1)
		go func() { done <- d.Dispatch(fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false)) }()
		<-spy.enter
		time.Sleep(3*time.Minute - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, done, "abandoned before its 3m bound")
		require.Empty(t, metric.abandoned(t))

		result := <-done
		require.Equal(t, 3*time.Minute, time.Since(start))
		require.Contains(t, result.GetErrorResponse().GetError(), "abandoned")
		require.Equal(t, map[string]int64{"generic_delete_resource": 1}, metric.abandoned(t))
	})
}

// Stopping the agent cancels the handler context. That is not a handler that
// outlived its bound: the answer says the agent is stopping and the outcome is
// unknown, and cefiro_storage_agent_command_handlers_abandoned_total is untouched
// (criterion 36).
func TestStopIsNotCountedAsAbandonment(t *testing.T) {
	metric := newAbandonedMetric(t)
	ctx, cancel := context.WithCancel(context.Background())
	spy := &effectSpy{enter: make(chan struct{}), release: make(chan struct{})}
	defer close(spy.release)
	d := spyDispatcher(ctx, spy)
	d.metrics = metric.collector
	done := make(chan *v1.CommandResult, 1)
	go func() { done <- d.Dispatch(fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false)) }()
	<-spy.enter
	cancel()
	result := <-done
	require.Equal(t, stoppingResultMessage, result.GetErrorResponse().GetError())
	require.NotContains(t, result.GetErrorResponse().GetError(), "abandoned")
	require.False(t, result.MutationNotStarted)
	require.Empty(t, metric.abandoned(t))
	require.Equal(t, "error", commandOutcome(result))
}

// receiptClient answers SubmitCommandResult with err (nil = receipt) and
// records every result it was handed.
type receiptClient struct {
	v1.AgentCommandClient
	err  error
	mu   sync.Mutex
	seen []*v1.CommandResult
}

func (c *receiptClient) SubmitCommandResult(_ context.Context, r *v1.CommandResult, _ ...grpc.CallOption) (*v1.CommandResultReceipt, error) {
	c.mu.Lock()
	c.seen = append(c.seen, r)
	c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	return &v1.CommandResultReceipt{DeliveryId: r.ResultDeliveryId}, nil
}

func (c *receiptClient) results() []*v1.CommandResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*v1.CommandResult(nil), c.seen...)
}

// Results the scheduler still holds when it stops are counted with reason
// stopping, never dropped silently (criterion 14).
func TestStopCountsWaitingDeliveries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lanes, _, _, _ := testResultLanes(t, &fakeResultPort{submitErr: status.Error(codes.Unavailable, "owner down")})
		ctx, cancel := context.WithCancel(t.Context())
		input := make(chan outgoingResult, 6)
		for _, id := range []string{"a", "b", "c", "d", "e", "f"} {
			input <- outgoingResult{result: &v1.CommandResult{CommandId: id, ResultDeliveryId: id, ResultDeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli()}}
		}
		drops := commandDropDelta(t)
		done := make(chan struct{})
		go func() { defer close(done); lanes.scheduleDeliveries(ctx, input, 2) }()
		time.Sleep(500 * time.Millisecond) // First attempts failed; all wait in backoff.
		synctest.Wait()
		require.Empty(t, drops())
		cancel()
		<-done
		require.Equal(t, map[string]float64{"stopping": 6}, drops())
	})
}

// A result larger than the API's receive limit is replaced by an error with
// the same delivery identity, and a ResourceExhausted answer is terminal.
func TestOversizedResultReplacedNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &receiptClient{}
		sm := testStreamManager(t, client)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		input := make(chan outgoingResult, 2)
		big := &v1.CommandResult{CommandId: "big", ResultDeliveryId: "big-delivery", MutationNotStarted: true,
			ResultDeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli(),
			Payload:                 &v1.CommandResult_GetLogsResponse{GetLogsResponse: &v1.GetLogsResponse{Logs: strings.Repeat("x", 17<<20)}}}
		input <- outgoingResult{result: big}
		drops := commandDropDelta(t)
		go sm.lanes.scheduleDeliveries(ctx, input, 2)
		synctest.Wait()
		seen := client.results()
		require.Len(t, seen, 1)
		require.Equal(t, "big", seen[0].CommandId)
		require.Equal(t, "big-delivery", seen[0].ResultDeliveryId)
		require.Contains(t, seen[0].GetErrorResponse().GetError(), "exceeds transport limit")
		require.False(t, seen[0].MutationNotStarted)
		require.Less(t, proto.Size(seen[0]), 1<<10)

		client.mu.Lock()
		client.err = status.Error(codes.ResourceExhausted, "grpc: received message larger than max")
		client.mu.Unlock()
		input <- outgoingResult{result: &v1.CommandResult{CommandId: "edge", ResultDeliveryId: "edge", ResultDeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli()}}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		require.Len(t, client.results(), 2, "ResourceExhausted is not retried")
		require.Equal(t, map[string]float64{"delivery_failed": 1}, drops(), "only the refused result is given up")
	})
}

// A pong that finds the control queue full is dropped and counted. The stream
// is not retired: a reconnect cannot make the queue drain faster.
func TestFullControlQueueDropsPongWithoutReconnect(t *testing.T) {
	sm := testStreamManager(t, nil)
	for i := 0; i < cap(sm.controlResults); i++ {
		sm.controlResults <- outgoingResult{result: &v1.CommandResult{}}
	}
	var recovery atomic.Bool
	sm.reconnector.Launch = func(func()) bool { recovery.Store(true); return false }
	ping := &v1.Command{Id: "server-ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}
	drops := commandDropDelta(t)
	require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), ping), "the reader keeps going")
	require.False(t, recovery.Load(), "a dropped pong never triggers a reconnect")
	require.Equal(t, map[string]float64{"pong_queue_full": 1}, drops())
	// A saturation rejection that cannot be admitted still retires the stream;
	// the reader keeps draining.
	require.True(t, sm.rejectSaturatedCommand(context.Background(), currentGeneration(sm), receivedCommand{cmd: &v1.Command{Id: "busy"}}))
	require.True(t, recovery.Load())
	require.Equal(t, map[string]float64{"pong_queue_full": 1, "result_queue_saturated": 1}, drops())
}

// A shutdown notification schedules a restart after its grace period. Once a
// newer command stream generation is accepted (the agent reconnected to
// another replica), the pending restart is cancelled.
func TestShutdownNotificationCancelledByReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, _ := testCommandStreamService(t)
		restarts := make(chan string, 2)
		svc.commandDispatcher.shutdown.restart = func(reason string) { restarts <- reason }
		notice := &v1.ShutdownNotification{Reason: "api_shutdown", GracePeriodSeconds: 30}

		require.NotNil(t, svc.commandDispatcher.HandleShutdownNotification("first", notice).GetShutdownAcknowledgment())
		time.Sleep(10 * time.Second)
		svc.streamManager.notifyCommandStreamAccepted(t.Context()) // reconnected
		time.Sleep(30 * time.Second)
		synctest.Wait()
		require.Empty(t, restarts, "a reconnect cancels the pending restart")

		// Without a reconnect the restart still happens.
		svc.commandDispatcher.HandleShutdownNotification("second", notice)
		time.Sleep(31 * time.Second)
		synctest.Wait()
		require.Len(t, restarts, 1)
	})
}

// blockingOpenClient holds CommandStream open until released.
type blockingOpenClient struct {
	v1.AgentCommandClient
	stream  *bidirectionalCommandStream
	entered chan struct{}
	release chan struct{}
}

func (c *blockingOpenClient) CommandStream(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	close(c.entered)
	select {
	case <-c.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	c.stream.setCtx(ctx)
	return c.stream, nil
}

// Start opens the stream without holding the lock IsRunning and IsHealthy
// read, so the connection monitor is never blocked by a slow open.
func TestIsRunningNotBlockedDuringStart(t *testing.T) {
	stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command, 4)}
	client := &blockingOpenClient{stream: stream, entered: make(chan struct{}), release: make(chan struct{})}
	svc := testCommandStreamServiceOn(t, client)
	started := make(chan error, 1)
	go func() { started <- svc.Start(t.Context()) }()
	<-client.entered

	answered := make(chan bool, 1)
	go func() { answered <- svc.IsRunning() || svc.IsHealthy() }()
	select {
	case running := <-answered:
		require.False(t, running, "a starting service is not running yet")
	case <-time.After(2 * time.Second):
		t.Fatal("IsRunning blocked while Start was opening the stream")
	}
	require.ErrorContains(t, svc.Start(t.Context()), "already starting")

	close(client.release)
	require.NoError(t, <-started)
	require.True(t, svc.IsRunning())
	require.NoError(t, svc.StopContext(context.Background()))
	require.False(t, svc.IsRunning())
}

// A Stop that runs while Start is opening the stream makes that Start fail.
func TestStopDuringStartAbortsStart(t *testing.T) {
	stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command, 4)}
	client := &blockingOpenClient{stream: stream, entered: make(chan struct{}), release: make(chan struct{})}
	svc := testCommandStreamServiceOn(t, client)
	started := make(chan error, 1)
	go func() { started <- svc.Start(t.Context()) }()
	<-client.entered
	require.NoError(t, svc.StopContext(context.Background()))
	require.Error(t, <-started)
	require.False(t, svc.IsRunning())
}

// Commands are counted and timed with bounded payload_type and outcome
// labels; pings are not commands.
func TestCommandMetricsLabelPayloadAndOutcome(t *testing.T) {
	collector, g := metricstest.New(t)
	d := NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(context.Background()))
	cp := NewCommandProcessor(discardLogger(), nil, d, newRunContext(context.Background()), commandQueues{})
	cp.metrics = collector
	cp.commandChan, cp.resultChan = nil, make(chan outgoingResult, 8)

	// A ping is answered by the stream reader and never queued for the
	// processor, the only place a command is counted.
	sm := testStreamManager(t, nil)
	queued := make(chan receivedCommand, 1)
	sm.commandChan = queued
	require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), &v1.Command{Id: "ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}))
	require.Empty(t, queued)
	require.Len(t, sm.controlResults, 1, "the reader answered the ping")

	cp.processCommand(imperativeRead(1))
	cp.processCommand(&v1.Command{Id: "gitops", ManagementMode: "gitops", PolicyRevision: 1, Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{}}})
	expired := &v1.Command{Id: "late", ManagementMode: "gitops", PolicyRevision: 1, ResultDeliveryId: "late", ResultRetryBudgetMillis: 1, ResultDeadlineUnixMilli: time.Now().Add(-time.Second).UnixMilli(),
		Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{}}}
	cp.processCommand(expired)
	lateRead := imperativeRead(1)
	lateRead.Id, lateRead.ResultDeliveryId, lateRead.ResultRetryBudgetMillis = "late-read", "late-read", 1
	lateRead.ResultDeadlineUnixMilli = time.Now().Add(-time.Second).UnixMilli()
	cp.processCommand(lateRead)
	// payload_type is the API's name for the payload (commandpolicy.PayloadType):
	// ceph_admin_command, not the agent's former "ceph_admin".
	lateAdmin := imperativeRead(1)
	lateAdmin.Id, lateAdmin.ResultDeliveryId, lateAdmin.ResultRetryBudgetMillis = "late-admin", "late-admin", 1
	lateAdmin.ResultDeadlineUnixMilli = time.Now().Add(-time.Second).UnixMilli()
	lateAdmin.Payload = &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{}}
	cp.processCommand(lateAdmin)

	// The duration histogram's _count is the command count.
	counts := map[string]uint64{}
	for _, series := range g.Series("cefiro_storage_agent_command_duration_seconds") {
		counts[series.Labels["payload_type"]+"/"+series.Labels["outcome"]] += series.Count
	}
	require.Equal(t, map[string]uint64{
		"capabilities/ok":                 1,
		"capabilities/timeout":            1,
		"ceph_admin_command/timeout":      1,
		"generic_apply_yaml/not_started":  1,
		"generic_delete_resource/timeout": 1,
	}, counts)
}

// A refusal by policy happens before any handler: the result proves that
// nothing ran. A fence timeout is not such a refusal (criterion 28).
func TestPolicyRefusalsBeforeHandlerSetMutationNotStarted(t *testing.T) {
	d := NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(context.Background()))
	require.NoError(t, func() error {
		r, err := d.policy.begin(context.Background(), imperativeWrite(2), &handlerState{})
		r()
		return err
	}())
	stale := d.Dispatch(imperativeWrite(1))
	require.Contains(t, stale.GetErrorResponse().GetError(), "stale")
	require.True(t, stale.MutationNotStarted)
	gitops := d.Dispatch(&v1.Command{Id: "g", ManagementMode: "gitops", PolicyRevision: 3, Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{}}})
	require.Contains(t, gitops.GetErrorResponse().GetError(), "GITOPS_EXECUTION_DISABLED")
	require.True(t, gitops.MutationNotStarted)
	unknown := d.Dispatch(&v1.Command{Id: "u", ManagementMode: "gitops", PolicyRevision: 3})
	require.Contains(t, unknown.GetErrorResponse().GetError(), "unclassified")
	require.True(t, unknown.MutationNotStarted)
}

// blockingAdmin is a Ceph executor that waits until its context ends, like a
// call on a hung cluster that honours cancellation, and counts its calls.
type blockingAdmin struct {
	calls atomic.Int32
	ended chan time.Duration // how long each call waited, when given
}

func (a *blockingAdmin) ExecuteBoundAdminCommand(ctx context.Context, _, _ string, _ map[string]string, _ string) (string, string, error) {
	a.calls.Add(1)
	start := time.Now()
	<-ctx.Done()
	if a.ended != nil {
		a.ended <- time.Since(start)
	}
	return "", "", ctx.Err()
}

// When the agent stops, the commands still queued for the processor and the
// one its loop holds waiting for a slot are not started: each is counted as
// stopping, and so is a result the stopping processor can no longer queue.
// The handlers already running are answered (criterion 36), and a command
// taken from the queue after the stop began is not started (criterion 48).
func TestCommandsQueuedAtStopAreCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		admin := &blockingAdmin{}
		cp := NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, admin, newRunContext(ctx))), newRunContext(ctx), commandQueues{})
		commands := make(chan receivedCommand, 2*maxConcurrentCommands)
		results := make(chan outgoingResult, 2*maxConcurrentCommands)
		cp.commandChan, cp.resultChan = commands, results
		cp.Start()
		var ids []string
		for i := range maxConcurrentCommands + 4 { // 8 run, 1 waits for a slot, 3 stay queued.
			id := fmt.Sprint("crash-ls-", i)
			ids = append(ids, id)
			cp.noteQueued(id) // as the stream reader does
			commands <- receivedCommand{cmd: &v1.Command{Id: id, Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "crash_ls"}}}}
		}
		synctest.Wait()
		require.EqualValues(t, maxConcurrentCommands, admin.calls.Load())

		drops := commandDropDelta(t)
		cancel()
		synctest.Wait()
		require.EqualValues(t, maxConcurrentCommands, admin.calls.Load(), "a command queued at stop was started")
		require.Empty(t, commands)
		got := drops()
		require.Equal(t, []string{"stopping"}, slices.Collect(maps.Keys(got)))
		require.GreaterOrEqual(t, got["stopping"], 4.0, "the held and queued commands are counted")
		require.Equal(t, float64(maxConcurrentCommands+4), got["stopping"]+float64(len(results)),
			"every command is answered or counted")
		for _, id := range ids {
			require.Falsef(t, cp.commandInFlight(id), "%s is still held after the stop", id)
		}

		// Taken from the queue after the stop began: not started, counted.
		requireCounted(t, metrics.DropCommand, "stopping", func() {
			cp.processReceived(receivedCommand{cmd: &v1.Command{Id: "late", Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "crash_ls"}}}})
		})
		require.EqualValues(t, maxConcurrentCommands, admin.calls.Load())
	})

	// The loop sees the stop with commands still queued, whichever case its
	// select takes first: none is started and each is counted. Its select is
	// random, so the case repeats until both orders have run.
	synctest.Test(t, func(t *testing.T) {
		admin := &blockingAdmin{}
		for range 32 {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			cp := NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, admin, newRunContext(ctx))), newRunContext(ctx), commandQueues{})
			commands := make(chan receivedCommand, 3)
			for i := range 3 {
				commands <- receivedCommand{cmd: &v1.Command{Id: fmt.Sprint("queued-", i), Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "crash_ls"}}}}
			}
			cp.commandChan, cp.resultChan = commands, make(chan outgoingResult, 3)
			drops := commandDropDelta(t)
			cp.Start()
			synctest.Wait()
			require.Empty(t, commands)
			require.Equal(t, map[string]float64{"stopping": 3}, drops())
		}
		require.Zero(t, admin.calls.Load(), "a command queued at stop was started")
	})
}

// A command the stream reader queued after the processor loop left, and a
// result still queued when the delivery lanes stopped, are counted as
// stopping once the service has stopped (criterion 48).
func TestStopSweepsCommandsQueuedAfterTheProcessorLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, _ := testCommandStreamService(t)
		parent, cancelParent := context.WithCancel(context.Background())
		require.NoError(t, svc.Start(parent))
		cancelParent() // The processor loop and the lanes leave.
		synctest.Wait()

		svc.queues.commands <- receivedCommand{cmd: &v1.Command{Id: "late-command"}}
		svc.queues.results <- outgoingResult{result: &v1.CommandResult{CommandId: "late-result"}}
		drops := commandDropDelta(t)
		require.NoError(t, svc.StopContext(context.Background()))
		require.Empty(t, svc.queues.commands)
		require.Empty(t, svc.queues.results)
		require.Equal(t, map[string]float64{"stopping": 2}, drops())
	})
}

// contextBoundWrites is an effectSpy whose Kubernetes writes wait until their
// context ends and return its error, like calls to a hung apiserver.
type contextBoundWrites struct{ *effectSpy }

func (s contextBoundWrites) hang(ctx context.Context, method string) error {
	s.effect(method)
	<-ctx.Done()
	return ctx.Err()
}

func (s contextBoundWrites) ApplyManifest(ctx context.Context, _ []byte) ([]kube.AppliedResource, error) {
	return nil, s.hang(ctx, "ApplyManifest")
}
func (s contextBoundWrites) CreateManifest(ctx context.Context, _ []byte) ([]kube.AppliedResource, error) {
	return nil, s.hang(ctx, "CreateManifest")
}
func (s contextBoundWrites) ApplyEditorManifest(ctx context.Context, _ []byte) ([]kube.AppliedResource, error) {
	return nil, s.hang(ctx, "ApplyEditorManifest")
}
func (s contextBoundWrites) DeleteResource(ctx context.Context, _ schema.GroupVersionKind, _, _ string) error {
	return s.hang(ctx, "DeleteResource")
}
func (s contextBoundWrites) DeleteResourceIfUID(ctx context.Context, _ schema.GroupVersionKind, _, _, _, _ string, _ bool) error {
	return s.hang(ctx, "DeleteResourceIfUID")
}
func (s contextBoundWrites) PatchResource(ctx context.Context, _ schema.GroupVersionKind, _, _ string, _ []byte, _ types.PatchType) (*unstructured.Unstructured, error) {
	return nil, s.hang(ctx, "PatchResource")
}
func (s contextBoundWrites) PatchEditorResource(ctx context.Context, _ schema.GroupVersionKind, _, _ string, _ []byte, _ types.PatchType, _ bool) (*unstructured.Unstructured, error) {
	return nil, s.hang(ctx, "PatchEditorResource")
}

// A Kubernetes write has 2m from its dispatch, the policy-fence wait included.
// On a hung apiserver its context ends there and the handler answers its own
// error, without the flag, before the API's longest wait: never abandoned at
// 3m. A Ceph operation keeps only the 3m handler bound (criterion 49).
func TestKubernetesWriteBudgetBelowMaxCommandWait(t *testing.T) {
	require.Equal(t, 2*time.Minute, kubernetesWriteTimeout)
	require.Less(t, kubernetesWriteTimeout, agentwire.MaxCommandWait)
	table := legacyWriteTable()
	editorApply := &v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{
		Yaml: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg\n  namespace: ns\n"}}}
	for name, cmd := range map[string]*v1.Command{
		"feature apply":  table["operator bundle apply"],
		"feature create": table["pool create"],
		"editor apply":   editorApply,
		"editor patch":   fuzzCommand(3, "Pod", "pod", "ns", "", "merge", `{"metadata":{"labels":{"a":"b"}}}`, false, false),
		"editor delete":  fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false),
		"guarded delete": table["guarded pool delete"],
		"restart":        fuzzCommand(5, "Deployment", "api", "ns", "apps", "", "", false, false),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				spy := contextBoundWrites{&effectSpy{}}
				d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), spy, nil, nil, newRunContext(context.Background())))
				d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
				start := time.Now()
				result := d.Dispatch(cmd)
				require.Equal(t, 2*time.Minute, time.Since(start), "the write's context ends at its 2m budget")
				require.NotEmpty(t, spy.snapshot(), "the write reached the resource manager")
				require.True(t, commandResultFailed(result))
				require.NotContains(t, result.GetErrorResponse().GetError(), "abandoned")
				require.False(t, result.MutationNotStarted)
			})
		})
	}
	t.Run("the fence wait counts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			spy := contextBoundWrites{&effectSpy{}}
			d := NewCommandDispatcher(discardLogger(), spy, nil, nil, newRunContext(context.Background()))
			held, err := d.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
			require.NoError(t, err)
			write := fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false)
			write.ManagementMode, write.PolicyRevision = "imperative", 2
			start := time.Now()
			done := make(chan *v1.CommandResult, 1)
			go func() { done <- d.Dispatch(write) }()
			time.Sleep(59 * time.Second) // The older handler returns just before the fence bound.
			held()
			result := <-done
			require.Equal(t, 2*time.Minute, time.Since(start), "the budget runs from the dispatch")
			require.NotEmpty(t, spy.snapshot())
			require.False(t, result.MutationNotStarted)
		})
	})
	t.Run("a Ceph operation keeps the handler bound", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			admin := &blockingAdmin{ended: make(chan time.Duration, 1)}
			d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, admin, newRunContext(context.Background())))
			result := d.Dispatch(&v1.Command{Id: "noout", Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{
				Namespace: "rook", Operation: "osd_set_flag", Args: map[string]string{"flag": "noout"}}}})
			require.Equal(t, 3*time.Minute, <-admin.ended)
			require.True(t, commandResultFailed(result))
		})
	})
}
