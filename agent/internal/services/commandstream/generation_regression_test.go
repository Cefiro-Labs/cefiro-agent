package commandstream

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type generationBarrierLog struct{ entered <-chan struct{} }

func (h generationBarrierLog) Enabled(context.Context, slog.Level) bool { return true }
func (h generationBarrierLog) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "Stream disconnected - attempting immediate reconnection" {
		<-h.entered
	}
	return nil
}
func (h generationBarrierLog) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h generationBarrierLog) WithGroup(string) slog.Handler      { return h }

type countingGenerationReader struct {
	v1.AgentCommand_CommandStreamClient
	ctx     context.Context
	entered chan struct{}
	calls   atomic.Int32
}

func (s *countingGenerationReader) Recv() (*v1.Command, error) {
	if s.calls.Add(1) == 1 {
		close(s.entered)
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}
func (s *countingGenerationReader) Send(*v1.CommandResult) error { return nil }

func TestReader_RetiredDeferCannotReleaseReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		replacement := &countingGenerationReader{ctx: ctx, entered: make(chan struct{})}
		sm := NewStreamManager(slog.New(generationBarrierLog{replacement.entered}), &switchClient{}, nil, nil, newRunContext(ctx), time.Second, commandQueues{})
		group := &background.Group{}
		sm.wg = group
		defer func() { cancel(); _ = group.Wait(context.Background()) }()
		speedUpReconnector(sm)
		installStream(t, sm, &bidirectionalCommandStream{recvErr: io.EOF})
		sm.reconnector.Reestablish = func(context.Context) error { installStream(t, sm, replacement); return nil }
		sm.StartReceiving()
		select {
		case <-replacement.entered:
		case <-time.After(time.Second):
			t.Fatal("replacement did not start")
		}
		// A second admission must remain harmless after both cleanup paths of the
		// retired reader have finished: Wait returns only once the retired reader
		// has exited and the replacement is parked in Recv.
		synctest.Wait()
		for range 50 {
			sm.StartReceiving()
			synctest.Wait()
			time.Sleep(time.Millisecond)
		}
		sm.receiverMu.Lock()
		active := sm.receiverActive
		sm.receiverMu.Unlock()
		if !active || replacement.calls.Load() != 1 {
			t.Fatalf("active=%v replacement Recv calls=%d", active, replacement.calls.Load())
		}
	})
}

func TestReader_RejectedAdmissionReleasesOwnership(t *testing.T) {
	sm := NewStreamManager(slog.Default(), nil, nil, nil, newRunContext(context.Background()), time.Second, commandQueues{})
	group := &background.Group{}
	_ = group.Wait(context.Background())
	sm.wg = group
	sm.StartReceiving()
	sm.receiverMu.Lock()
	defer sm.receiverMu.Unlock()
	if sm.receiverActive || sm.receiverCancel != nil {
		t.Fatal("rejected reader retained ownership")
	}
}

// The down teardown (closing the dead stream) completes before the next
// open, which then publishes the stream up: the reopen never runs beside the
// stream it replaces. The reconnector's initial spread runs on synctest's fake
// clock.
func TestCallbacks_DownCompletesBeforeOpeningAndPublishingUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sm.run.set(ctx)
		group := &background.Group{}
		sm.wg = group
		defer func() { cancel(); _ = group.Wait(context.Background()) }()
		dead := installStream(t, sm, &bidirectionalCommandStream{recvCh: make(chan *v1.Command)})
		up := make(chan struct{})
		var opens atomic.Int32
		sm.reconnector.Reestablish = func(context.Context) error {
			if installed, _ := sm.mgr.Snapshot(); installed == dead {
				t.Error("reopened before the dead stream was closed")
			}
			opens.Add(1)
			return nil
		}
		sm.reconnector.OnUp = func() { close(up) }
		require.True(t, sm.triggerReconnect(context.Background()))
		<-up
		require.EqualValues(t, 1, opens.Load(), "one opening after the down teardown")
		require.False(t, sm.reconnector.DownSince().IsZero(), "the stream was recorded down")
	})
}

// counterSum reads one counter family from g, summed over its series.
func counterSum(t *testing.T, g *metricstest.Gatherer, name string) int64 {
	t.Helper()
	return int64(g.Counter(name))
}

// histogramCount reads how many observations one histogram family holds,
// summed over its series.
func histogramCount(t *testing.T, g *metricstest.Gatherer, name string) uint64 {
	t.Helper()
	count, _ := g.Histogram(name)
	return count
}

func TestCommandMetrics_ProcessingIsIndependentOfTelemetryAndRetries(t *testing.T) {
	collector, reader := metricstest.New(t)
	synctest.Test(t, func(t *testing.T) {
		cmds := func() uint64 { return histogramCount(t, reader, "cefiro_storage_agent_command_duration_seconds") }
		failed := func() int64 { return counterSum(t, reader, "cefiro_storage_agent_connection_send_failures_total") }
		sm := NewStreamManager(slog.Default(), &switchClient{}, nil, collector, newRunContext(context.Background()), time.Second, commandQueues{})
		stream := &bidirectionalCommandStream{sendErr: io.EOF, failsLeft: 2}
		installStream(t, sm, stream)
		ctx, cancel := context.WithCancel(t.Context())
		results := make(chan outgoingResult, 1)
		results <- outgoingResult{result: &v1.CommandResult{CommandId: "command"}}
		done := make(chan struct{})
		go func() { defer close(done); sm.lanes.scheduleDeliveries(ctx, results, 1) }()
		time.Sleep(10 * time.Second) // Two failed attempts and their backoff.
		synctest.Wait()
		cancel()
		<-done
		if len(stream.sentResults()) != 1 {
			t.Fatal("retry did not reach healthy send")
		}
		if failed() != 2 || cmds() != 0 {
			t.Fatalf("failed=%d processed=%d", failed(), cmds())
		}
		if err := sm.send(context.Background(), &v1.CommandResult{CommandId: "telemetry"}); err != nil {
			t.Fatal(err)
		}
		if cmds() != 0 {
			t.Fatal("telemetry counted as a command")
		}
		cp := NewCommandProcessor(slog.Default(), nil, withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background()))), newRunContext(context.Background()), commandQueues{})
		cp.metrics = collector
		cp.resultChan = make(chan outgoingResult, 2)
		// The stream reader answers a ping; it never reaches the processor.
		if !sm.routeReceivedCommand(t.Context(), currentGeneration(sm), &v1.Command{Id: "ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}) {
			t.Fatal("the reader stopped on a ping")
		}
		if cmds() != 0 {
			t.Fatal("ping counted as a command")
		}
		cp.processCommand(&v1.Command{Id: "caps", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}})
		if cmds() != 1 {
			t.Fatalf("processed=%d", cmds())
		}
	})
}

func TestNotifySendFailure_IgnoresRetiredStream(t *testing.T) {
	sm := testStreamManager(t, nil)
	sm.NotifySendFailure(errors.Join(errors.New("old send"), streamutil.ErrSuperseded))
	if sm.reconnector.IsReconnecting() {
		t.Fatal("old send triggered replacement recovery")
	}
}

func TestHeartbeat_RejectedLaunchKeepsNoLoop(t *testing.T) {
	hm := NewHeartbeatManager(slog.Default(), nil, nil, newRunContext(context.Background()), time.Hour)
	group := &background.Group{}
	hm.wg = group
	hm.Start()
	hm.Stop()
	done := make(chan struct{})
	go func() { _ = group.Wait(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("stopped heartbeat worker did not drain")
	}
	hm.Start()
	hm.mu.Lock()
	active := hm.cancel != nil
	hm.mu.Unlock()
	if active {
		t.Fatal("rejected heartbeat launch retained its loop")
	}
}

func TestDispatcher_RejectedAdmissionReturnsWithoutWaitingForDeadline(t *testing.T) {
	cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	group := &background.Group{}
	_ = group.Wait(context.Background())
	cd.wg = group
	done := make(chan *v1.CommandResult, 1)
	go func() {
		done <- cd.Dispatch(&v1.Command{Id: "rejected", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}})
	}()
	select {
	case result := <-done:
		if result.GetErrorResponse() == nil {
			t.Fatal("rejected handler reported success")
		}
		if result.GetMutationNotStarted() {
			t.Fatal("a rejected admission claims nothing ran: the flag is for the policy's refusals")
		}
		if !strings.Contains(result.GetErrorResponse().GetError(), "agent stopping") {
			t.Fatalf("answer = %q, want the agent stopping error", result.GetErrorResponse().GetError())
		}
	case <-time.After(time.Second):
		t.Fatal("rejected admission waited for command deadline")
	}
}

func TestShutdownCallbackDoesNotEscapeCanceledGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(ctx)))
		var callbacks atomic.Int32
		cd.shutdown.restart = func(string) { callbacks.Add(1) }
		cd.HandleShutdownNotification("shutdown", &v1.ShutdownNotification{})
		cd.run.set(context.Background())
		synctest.Wait() // The shutdown goroutine has finished (or is durably parked).
		if callbacks.Load() != 0 {
			t.Fatal("retired shutdown callback affected the replacement generation")
		}
		time.Sleep(maxShutdownGracePeriod + time.Second) // No timer it may hold can fire it later either.
		synctest.Wait()
		if callbacks.Load() != 0 {
			t.Fatal("retired shutdown callback affected the replacement generation")
		}
	})
}
