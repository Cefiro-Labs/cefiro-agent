package commandstream

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func imperativeWrite(revision int64) *v1.Command {
	return &v1.Command{Id: "write", ManagementMode: "imperative", PolicyRevision: revision, Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{}}}
}

func imperativeRead(revision int64) *v1.Command {
	return &v1.Command{Id: "read", ManagementMode: "imperative", PolicyRevision: revision, Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
}

// A Kubernetes handler admitted under revision 1 holds the policy fence (an
// abandoned one may never return), and a Kubernetes write under revision 2
// waits for it. No other command waits: every payload in the proto, every Ceph
// operation and every mount action whose effect is not Kubernetes is answered
// at once, at either revision, and none takes the fence (criterion 28).
func TestPendingPolicyNeverDelaysNonKubernetesCommands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(context.Background()))
		held, err := d.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
		require.NoError(t, err)
		defer held()

		writerCtx, cancelWriter := context.WithCancel(context.Background())
		defer cancelWriter()
		writer := make(chan error, 1)
		go func() {
			release, err := d.policy.begin(writerCtx, imperativeWrite(2), &handlerState{})
			if err == nil {
				release()
			}
			writer <- err
		}()
		synctest.Wait() // The newer revision is now queued behind the held fence.
		holders := func() int {
			d.policy.mu.Lock()
			defer d.policy.mu.Unlock()
			return len(d.policy.holders)
		}
		d.policy.mu.Lock()
		queued := d.policy.changed != nil
		d.policy.mu.Unlock()
		require.True(t, queued, "the revision-2 write must be waiting on the fence")
		require.Empty(t, writer, "the revision-2 write must not pass the held fence")
		require.Equal(t, 1, holders())

		effects := map[commandpolicy.Effect]int{}
		for _, cmd := range commandInventory() {
			effect := commandpolicy.Classify(cmd)
			if effect == commandpolicy.Kubernetes {
				continue
			}
			effects[effect]++
			for _, revision := range []int64{1, 2} {
				cmd := proto.Clone(cmd).(*v1.Command)
				cmd.ManagementMode, cmd.PolicyRevision = "imperative", revision
				start := time.Now()
				release, err := d.policy.begin(context.Background(), cmd, &handlerState{})
				require.Zerof(t, time.Since(start), "%s at revision %d waited behind a pending policy revision", cmd.Id, revision)
				if revision == 2 {
					require.NoErrorf(t, err, "%s at the newest revision is admitted", cmd.Id)
				}
				if err == nil {
					release()
				}
				require.Equalf(t, 1, holders(), "%s took the Kubernetes write fence", cmd.Id)
			}
		}
		for _, effect := range []commandpolicy.Effect{commandpolicy.Read, commandpolicy.Ceph, commandpolicy.Internal} {
			require.Positivef(t, effects[effect], "the inventory has no %s command", effect)
		}
		require.Empty(t, writer, "the revision-2 write is still waiting")
	})
}

// The local result deadline is the point after which the API no longer waits.
// A mutation dequeued after it must not start: its outcome is already unknown
// to the API, and running it now would be a write nobody is waiting for.
func TestExpiredResultDeadlineNeverStartsMutation(t *testing.T) {
	spy := &effectSpy{}
	cp, results := spyProcessor(context.Background(), spy)
	cmd := fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false)
	cmd.ResultDeliveryId, cmd.ResultRetryBudgetMillis = "delivery", 1000
	cmd.ResultDeadlineUnixMilli = time.Now().Add(-time.Second).UnixMilli()
	cp.processCommand(cmd)
	require.Empty(t, spy.snapshot(), "no write may run after the API stopped waiting")
	require.Len(t, results, 1)
	result := (<-results).result
	require.Equal(t, cmd.Id, result.CommandId)
	require.Contains(t, result.GetErrorResponse().GetError(), "deadline")
	require.False(t, result.MutationNotStarted, "the API already recorded unknown; this is not rejection evidence")
	require.Empty(t, cp.ledger.entries, "criterion 30: no ledger entry is written")

	// The same command with a live deadline still runs.
	live := fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false)
	live.Id = "live"
	live.ResultDeliveryId, live.ResultRetryBudgetMillis = "delivery-2", 60000
	live.ResultDeadlineUnixMilli = time.Now().Add(time.Minute).UnixMilli()
	cp.processCommand(live)
	require.NotEmpty(t, spy.snapshot())
}

// A read dequeued after its local result deadline is not run either: nobody
// receives its result, and running it would hold a processor slot while new
// commands are answered "agent busy". It gets the answer a late mutation
// gets, counted as a timeout, and still takes no ledger entry.
func TestReadPastResultDeadlineIsNotDispatched(t *testing.T) {
	executor := &countingAdmin{}
	cp := NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, executor, newRunContext(context.Background()))), newRunContext(context.Background()), commandQueues{})
	results := make(chan outgoingResult, 4)
	cp.commandChan, cp.resultChan = nil, results
	read := func(id string) *v1.Command {
		return &v1.Command{Id: id, ResultDeliveryId: "delivery-" + id, ResultRetryBudgetMillis: 1000,
			Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "crash_ls"}}}
	}

	// Past on the wall clock: a command built without a receipt.
	late := read("late")
	late.ResultDeadlineUnixMilli = time.Now().Add(-time.Second).UnixMilli()
	require.False(t, commandNeedsDedup(late))
	cp.processCommand(late)
	// Past on the monotonic clock only: the node's clock stepped back after receipt.
	stepped := read("stepped")
	stepped.ResultDeadlineUnixMilli = time.Now().Add(time.Minute).UnixMilli()
	cp.processReceived(receivedCommand{cmd: stepped, deadline: time.Now().Add(-time.Second)})
	require.Zero(t, executor.calls.Load(), "no read may run after the API stopped waiting")
	require.Len(t, results, 2)
	for _, id := range []string{"late", "stepped"} {
		result := (<-results).result
		require.Equal(t, id, result.CommandId)
		require.Equal(t, resultDeadlinePassedMessage, result.GetErrorResponse().GetError())
		require.False(t, result.MutationNotStarted)
		require.Equal(t, "timeout", commandOutcome(result))
	}
	require.Empty(t, cp.ledger.entries, "a read never takes a ledger entry")

	// The start gate after the policy fence refuses a late read too.
	require.Equal(t, resultDeadlinePassedMessage, cp.dispatcher.Dispatch(late).GetErrorResponse().GetError())
	require.Zero(t, executor.calls.Load())

	// A read with a live deadline still runs.
	live := read("live")
	live.ResultDeadlineUnixMilli = time.Now().Add(time.Minute).UnixMilli()
	cp.processCommand(live)
	require.EqualValues(t, 1, executor.calls.Load())
}

// ShutdownNotification goes through the ledger (reserve, fsync), dispatch and
// result admission. None of that may run on the stream reader, which must keep
// calling Recv so the watchdog and heartbeat liveness stay current.
func TestShutdownNotificationNeverBlocksTheStreamReader(t *testing.T) {
	sm := testStreamManager(t, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	sm.controlHandler = func(receivedCommand) { close(entered); <-release }
	returned := make(chan bool, 1)
	shutdown := &v1.Command{Id: "shutdown", Payload: &v1.Command_ShutdownNotification{ShutdownNotification: &v1.ShutdownNotification{}}}
	go func() { returned <- sm.routeReceivedCommand(context.Background(), currentGeneration(sm), shutdown) }()
	select {
	case ok := <-returned:
		require.True(t, ok)
	case <-time.After(time.Second):
		t.Fatal("stream reader blocked on the shutdown handler")
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("shutdown handler never ran")
	}
}

// Read-only Ceph operations have no effect, so they skip the command-ID ledger
// like every other read: no fsync, no retained result.
func TestReadOnlyCephAdminSkipsLedger(t *testing.T) {
	executor := &countingAdmin{}
	cp := NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, executor, newRunContext(context.Background()))), newRunContext(context.Background()), commandQueues{})
	results := make(chan outgoingResult, 4)
	cp.commandChan, cp.resultChan = nil, results
	cmd := &v1.Command{Id: "crash-ls", Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "crash_ls"}}}
	require.False(t, commandNeedsDedup(cmd))
	cp.processCommand(cmd)
	cp.processCommand(cmd)
	require.EqualValues(t, 2, executor.calls.Load(), "a read is not replayed from the ledger")
	require.Empty(t, cp.ledger.entries)
}

type largeOutputAdmin struct{ output string }

func (a largeOutputAdmin) ExecuteBoundAdminCommand(context.Context, string, string, map[string]string, string) (string, string, error) {
	return a.output, "ok", nil
}

// A completed ledger entry keeps the outcome, never an unbounded payload: a
// the agent holds up to 4096 of them in memory.
func TestLedgerRetainsOnlyBoundedResults(t *testing.T) {
	big := `{"data":"` + strings.Repeat("x", 1<<20) + `"}`
	cp := NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, largeOutputAdmin{output: big}, newRunContext(context.Background()))), newRunContext(context.Background()), commandQueues{})
	results := make(chan outgoingResult, 4)
	cp.commandChan, cp.resultChan = nil, results
	cmd := &v1.Command{Id: "set-flag", Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "osd_set_flag", Args: map[string]string{"flag": "noout"}}}}
	cp.processCommand(cmd)
	first := (<-results).result
	require.Equal(t, big, first.GetCephAdminCommandResponse().GetJsonOutput(), "the live delivery keeps the full result")
	require.Len(t, cp.ledger.entries, 1)
	require.LessOrEqual(t, proto.Size(cp.ledger.entries[cmd.Id].result), 20<<10, "the ledger retained an unbounded result")

	cp.processCommand(cmd)
	replay := (<-results).result
	require.Equal(t, cmd.Id, replay.CommandId)
	require.NotNil(t, replay.GetCephAdminCommandResponse(), "the replay keeps the outcome type")
	require.Empty(t, replay.GetCephAdminCommandResponse().GetError())
	require.False(t, replay.MutationNotStarted)
}

type countingProbe struct{ calls atomic.Int32 }

func (p *countingProbe) OperatorInstallRBACMissing(context.Context) bool {
	p.calls.Add(1)
	return false
}

// A result that waits for result-queue admission must not hold a processor
// slot: the next commands keep executing while earlier results wait.
func TestSaturatedResultQueueReleasesProcessorSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		probe := &countingProbe{}
		d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(ctx)))
		d.operatorInstall = probe
		cp := NewCommandProcessor(discardLogger(), nil, d, newRunContext(ctx), commandQueues{})
		commands := make(chan receivedCommand, 2*maxConcurrentCommands)
		cp.commandChan, cp.resultChan = commands, make(chan outgoingResult) // Nobody drains results.
		cp.Start()
		for i := 0; i <= maxConcurrentCommands; i++ {
			commands <- receivedCommand{cmd: &v1.Command{Id: "caps", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}}
		}
		synctest.Wait() // Every result now waits for queue admission; no enqueue timeout has fired.
		require.EqualValues(t, maxConcurrentCommands+1, probe.calls.Load(),
			"a command waited for a slot held by a result waiting for queue admission")
	})
}

// Nothing else restarts the heartbeat sender, so a panic must not end it: the
// tick that panicked is recovered and counted, and the next one sends.
func TestHeartbeatSenderRestartsAfterPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eh := agenterrors.NewErrorHandler(discardLogger())
		hm := NewHeartbeatManager(discardLogger(), eh, nil, newRunContext(context.Background()), 10*time.Millisecond)
		stream := &mockStreamSender{panics: 1}
		hm.SetStreamManager(stream)
		panics := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
		hm.Start()
		defer hm.Stop()
		// First tick panics; the next two, on the usual cadence, send.
		time.Sleep(3 * 10 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, 3, stream.CallCount(), "heartbeats left their cadence after a panic")
		require.Len(t, stream.sentResults(), 2, "heartbeats stopped after a panic")
		require.EqualValues(t, 1, panics.Added("component", "heartbeat_manager", "operation", "heartbeat_panic"))
	})
}

// Once a handler was abandoned at its 3m bound and still holds the fence,
// reads under the newer revision are answered and Kubernetes writes are
// refused at the 60s fence bound, without the flag (criteria 28 and 37). A
// fence timeout asks for a restart only when every blocking handler was
// abandoned at least 5m earlier: its own restart, never the API shutdown
// notification's callback (criterion 29).
func TestRestartRequestedOnlyAfterFiveMinutesAbandoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spy := &effectSpy{enter: make(chan struct{}), release: make(chan struct{})}
		defer close(spy.release)
		d := spyDispatcher(context.Background(), spy)
		d.policy.require = true
		restarts := make(chan string, 2)
		d.hooks.Restart = func(reason string) { restarts <- reason }
		d.shutdown.restart = func(reason string) { t.Errorf("a leaked fence used the API shutdown callback: %s", reason) }
		write := func(revision int64) *v1.Command {
			cmd := fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false)
			cmd.ManagementMode, cmd.PolicyRevision = "imperative", revision
			return cmd
		}
		start := time.Now()
		done := make(chan *v1.CommandResult, 1)
		go func() { done <- d.Dispatch(write(1)) }()
		<-spy.enter
		require.Contains(t, (<-done).GetErrorResponse().GetError(), "abandoned")
		require.Equal(t, 3*time.Minute, time.Since(start), "the handler is abandoned at its 3m bound")
		abandonedAt := time.Now()

		caps := d.Dispatch(imperativeRead(2))
		require.EqualValues(t, 2, caps.GetCapabilitiesResponse().GetPolicyRevision(), "a read under the new revision is answered")

		refused := d.Dispatch(write(2))
		require.Contains(t, refused.GetErrorResponse().GetError(), "earlier Kubernetes write")
		require.False(t, refused.MutationNotStarted, "a fence timeout is not a policy refusal")
		require.Equal(t, time.Minute, time.Since(abandonedAt), "the write is refused at the 60s fence bound")

		// Two writes wait at the fence: the first is refused when the handler
		// has been abandoned for 1ns less than 5m, the second at exactly 5m.
		time.Sleep(3*time.Minute - time.Nanosecond)
		results := make(chan *v1.CommandResult, 2)
		go func() { results <- d.Dispatch(write(2)) }()
		time.Sleep(time.Nanosecond)
		go func() { results <- d.Dispatch(write(2)) }()
		time.Sleep(time.Minute - time.Nanosecond)
		synctest.Wait() // Any restart request would have been delivered by now.
		require.Len(t, results, 1)
		require.Equal(t, 5*time.Minute-time.Nanosecond, time.Since(abandonedAt))
		select {
		case reason := <-restarts:
			t.Fatalf("restart requested before the abandonment threshold: %s", reason)
		default:
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Len(t, results, 2)
		for range 2 {
			require.Contains(t, (<-results).GetErrorResponse().GetError(), "earlier Kubernetes write")
		}
		require.Len(t, restarts, 1, "a leaked fence requests one restart")
		require.Contains(t, <-restarts, "abandoned")
	})
}
