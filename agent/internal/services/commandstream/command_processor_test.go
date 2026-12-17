package commandstream

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A panic while processing one command must be recovered per-command so the
// processor loop survives — otherwise a single malformed command would silently
// disable all future command execution for the agent.
func TestProcessCommandRecoversFromPanic(t *testing.T) {
	panics := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
	eh := agenterrors.NewErrorHandler(slog.Default())

	cp := &CommandProcessor{
		logger:       slog.Default(),
		errorHandler: eh,
		dispatcher:   nil, // nil dispatcher → Dispatch dereferences a nil receiver → panic
		run:          newRunContext(context.Background()),
	}

	// Before the fix this panic propagated out of processCommand and unwound the
	// processor goroutine. With per-command recovery it must return normally.
	done := make(chan struct{})
	go func() {
		defer close(done)
		cp.processCommand(&v1.Command{Id: "test-cmd"})
	}()
	<-done // reaching here means processCommand returned instead of crashing the goroutine
	require.Equal(t, 1.0, panics.Added("component", "command_processor", "operation", "command_panic"), "the recovered panic is counted once")
}

// The run context holder is read by the processor and result producers
// while Start may set it: setting and reading it must be race-free under
// `go test -race`.
func TestCommandProcessor_ConcurrentContextUpdateNoRace(t *testing.T) {
	eh := agenterrors.NewErrorHandler(slog.Default())

	ctx, cancel := context.WithCancel(context.Background())
	cp := NewCommandProcessor(slog.Default(), eh, nil, newRunContext(ctx), commandQueues{})
	// Buffer must fit concurrent SendResult calls; a size-1 channel blocks until
	// commandEnqueueTimeout when 20 goroutines write at once (~30s test hang).
	cp.commandChan, cp.resultChan = make(chan receivedCommand), make(chan outgoingResult, 20)
	cp.Start() // captures the cancelable ctx; idle on the (never-fed) command channel

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cp.run.set(context.Background())
			_ = cp.run.get()
			_ = cp.sendCommandResult(receivedCommand{}, &v1.CommandResult{CommandId: "x"})
		}()
	}
	wg.Wait()
	require.NotNil(t, cp.run.get(), "every update left a usable run context")
	cancel() // the processor goroutine watches the original ctx, so this stops it
}

func TestCommandProcessor_SendResult_NilChannel(t *testing.T) {
	eh := agenterrors.NewErrorHandler(slog.Default())
	cp := NewCommandProcessor(slog.Default(), eh, nil, newRunContext(context.Background()), commandQueues{})
	err := cp.sendCommandResult(receivedCommand{}, &v1.CommandResult{CommandId: "x"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not available")
}

func TestCommandProcessor_SendResult_ContextCancelled(t *testing.T) {
	eh := agenterrors.NewErrorHandler(slog.Default())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cp := NewCommandProcessor(slog.Default(), eh, nil, newRunContext(ctx), commandQueues{})
	cp.commandChan, cp.resultChan = make(chan receivedCommand), make(chan outgoingResult) // unbuffered result blocks until ctx wins
	var err error
	requireCounted(t, metrics.DropCommand, "stopping", func() {
		err = cp.sendCommandResult(receivedCommand{}, &v1.CommandResult{CommandId: "x"})
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "agent stopping")
}

func TestCommandProcessor_StartProcessesCommand(t *testing.T) {
	eh := agenterrors.NewErrorHandler(slog.Default())
	dispatcher := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cp := NewCommandProcessor(slog.Default(), eh, dispatcher, newRunContext(ctx), commandQueues{})
	cmdCh := make(chan receivedCommand, 1)
	resCh := make(chan outgoingResult, 1)
	cp.commandChan, cp.resultChan = cmdCh, resCh
	cp.Start()

	cmdCh <- receivedCommand{cmd: &v1.Command{
		Id:      "caps-1",
		Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}},
	}}

	select {
	case out := <-resCh:
		require.NotNil(t, out.result.GetCapabilitiesResponse())
	case <-time.After(2 * time.Second):
		t.Fatal("processor did not return the command result")
	}
}
