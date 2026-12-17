package main

import (
	"context"
	stderrors "errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"
)

// blockingComponent simulates a component whose Stop would take a long time
// unless the provided context is cancelled or times out.
type blockingComponent struct {
	name  string
	sleep time.Duration
}

func (b *blockingComponent) Name() string                    { return b.name }
func (b *blockingComponent) Start(ctx context.Context) error { return nil }
func (b *blockingComponent) Stop(ctx context.Context) error {
	select {
	case <-time.After(b.sleep):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestAgentShutdownHonorsTimeout(t *testing.T) {
	t.Parallel()

	// Quiet logger for tests
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// Minimal error handler (required by Agent.Shutdown's defer)
	errHandler := errors.NewErrorHandler(logger)

	// Orchestrator with a blocking component that would take 10s unless cancelled
	orch := lifecycle.NewOrchestrator(logger)
	orch.Register(&blockingComponent{name: "blocking", sleep: 10 * time.Second})
	if err := orch.StartAll(context.Background()); err != nil {
		t.Fatalf("failed to start orchestrator components: %v", err)
	}

	// Construct a minimal Agent using the orchestrator and a short shutdown timeout
	shutdownTimeout := 200 * time.Millisecond

	a := &Agent{
		config:       &config.Config{ShutdownTimeout: shutdownTimeout},
		logger:       logger,
		errorHandler: errHandler,
		orchestrator: orch,
	}

	start := time.Now()
	if err := a.Shutdown(context.Background()); !stderrors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Agent.Shutdown must report incomplete component stop: %v", err)
	}
	elapsed := time.Since(start)
	if err := a.Shutdown(context.Background()); !stderrors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("repeated Shutdown hid the incomplete stop: %v", err)
	}

	// It should return well before the component's 10s sleep — specifically within ~1s.
	if elapsed > time.Second {
		t.Fatalf("Agent.Shutdown took too long: %s (expected under 1s)", elapsed)
	}

}
