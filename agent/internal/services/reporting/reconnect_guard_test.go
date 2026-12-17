package reporting

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
)

// newGuardTestService builds a minimal Service exercising only the reconnection
// guard in handleStreamError. Reestablish blocks on the returned channel so a
// recovery loop can be held "in flight" for the duration of the test.
func newGuardTestService(t *testing.T) (*Service, chan struct{}) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	block := make(chan struct{})
	s := &Service{
		logger: logger,
		ctx:    context.Background(),
	}
	s.reconnector = &streamutil.Reconnector{
		Logger:      logger,
		Name:        "guard_test",
		Policy:      retry.Policy{Backoff: retry.Backoff{Initial: time.Millisecond, Max: time.Millisecond}, Attempts: 2},
		Cooldown:    time.Millisecond,
		Reestablish: func(context.Context) error { <-block; return nil },
	}
	return s, block
}

// Stream errors (Recv EOF, queue/response handler failures) route through
// handleStreamError. This verifies its concurrency guarantee: if a reconnection
// is already in flight, a second concurrent trigger is ignored instead of
// starting a competing loop.
func TestHandleStreamError_ConcurrentGuard(t *testing.T) {
	s, block := newGuardTestService(t)
	defer close(block)

	// Simulate a reconnection already in progress.
	if !s.reconnector.Trigger(s.ctx, nil) {
		t.Fatal("failed to start the first reconnection")
	}

	// A second concurrent trigger must be a no-op: it returns synchronously
	// without clearing the in-progress flag or spawning work.
	done := make(chan struct{})
	go func() {
		s.handleStreamError(errors.New("report changes stream closed: EOF"))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleStreamError blocked while a reconnection was in progress")
	}

	if !s.reconnector.IsReconnecting() {
		t.Fatal("guard cleared the in-progress reconnection flag; the active loop would be lost")
	}
}
