package reporting

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/stretchr/testify/require"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

func TestStopContextRetainsDrainAfterDeadline(t *testing.T) {
	// Fake time: the 20ms deadline expires exactly when StopContext parks.
	synctest.Test(t, testStopContextRetainsDrainAfterDeadline)
}

func testStopContextRetainsDrainAfterDeadline(t *testing.T) {
	s := &Service{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	release := make(chan struct{})
	require.True(t, s.workers.Go(func() { <-release }))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, s.StopContext(ctx), context.DeadlineExceeded)
	require.False(t, s.workers.Go(func() { t.Error("admitted worker after stopping") }))
	close(release)
	require.NoError(t, s.StopContext(context.Background()))
	require.NoError(t, s.StopContext(context.Background()))
	require.Error(t, s.Start())
}

func TestStopContextDoesNotReportPanickedShutdownAsComplete(t *testing.T) {
	s := &Service{logger: slog.New(slog.NewTextHandler(io.Discard, nil)), cancel: func() { panic("cancel failed") }}
	require.ErrorContains(t, s.StopContext(context.Background()), "shutdown panic")
	require.ErrorContains(t, s.StopContext(context.Background()), "shutdown panic")
}

func TestStopContextAlsoWaitsForExternalProducer(t *testing.T) {
	// Fake time: the 20ms deadline expires exactly when StopContext parks.
	synctest.Test(t, testStopContextAlsoWaitsForExternalProducer)
}

func testStopContextAlsoWaitsForExternalProducer(t *testing.T) {
	s := &Service{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	require.True(t, s.workers.Admit())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, s.StopContext(ctx), context.DeadlineExceeded)
	require.False(t, s.workers.Admit())
	s.workers.Done()
	require.NoError(t, s.StopContext(context.Background()))
}

func TestStartupPanicReturnsErrorAndRetiresAttempt(t *testing.T) {
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: &mockReportChangesStream{recvCh: make(chan *v1.ChangeResponse)}})
	svc.radosResync = func() { panic("resync failed") }
	err := svc.Start()
	require.ErrorContains(t, err, "startup panic")
	// Terminal (agent-self-termination run_failed): the panic left the
	// single-use discoverer stopped, so the service can never report and the
	// agent exits. The service context stays alive for the ordered shutdown.
	require.ErrorIs(t, err, ErrStartPanic)
	require.NoError(t, svc.ctx.Err(), "a startup panic does not cancel the service context")
	require.False(t, svc.IsRunning())
	require.False(t, svc.TriggerFullScan())
	require.NoError(t, svc.StopContext(context.Background()))
}
