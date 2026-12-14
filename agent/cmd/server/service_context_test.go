package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Once Shutdown began, no service start is admitted, and the service
// context every start runs under is cancelled; the caller's context is not.
func TestShutdownRetiresPendingServiceStarts(t *testing.T) {
	a := &Agent{config: minimalTestConfig(), logger: testLogger(), errorHandler: testErrorHandler(t)}
	parent := context.Background()
	require.NoError(t, a.Shutdown(parent))
	_, _, admitted := a.beginServiceStart()
	require.False(t, admitted)
	require.NoError(t, parent.Err())
	require.ErrorIs(t, a.serviceContext().Err(), context.Canceled)
}

// A start that finished leaves the services it started their lifetime, the
// service context, until Shutdown cancels it.
func TestFinishedStartRetainsServiceLifetimeUntilShutdown(t *testing.T) {
	a := &Agent{config: minimalTestConfig(), logger: testLogger(), errorHandler: testErrorHandler(t)}
	serviceCtx, finish, admitted := a.beginServiceStart()
	require.True(t, admitted)
	finish()
	require.NoError(t, a.starts.Wait(context.Background()))
	require.NoError(t, serviceCtx.Err(), "finishing the start must not cancel the service it started")
	require.NoError(t, a.Shutdown(context.Background()))
	require.ErrorIs(t, serviceCtx.Err(), context.Canceled)
}

func TestShutdownCancelsAndJoinsActiveStart(t *testing.T) {
	a := &Agent{config: minimalTestConfig(), logger: testLogger(), errorHandler: testErrorHandler(t)}
	ctx, finish, admitted := a.beginServiceStart()
	require.True(t, admitted)
	finished := make(chan struct{})
	go func() { <-ctx.Done(); close(finished); finish() }()
	require.NoError(t, a.Shutdown(context.Background()))
	select {
	case <-finished:
	default:
		t.Fatal("startup callback outlived successful Shutdown")
	}
}

// A Start that does not drain within the shutdown budget fails the shutdown:
// it may still be using the components the shutdown closes.
func TestUndrainedStartFailsTheShutdown(t *testing.T) {
	cfg := minimalTestConfig()
	cfg.ShutdownTimeout = 30 * time.Millisecond
	a := &Agent{config: cfg, logger: testLogger(), errorHandler: testErrorHandler(t)}
	_, finish, admitted := a.beginServiceStart()
	require.True(t, admitted)
	t.Cleanup(finish)
	require.ErrorIs(t, a.Shutdown(context.Background()), context.DeadlineExceeded)
}
