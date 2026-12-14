package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Spec: agent-lifecycle.md criterion 5. Pod-log shipping that does not return
// within the logtail phase's share stays owned: the stop reports it, a later
// stop waits for the same run instead of reporting it finished, and once it
// returned the stop succeeds.
func TestLogTailStopWaitsForActualOwner(t *testing.T) {
	a := &Agent{logger: testLogger()}
	cancelled, release := make(chan struct{}), make(chan struct{})
	require.NoError(t, a.logtailRun.Start(context.Background(), func(ctx context.Context) error {
		<-ctx.Done()
		close(cancelled)
		<-release // still shipping a batch
		return nil
	}))
	deadline, end := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer end()
	require.ErrorIs(t, a.stopLogTail(deadline), context.DeadlineExceeded)
	<-cancelled
	again, endAgain := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer endAgain()
	require.ErrorIs(t, a.stopLogTail(again), context.DeadlineExceeded, "a later stop still waits for the run")
	close(release)
	require.NoError(t, a.stopLogTail(context.Background()))
}
