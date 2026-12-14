package background

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func untilCancelled(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func TestRunnerRefusesASecondStartWhileRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r Runner
		require.False(t, r.Running())
		require.NoError(t, r.Start(t.Context(), untilCancelled))
		require.True(t, r.Running())
		require.ErrorIs(t, r.Start(t.Context(), untilCancelled), ErrAlreadyRunning)
		require.NoError(t, r.Stop(t.Context()))
		require.False(t, r.Running())
	})
}

func TestRunnerStopJoinsTheRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r Runner
		finished := false
		require.NoError(t, r.Start(t.Context(), func(ctx context.Context) error {
			<-ctx.Done()
			time.Sleep(time.Second) // cleanup after cancellation
			finished = true
			return nil
		}))
		require.NoError(t, r.Stop(t.Context()))
		require.True(t, finished, "Stop returned before the run did")
	})
}

func TestRunnerStopTimeoutIsReportedAndTheRunStaysOwned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r Runner
		release := make(chan struct{})
		require.NoError(t, r.Start(t.Context(), func(context.Context) error {
			<-release // ignores cancellation
			return errors.New("late failure")
		}))

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := r.Stop(ctx)
		require.ErrorIs(t, err, ErrStillStopping)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		// The stopped run has not returned: a new run may not overlap it.
		require.True(t, r.Running())
		require.ErrorIs(t, r.Start(t.Context(), untilCancelled), ErrStillStopping)

		close(release)
		require.EqualError(t, r.Wait(t.Context()), "late failure")
		require.NoError(t, r.Start(t.Context(), untilCancelled), "a returned run frees the Runner")
		require.NoError(t, r.Stop(t.Context()))
	})
}

func TestRunnerCancelsWithItsParentAndReportsTheRunError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var r Runner
		parent, cancel := context.WithCancel(t.Context())
		require.NoError(t, r.Start(parent, func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}))
		cancel()
		synctest.Wait()
		require.False(t, r.Running())
		require.ErrorIs(t, r.Stop(t.Context()), context.Canceled)
	})
}

func TestRunnerStartWithDoneContextAndStopWithoutStart(t *testing.T) {
	var r Runner
	require.NoError(t, r.Stop(t.Context()), "nothing ran")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, r.Start(ctx, untilCancelled), context.Canceled)
	require.False(t, r.Running())
}

// Each run keeps its own result. A Stop that gave up on a failing run, and
// every Wait still waiting for it, get that run's error, even when Start
// begins the next run the moment the first one returned. The result used to
// be one Runner-wide field that Start reset: a waiter that woke after the
// next Start read nil, or the next run's error.
func TestRunnerWaitReturnsItsOwnRunResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errFirst := errors.New("first run failed")
		var r Runner
		for round := range 200 {
			release := make(chan struct{})
			require.NoError(t, r.Start(t.Context(), func(context.Context) error {
				<-release // ignores cancellation
				return errFirst
			}))
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			require.ErrorIs(t, r.Stop(ctx), ErrStillStopping, "the failing run outlives the Stop budget")
			cancel()

			const waiters = 8
			results := make(chan error, waiters)
			for range waiters {
				go func() { results <- r.Wait(context.Background()) }()
			}
			synctest.Wait() // every waiter is waiting for the first run
			close(release)
			for r.Running() { // start the next run as soon as the first returned
				runtime.Gosched()
			}
			require.NoError(t, r.Start(t.Context(), untilCancelled))
			for range waiters {
				require.ErrorIs(t, <-results, errFirst, "round %d: a waiter of the first run got another run's result", round)
			}
			require.NoError(t, r.Stop(t.Context()), "the second run's own result")
		}
	})
}
