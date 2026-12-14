package lifecycle

import (
	"context"
	"errors"
	"github.com/stretchr/testify/require"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

func TestStopPhasesPreservesLaterBudgetAndAggregatesFailures(t *testing.T) {
	// Fake time: the 150ms budget is consumed only by the hung phase itself,
	// so a loaded host cannot eat the next phase's share.
	synctest.Test(t, testStopPhasesPreservesLaterBudgetAndAggregatesFailures)
}

func testStopPhasesPreservesLaterBudgetAndAggregatesFailures(t *testing.T) {
	sentinel := errors.New("diagnostics failed")
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	observed := make(chan time.Duration, 1)
	err := StopPhases(ctx,
		StopPhase{Name: "hung", Stop: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }},
		StopPhase{Name: "next", Stop: func(ctx context.Context) error {
			deadline, _ := ctx.Deadline()
			observed <- time.Until(deadline)
			return sentinel
		}},
	)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, sentinel)
	require.Greater(t, <-observed, time.Duration(0), "earlier phase consumed the next phase's entire budget")
}

// Spec: agent-lifecycle.md criterion 4. Each phase gets an equal share of the
// budget still remaining when it starts: a phase that uses all of its share
// leaves the later phases theirs, a phase that returns early leaves its
// unused time to them, and the last phase gets all that is left.
func TestEachPhaseGetsEqualShareOfRemainingBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		shares := make(chan time.Duration, 3)
		share := func(ctx context.Context) {
			deadline, _ := ctx.Deadline()
			shares <- time.Until(deadline)
		}
		err := StopPhases(ctx,
			StopPhase{Name: "hung", Stop: func(ctx context.Context) error { share(ctx); <-ctx.Done(); return ctx.Err() }},
			StopPhase{Name: "quick", Stop: func(ctx context.Context) error { share(ctx); return nil }},
			StopPhase{Name: "last", Stop: func(ctx context.Context) error { share(ctx); return nil }},
		)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "stop hung")
		got := []time.Duration{<-shares, <-shares, <-shares}
		require.Equal(t, []time.Duration{30 * time.Second, 30 * time.Second, 60 * time.Second}, got)
	})
}

func TestStopPhasesReportsPanicAndContinues(t *testing.T) {
	called := make(chan struct{}, 1)
	err := StopPhases(context.Background(),
		StopPhase{Name: "panic", Stop: func(context.Context) error { panic("broken stop") }},
		StopPhase{Name: "cleanup", Stop: func(context.Context) error { called <- struct{}{}; return nil }},
	)
	require.ErrorContains(t, err, "broken stop")
	<-called
}

// Spec: agent-lifecycle.md criterion 5. The phases and the orchestrator share
// one stop attempt: a result that is already there wins over an expired
// budget, so a stop that finished is never reported incomplete because its
// waiter looked late. stopWithin used to pick at random between the two.
func TestStopPhasePrefersFinishedResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopErr := errors.New("stopped with an error")
		run := beginComponentStop(context.Background(), "phase_stop", func(context.Context) error { return stopErr })
		synctest.Wait()
		expired, cancel := context.WithCancel(context.Background())
		cancel()
		for range 100 {
			require.ErrorIs(t, run.wait(expired), stopErr)
		}

		o := NewOrchestrator(slog.Default())
		o.Register(&mockComponent{name: "done", stopErr: stopErr})
		require.NoError(t, o.StartAll(context.Background()))
		require.ErrorIs(t, o.StopAll(context.Background()), stopErr)
		for range 100 {
			err := o.StopAll(expired)
			require.ErrorIs(t, err, stopErr)
			require.NotErrorIs(t, err, context.Canceled, "a later StopAll reports the finished stop, not its own expired budget")
		}
	})
}
