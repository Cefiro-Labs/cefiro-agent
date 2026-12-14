package commandstream

import (
	"context"
	"github.com/stretchr/testify/require"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

// A Kubernetes write under a newer revision waits for Kubernetes handlers
// admitted under the older one (the fence), honours cancellation while it
// waits, and is admitted once they finish.
func TestPolicyRevisionAdmissionHonorsCancellationAndKeepsFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background()))
		release, err := d.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		_, err = d.policy.begin(ctx, imperativeWrite(2), &handlerState{})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		// Writes under the older revision are refused once a newer one was seen.
		_, err = d.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
		require.ErrorContains(t, err, "stale")

		admitted := make(chan error, 1)
		go func() {
			release2, err := d.policy.begin(context.Background(), imperativeWrite(2), &handlerState{})
			if err == nil {
				release2()
			}
			admitted <- err
		}()
		synctest.Wait() // The write is parked on the fence.
		select {
		case err := <-admitted:
			t.Fatalf("write under the new revision bypassed the fence: %v", err)
		default:
		}
		release()
		require.NoError(t, <-admitted)
	})
}

// The fence wait is bounded at 60s: a Kubernetes write still waiting then is
// refused before its handler, with an error that does not claim anything ran
// (criterion 28). Writes under the holder's own revision are not ordered.
func TestFenceRefusesAtSixtySeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background()))
		release, err := d.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
		require.NoError(t, err)
		start := time.Now()
		refused := make(chan error, 1)
		go func() {
			_, err := d.policy.begin(context.Background(), imperativeWrite(2), &handlerState{})
			refused <- err
		}()
		time.Sleep(time.Minute - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, refused, "the write is still waiting 1ns before the bound")
		err = <-refused
		require.Equal(t, time.Minute, time.Since(start), "the refusal comes exactly at the 60s bound")
		require.ErrorContains(t, err, "earlier Kubernetes write")
		require.ErrorContains(t, err, "not started")
		var refusal policyRefusal
		require.NotErrorAs(t, err, &refusal, "a fence timeout is not a policy refusal")
		// Writes under the same revision as the holder are not ordered by the fence.
		d2 := NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background()))
		r1, err := d2.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
		require.NoError(t, err)
		r2, err := d2.policy.begin(context.Background(), imperativeWrite(1), &handlerState{})
		require.NoError(t, err)
		r1()
		r2()
		release()
		release, err = d.policy.begin(context.Background(), imperativeWrite(2), &handlerState{})
		require.NoError(t, err)
		release()
	})
}

func TestStopContextReportsPendingGenerationAndCanRewait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Model a generation whose native handler has not returned. Repeated Stop
		// must not turn the first deadline into a successful acknowledgement.
		drained := make(chan struct{})
		s := &Service{drained: drained}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, s.StopContext(ctx), context.DeadlineExceeded)
		require.ErrorIs(t, s.StopContext(ctx), context.DeadlineExceeded)
		close(drained)
		require.NoError(t, s.StopContext(ctx), "completed work wins over an expired wait context")
	})
}
