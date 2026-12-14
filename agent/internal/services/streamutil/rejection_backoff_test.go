package streamutil

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestRepeatedAsyncUnavailablePreservesBackoffUntilStable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		r.Trigger(t.Context(), nil)
		var pauses []time.Duration
		for range 6 {
			r.NoteDown(status.Error(codes.Unavailable, "Permission service unavailable"))
			if d := waited(func() { r.Trigger(t.Context(), nil) }); d > 0 {
				pauses = append(pauses, d)
				// The step itself; its full jitter is what was waited.
				step := min(20*time.Second*time.Duration(1<<(len(pauses)-1)), 5*time.Minute)
				require.Equal(t, step, r.cooldownStep())
				require.LessOrEqual(t, d, step)
			}
		}
		require.Len(t, pauses, 5, "only the first ordinary disconnect may skip backoff")
		// A genuinely stable session resets the failure episode.
		r.mu.Lock()
		r.lastUp = time.Now().Add(-r.MinStableUp - time.Second)
		r.mu.Unlock()
		r.NoteDown(status.Error(codes.Unavailable, "rolling shutdown"))
		require.Zero(t, waited(func() { r.Trigger(t.Context(), nil) }))
		r.NoteDown(status.Error(codes.Unavailable, "next backend shutdown"))
		require.Zero(t, waited(func() { r.Trigger(t.Context(), nil) }))
	})
}

func TestSynchronousIdentityConflictWaitsBeforeNextLeaseRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		conflict, err := status.New(codes.AlreadyExists, "lease held").WithDetails(
			&errdetails.RetryInfo{RetryDelay: durationpb.New(45 * time.Second)},
		)
		require.NoError(t, err)
		attempts := 0
		start := time.Now()
		r.Reestablish = func(context.Context) error {
			attempts++
			if attempts == 1 {
				return conflict.Err()
			}
			require.Equal(t, 45*time.Second, time.Since(start), "no lease request before server retry hint")
			return nil
		}
		require.True(t, r.Trigger(t.Context(), nil))
		require.Equal(t, 2, attempts)
	})
}

func TestAcceptedResponseRetiresOnlyTheObservedRejection(t *testing.T) {
	r := testReconnector(t)
	conflict := status.Error(codes.AlreadyExists, "identity held")
	r.NoteDown(conflict)
	accepted := r.AcceptanceObserver()
	require.ErrorIs(t, r.LastDownErr(), conflict, "Open alone must preserve the rejection")
	accepted()
	require.NoError(t, r.LastDownErr(), "a valid response proves the old conflict is resolved")

	r.NoteDown(conflict)
	staleAccepted := r.AcceptanceObserver()
	newConflict := status.Error(codes.AlreadyExists, "new rejection")
	r.NoteDown(newConflict)
	staleAccepted()
	require.ErrorIs(t, r.LastDownErr(), newConflict, "a delayed response must not clear a newer failure")
}
