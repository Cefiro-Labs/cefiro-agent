package streamutil

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// testReconnector builds a Reconnector whose reconnection succeeds at once.
// Launch runs each recovery loop on the goroutine that calls Trigger, the
// production entry. The immediate-reconnect spread is off, so inside a
// synctest bubble the fake time a Trigger takes is exactly its cooldown: zero
// when it did not pause.
func testReconnector(t *testing.T) *Reconnector {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return &Reconnector{
		Launch:        func(fn func()) bool { fn(); return true },
		Logger:        logger,
		Name:          "test_stream",
		Policy:        retry.Policy{Backoff: retry.Backoff{Initial: time.Millisecond, Max: time.Millisecond, Multiplier: 2}, Attempts: 2},
		Cooldown:      10 * time.Second,
		MinStableUp:   30 * time.Second,
		InitialSpread: -1,
		Reestablish:   func(context.Context) error { return nil },
	}
}

// waited runs fn and returns the time it took; inside a synctest bubble that
// is the fake time fn waited.
func waited(fn func()) time.Duration {
	start := time.Now()
	fn()
	return time.Since(start)
}

// A stream that Opens fine and is then rejected by the server inside its handler
// (the verdict arrives on the consumer's Recv, not on Open) must NOT spin. Before
// MinStableUp existed, Reestablish returning nil reset the backoff to attempt 0 —
// which has no delay — so the reject/reopen cycle ran with no pacing at all.
func TestReconnector_ChurnPausesInsteadOfSpinning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)

		// First round: nothing was ever up, so no churn pause.
		if d := waited(func() { r.Trigger(t.Context(), nil) }); d != 0 {
			t.Fatalf("first reconnection should not pause, waited %s", d)
		}

		// The consumer reports the stream down with a REJECTION. The next round must pause.
		r.NoteDown(status.Error(codes.Unauthenticated, "token rejected"))
		if d := waited(func() { r.Trigger(t.Context(), nil) }); d <= 0 || d > 10*time.Second {
			t.Fatalf("expected full jitter within the configured cooldown, waited %s", d)
		}
	})
}

// An identity conflict is deterministic until the other instance releases the
// name, so its cooldown is stretched to 5 minutes. That branch was unreachable
// before: it only ever saw Reestablish's error, which is nil on this path.
func TestReconnector_IdentityConflictOnChurnStretchesCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)

		r.Trigger(t.Context(), nil) // establishes lastUp
		r.NoteDown(status.Error(codes.AlreadyExists, "agent identity already claimed"))
		if d := waited(func() { r.Trigger(t.Context(), nil) }); d != 5*time.Minute {
			t.Fatalf("identity conflict should stretch the cooldown to 5m, waited %s", d)
		}
	})
}

func TestReconnector_LeaseRetryHint(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hint, want time.Duration
	}{
		{"lease", 90 * time.Second, 90 * time.Second},
		{"lower_bound", time.Millisecond, time.Second},
		{"upper_bound", time.Hour, 5 * time.Minute},
		{"zero", 0, 5 * time.Minute},
		{"negative", -time.Second, 5 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := testReconnector(t)
				r.Trigger(t.Context(), nil)
				st, err := status.New(codes.AlreadyExists, "lease active").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(tc.hint)})
				if err != nil {
					t.Fatal(err)
				}
				r.NoteDown(st.Err())
				if d := waited(func() { r.Trigger(t.Context(), nil) }); d != tc.want {
					t.Fatalf("waited %s, want %s", d, tc.want)
				}
			})
		})
	}
}

// Spec: docs/specs/agent-connection.md, criterion 53. A stream's first open is
// its service's (Start); a failed one is this reconnector's to retry, like any
// reopen. When the API refused it for an identity another instance holds, the
// first retry waits the lease hint (RetryInfo, clamped to [1s, 5m]; 5 minutes
// without one) before the next lease request; any other first failure is
// retried at once. cmd/server used to retry a failed first start itself, on
// a policy of its own.
func TestNeverUpIdentityConflictWaitsLeaseHint(t *testing.T) {
	hinted, err := status.New(codes.AlreadyExists, "lease active").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(90 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		down error
		want time.Duration
	}{
		{"lease hint", hinted.Err(), 90 * time.Second},
		{"no hint", status.Error(codes.AlreadyExists, "lease active"), 5 * time.Minute},
		{"temporary failure", status.Error(codes.Unavailable, "offline"), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := testReconnector(t)
				var opens []time.Duration
				start := time.Now()
				r.Reestablish = func(context.Context) error {
					opens = append(opens, time.Since(start))
					return nil
				}
				r.NoteDown(tc.down) // the service's first open failed
				if !r.Trigger(t.Context(), nil) {
					t.Fatal("the first retry did not start")
				}
				if len(opens) != 1 || opens[0] != tc.want {
					t.Fatalf("opens at %v, want one at %s", opens, tc.want)
				}
			})
		})
	}
}

// A stream that stayed up longer than MinStableUp is a genuine reconnection: the
// next drop is an ordinary one and must reconnect promptly, not sit out a cooldown.
func TestReconnector_StableStreamReconnectsWithoutPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)

		r.Trigger(t.Context(), nil)
		r.mu.Lock()
		r.lastUp = time.Now().Add(-r.MinStableUp - time.Second)
		r.mu.Unlock()
		r.NoteDown(status.Error(codes.Unauthenticated, "token rejected"))
		if d := waited(func() { r.Trigger(t.Context(), nil) }); d != 0 {
			t.Fatalf("a long-lived stream must reconnect without pausing, waited %s", d)
		}
	})
}

// Activation remains owned by the current loop. An immediate consumer failure
// requests another round without spawning a competing owner or losing its error.
func TestReconnector_ActivationRetainsGuardAndRetriesFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		calls, ups, downs := 0, 0, 0
		r.Reestablish = func(context.Context) error { calls++; return nil }
		r.OnUp = func() {
			ups++
			if !r.IsReconnecting() {
				t.Error("activation released its owner before publishing state")
			}
			if ups == 1 {
				r.NoteDown(status.Error(codes.AlreadyExists, "lease owned"))
				if r.Trigger(context.Background(), nil) {
					t.Error("activation admitted a competing owner")
				}
			}
		}
		d := waited(func() { r.Trigger(t.Context(), func() { downs++ }) })
		if calls != 2 || ups != 2 || downs != 2 || r.IsReconnecting() {
			t.Fatalf("calls=%d up=%d down=%d reconnecting=%v", calls, ups, downs, r.IsReconnecting())
		}
		if d != 5*time.Minute {
			t.Fatalf("lost identity rejection pacing: waited %s", d)
		}
	})
}

// LastDownErr survives a successful round: the connection monitor's restart
// decision polls it during the window where the stream Opened fine but the
// consumer has not yet been rejected again, and must still see the real reason.
func TestReconnector_LastDownErrSurvivesSuccess(t *testing.T) {
	// Fake time: the never-up conflict first waits its 5-minute fallback.
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)

		if r.LastDownErr() != nil {
			t.Fatal("expected no down error before any disconnect")
		}
		conflict := status.Error(codes.AlreadyExists, "agent identity already claimed")
		r.NoteDown(conflict)
		r.Trigger(context.Background(), nil) // succeeds and clears the per-round downErr

		if !IsIdentityConflict(r.LastDownErr()) {
			t.Fatalf("expected the identity conflict to survive a successful round, got %v", r.LastDownErr())
		}
	})
}

// A rolling API deploy drops the stream, the agent reconnects to the next pod,
// and that pod terminates seconds later. Short-lived, but nobody is rejecting
// us — pacing there would add a cooldown of reporting downtime to every deploy.
func TestReconnector_OrdinaryDisconnectIsNotPaced(t *testing.T) {
	for _, err := range []error{io.EOF, status.Error(codes.Unavailable, "going away")} {
		t.Run(err.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := testReconnector(t)

				r.Trigger(t.Context(), nil) // establishes lastUp
				r.NoteDown(err)
				if d := waited(func() { r.Trigger(t.Context(), nil) }); d != 0 {
					t.Errorf("an ordinary disconnect must reconnect immediately, waited %s", d)
				}
			})
		})
	}
}

func TestReconnectorRejectedLaunchReleasesGuard(t *testing.T) {
	r := &Reconnector{Launch: func(func()) bool { return false }}
	for i := 0; i < 2; i++ {
		if r.Trigger(context.Background(), func() { t.Error("rejected recovery ran") }) {
			t.Fatal("stopping lifecycle admitted recovery")
		}
		if r.IsReconnecting() {
			t.Fatal("rejected launch retained recovery guard")
		}
	}
}

// Spec: agent-connection.md criterion 17. DownSince is the reconnector's own
// rule for "up": a stream is down from its first drop until a reopen has
// stayed up for MinStableUp. A reopen that drops again sooner continues the
// same down period, and a drop after a stable up starts a new one.
func TestDownSinceHoldsUntilAStableUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		require.Zero(t, r.DownSince(), "a stream that never went down")

		dropped := time.Now()
		r.NoteDown(io.EOF)
		require.Equal(t, dropped, r.DownSince())
		r.Trigger(t.Context(), nil) // reopens at once
		time.Sleep(r.MinStableUp - time.Second)
		require.Equal(t, dropped, r.DownSince(), "not up for MinStableUp yet")

		// It drops again before it was stable, and reopens.
		r.NoteDown(io.EOF)
		r.Trigger(t.Context(), nil)
		time.Sleep(r.MinStableUp - time.Second)
		require.Equal(t, dropped, r.DownSince(), "a flap continues the down period")
		time.Sleep(time.Second)
		require.Zero(t, r.DownSince(), "up for MinStableUp: stable")

		time.Sleep(time.Minute)
		again := time.Now()
		r.NoteDown(status.Error(codes.Internal, "boom"))
		require.Equal(t, again, r.DownSince(), "a drop after a stable up starts a new period")
		r.Trigger(t.Context(), nil)
		require.Equal(t, again, r.DownSince())
	})
}

// Spec: agent-connection.md criterion 91. A planned renewal of a stably up
// stream (the API re-authorizes every stream every 15 minutes) is not a down:
// the reconnector opens no down period and reports the stream Renewing for
// MinStableUp from the renewal. A reopen that never comes, or fails, is down
// since the renewal; a reopened stream that drops otherwise is down since
// that drop; a renewal of a stream that was not stably up continues its down
// period.
func TestPlannedRenewalOpensNoDownPeriod(t *testing.T) {
	renewal := func() error { return agentwire.RenewalRequired() }
	t.Run("reopened at once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := testReconnector(t)
			time.Sleep(15 * time.Minute)
			r.NoteDown(renewal())
			require.Zero(t, r.DownSince())
			require.True(t, r.Renewing())
			r.Trigger(t.Context(), nil) // reopens at once
			require.Zero(t, r.DownSince(), "a planned renewal opens no down period")
			time.Sleep(r.MinStableUp - time.Second)
			require.Zero(t, r.DownSince())
			require.True(t, r.Renewing(), "healthy for MinStableUp from the renewal")
			time.Sleep(time.Second)
			require.False(t, r.Renewing())
			require.Zero(t, r.DownSince())

			// The next renewal, 15 minutes later, is planned again.
			time.Sleep(15 * time.Minute)
			r.NoteDown(renewal())
			r.Trigger(t.Context(), nil)
			require.Zero(t, r.DownSince())
			require.True(t, r.Renewing())
		})
	})
	t.Run("reopen does not come", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := testReconnector(t)
			r.Reestablish = func(context.Context) error { return status.Error(codes.Unavailable, "api down") }
			time.Sleep(time.Minute)
			renewedAt := time.Now()
			r.NoteDown(renewal())
			require.True(t, r.Renewing())
			require.Zero(t, r.DownSince())
			time.Sleep(r.MinStableUp)
			require.False(t, r.Renewing(), "the grace ends MinStableUp after the renewal")
			require.Equal(t, renewedAt, r.DownSince(), "not reopened in MinStableUp: down since the renewal")
		})
	})
	t.Run("reopen fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := testReconnector(t)
			time.Sleep(time.Minute)
			renewedAt := time.Now()
			r.NoteDown(renewal())
			time.Sleep(time.Second)
			r.NoteDown(status.Error(codes.PermissionDenied, "membership revoked"))
			require.False(t, r.Renewing())
			require.Equal(t, renewedAt, r.DownSince(), "never reopened: down since the renewal")
		})
	})
	t.Run("reopened stream drops", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := testReconnector(t)
			time.Sleep(time.Minute)
			r.NoteDown(renewal())
			r.Trigger(t.Context(), nil)
			time.Sleep(5 * time.Second)
			dropped := time.Now()
			r.NoteDown(io.EOF)
			require.False(t, r.Renewing())
			require.Equal(t, dropped, r.DownSince(), "reopened, then dropped: down since the drop")
		})
	})
	t.Run("renewal of a stream not stably up", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := testReconnector(t)
			dropped := time.Now()
			r.NoteDown(io.EOF)
			r.Trigger(t.Context(), nil)
			time.Sleep(10 * time.Second)
			r.NoteDown(renewal())
			require.False(t, r.Renewing())
			require.Equal(t, dropped, r.DownSince(), "a renewal does not end a down period")
		})
	})
}
