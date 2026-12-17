package main

import (
	"context"
	"math"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// inFinalQuarter requires a wait in (3/4, 1] of the bounded step, never above
// the policy's maximum: the last-quarter jitter of criterion 11.
func inFinalQuarter(t *testing.T, policy retry.Policy, what string, wait, step time.Duration) {
	t.Helper()
	bound := policy.Bound(step)
	require.True(t, wait > bound-bound/4 && wait <= bound, "%s: waited %v for a step of %v, want in (3/4, 1] of it", what, wait, bound)
}

// dialRecorder is a runAPIConnect that fails with fail for the first n
// dials, then connects, and records when each dial began.
type dialRecorder struct {
	mu    sync.Mutex
	n     int
	fail  error
	dials []time.Time
}

func (d *dialRecorder) dial(*Agent, context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dials = append(d.dials, time.Now())
	if len(d.dials) <= d.n {
		return d.fail
	}
	return nil
}

// redialAgent is an Agent whose dial is d and whose error handler logs into
// logs.
func redialAgent(t *testing.T, cfg *config.Config, d *dialRecorder, logs *recordedLogs) *Agent {
	t.Helper()
	deps := cloneAgentDependencies(defaultAgentDependencies())
	deps.runAPIConnect = d.dial
	handler := errors.NewErrorHandler(logs.logger())
	return &Agent{dependencies: deps, config: cfg, logger: testLogger(), errorHandler: handler}
}

// Spec: docs/specs/agent-connection.md, criteria 10, 11 and 15. The API
// redial runs on retry.Do with the startup retry's policy, reconnectPolicy:
// under fake time every wait between two dials is the jittered step, in
// (3/4, 1] of it, and the steps grow by the multiplier to max_reconnect_delay,
// whatever the configuration (an unset maximum is never unbounded, an
// overflowing or invalid multiplier never overflows). Each failure is
// recorded once by the error handler. A failure that is not transient ends
// the loop at once with errAPIDialPermanent, recorded once too. The redial
// used to hand-roll this loop beside retry.Do.
func TestConnectAPIUsesRetryDoPolicy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		max        time.Duration
		multiplier float64
	}{
		{"configured cap", 40 * time.Second, 3},
		{"cap reached at once", 3 * time.Second, 10},
		{"unset cap is never unbounded", 0, 1e300},
		{"overflowing multiplier", time.Minute, math.MaxFloat64},
		{"invalid multiplier does not grow", time.Minute, math.Inf(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := minimalTestConfig()
				cfg.ReconnectDelay = 3 * time.Second
				cfg.MaxReconnectDelay = tc.max
				cfg.RetryBackoffMultiplier = tc.multiplier
				policy := reconnectPolicy(cfg)
				d := &dialRecorder{n: 20, fail: status.Error(codes.Unavailable, "down")}
				logs := &recordedLogs{}
				a := redialAgent(t, cfg, d, logs)

				require.NoError(t, a.connectAPI(t.Context()))
				require.Len(t, d.dials, 21)
				step := policy.First()
				for i := 1; i < len(d.dials); i++ {
					inFinalQuarter(t, policy, "redial", d.dials[i].Sub(d.dials[i-1]), step)
					require.LessOrEqual(t, policy.Bound(step), capOr(tc.max, retry.DefaultMaxBackoff))
					step = policy.Next(step)
				}
				require.Equal(t, 20, logs.count("High severity error"), "one record per failed dial")
			})
		})
	}

	t.Run("permanent failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := &dialRecorder{n: 1, fail: certificateDialFailure()}
			logs := &recordedLogs{}
			a := redialAgent(t, minimalTestConfig(), d, logs)
			start := time.Now()
			err := a.connectAPI(t.Context())
			require.ErrorIs(t, err, errAPIDialPermanent)
			require.ErrorContains(t, err, "x509: certificate signed by unknown authority")
			require.Zero(t, time.Since(start), "a permanent failure waits nothing")
			require.Len(t, d.dials, 1)
			require.Equal(t, 1, logs.count("Critical error"), "the failure is recorded once")
		})
	})
}

// capOr returns limit, or def when limit is not positive.
func capOr(limit, def time.Duration) time.Duration {
	if limit > 0 {
		return limit
	}
	return def
}

// Spec: docs/specs/agent-connection.md criteria 10 and 11, at the call sites.
// The startup retry and the redial take one policy, reconnectPolicy: steps
// from reconnect_delay by retry_backoff_multiplier up to max_reconnect_delay,
// jittered by retry.JitterDelay. Under fake time every wait either call site
// actually sleeps is in (3d/4, d] for its bounded step d, so it never exceeds
// max_reconnect_delay. retryStartup takes only the configuration and builds
// the policy itself, so the startup subtest calls it exactly as the pre-flight
// (runPreFlight) does. FuzzJitterDelayStaysInFinalQuarter and
// FuzzBackoffIsBoundedAndMonotonic prove the helpers; a call site that
// switched to full jitter or dropped the maximum passed them.
func TestStartupAndRedialUseDeclaredPolicy(t *testing.T) {
	cfg := minimalTestConfig()
	cfg.ReconnectDelay = 3 * time.Second
	cfg.MaxReconnectDelay = 40 * time.Second
	cfg.RetryBackoffMultiplier = 3
	policy := reconnectPolicy(cfg)
	require.Equal(t, retry.Backoff{Initial: 3 * time.Second, Max: 40 * time.Second, Multiplier: 3}, policy.Backoff)
	require.Equal(t, reflect.ValueOf(retry.JitterDelay).Pointer(), reflect.ValueOf(policy.Jitter).Pointer(), "the jitter is retry.JitterDelay")

	t.Run("startup retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var attempts []time.Time
			err := retryStartup(t.Context(), testLogger(), cfg, func(context.Context) error {
				attempts = append(attempts, time.Now())
				if len(attempts) <= 30 {
					return status.Error(codes.Unavailable, "IAM unavailable")
				}
				return nil
			})
			require.NoError(t, err)
			step := policy.First()
			for i := 1; i < len(attempts); i++ {
				inFinalQuarter(t, policy, "startup retry", attempts[i].Sub(attempts[i-1]), step)
				step = policy.Next(step)
			}
			require.Equal(t, cfg.MaxReconnectDelay, step, "the steps reach the maximum and stay there")
		})
	})

	t.Run("redial", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := &dialRecorder{n: 30, fail: status.Error(codes.Unavailable, "down")}
			require.NoError(t, redialAgent(t, cfg, d, &recordedLogs{}).connectAPI(t.Context()))
			step := policy.First()
			for i := 1; i < len(d.dials); i++ {
				inFinalQuarter(t, policy, "redial", d.dials[i].Sub(d.dials[i-1]), step)
				step = policy.Next(step)
			}
			require.Equal(t, cfg.MaxReconnectDelay, step, "the steps reach the maximum and stay there")
		})
	})
}
