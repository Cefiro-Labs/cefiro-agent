package auth

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// endpointError builds the error renewToken returns for an HTTP answer from
// the token endpoint.
func endpointError(code int, oauthCode string) error {
	return fmt.Errorf("error renewing token: %w", safeTokenError(&oauth2.RetrieveError{
		Response:  &http.Response{StatusCode: code, Header: http.Header{}},
		ErrorCode: oauthCode,
	}))
}

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

var (
	rejectedCredentials = endpointError(401, "invalid_client")
	endpointOutage      = endpointError(503, "")
)

// Spec criterion 22: only the token endpoint refusing the client credentials
// counts as a rejection. Transport errors, timeouts, 5xx, 429 and other 4xx
// answers do not.
func TestOnlyClientCredentialRejectionsCount(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want tokenOutcome
	}{
		{"token issued", nil, tokenIssued},
		{"401 invalid_client", endpointError(401, "invalid_client"), tokenClientRejected},
		{"401 without an OAuth error code", endpointError(401, ""), tokenClientRejected},
		{"400 invalid_client", endpointError(400, "invalid_client"), tokenClientRejected},
		{"400 invalid_scope", endpointError(400, "invalid_scope"), tokenOtherFailure},
		{"403", endpointError(403, ""), tokenOtherFailure},
		{"404 wrong token path", endpointError(404, ""), tokenOtherFailure},
		{"429 invalid_client", endpointError(429, "invalid_client"), tokenOtherFailure},
		{"500", endpointError(500, ""), tokenOtherFailure},
		{"503 invalid_client", endpointError(503, "invalid_client"), tokenOtherFailure},
		{"connection refused", fmt.Errorf("error renewing token: %w", &net.OpError{Op: "dial", Err: errors.New("connection refused")}), tokenOtherFailure},
		{"timeout", fmt.Errorf("error renewing token: %w", timeoutError{}), tokenOtherFailure},
		{"deadline", fmt.Errorf("error renewing token: %w", context.DeadlineExceeded), tokenOtherFailure},
		{"TLS configuration", errors.New("api.tls: no certificate in CA file"), tokenOtherFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, classifyTokenOutcome(tc.err))
		})
	}
}

// armedManager returns a TokenManager whose exit callback counts its
// invocations. Callers run in a synctest bubble and move its clock with
// time.Sleep.
func armedManager(policy CredentialRejectionExitPolicy) (*TokenManager, *atomic.Int32, *atomic.Value) {
	tm := &TokenManager{}
	var calls atomic.Int32
	var reason atomic.Value
	tm.OnSustainedCredentialRejection(policy, func(r string) {
		calls.Add(1)
		reason.Store(r)
	})
	return tm, &calls, &reason
}

// sleepUntil moves a bubble's fake clock to at.
func sleepUntil(at time.Time) { time.Sleep(time.Until(at)) }

// Spec criterion 22: both thresholds are required, and the exit callback runs
// once.
func TestSustainedRejectionNeedsBothThresholds(t *testing.T) {
	policy := CredentialRejectionExitPolicy{MinRejections: 10, MinDuration: 10 * time.Minute}

	t.Run("count reached long before the period", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tm, calls, reason := armedManager(policy)
			for range 50 {
				tm.recordRenewalOutcome(rejectedCredentials)
				time.Sleep(time.Second)
			}
			require.Zero(t, calls.Load(), "50 rejections within a minute must not exit")
			time.Sleep(10 * time.Minute)
			tm.recordRenewalOutcome(rejectedCredentials)
			require.EqualValues(t, 1, calls.Load())
			assert.Contains(t, reason.Load(), "51 consecutive times")
			assert.Contains(t, reason.Load(), "HTTP 401")
			assert.Contains(t, reason.Load(), "credentials Secret")
		})
	})

	t.Run("period reached long before the count", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tm, calls, _ := armedManager(policy)
			for range 9 {
				tm.recordRenewalOutcome(rejectedCredentials)
				time.Sleep(time.Hour)
			}
			require.Zero(t, calls.Load(), "9 rejections over 9 hours must not exit")
			tm.recordRenewalOutcome(rejectedCredentials)
			require.EqualValues(t, 1, calls.Load())
		})
	})

	t.Run("exactly at both thresholds, then never again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tm, calls, _ := armedManager(policy)
			start := time.Now()
			for i := range 9 {
				sleepUntil(start.Add(time.Duration(i) * time.Minute))
				tm.recordRenewalOutcome(rejectedCredentials)
			}
			sleepUntil(start.Add(10*time.Minute - time.Nanosecond))
			tm.recordRenewalOutcome(rejectedCredentials)
			require.Zero(t, calls.Load(), "10 rejections one nanosecond short of 10 minutes")
			sleepUntil(start.Add(10 * time.Minute))
			tm.recordRenewalOutcome(rejectedCredentials)
			require.EqualValues(t, 1, calls.Load())
			for range 20 {
				time.Sleep(time.Hour)
				tm.recordRenewalOutcome(rejectedCredentials)
			}
			tm.recordRenewalOutcome(nil)
			for range 20 {
				time.Sleep(time.Hour)
				tm.recordRenewalOutcome(rejectedCredentials)
			}
			require.EqualValues(t, 1, calls.Load(), "the exit callback runs once")
		})
	})
}

// Spec criterion 22: a successful token resets the streak; transport errors
// and outages neither count nor reset it.
func TestSuccessResetsTheStreakAndOutagesAreNeutral(t *testing.T) {
	policy := CredentialRejectionExitPolicy{MinRejections: 3, MinDuration: 3 * time.Minute}

	synctest.Test(t, func(t *testing.T) {
		tm, calls, _ := armedManager(policy)
		for range 2 {
			tm.recordRenewalOutcome(rejectedCredentials)
			time.Sleep(5 * time.Minute)
		}
		tm.recordRenewalOutcome(nil)
		for range 2 {
			time.Sleep(5 * time.Minute)
			tm.recordRenewalOutcome(rejectedCredentials)
		}
		require.Zero(t, calls.Load(), "a success between rejections restarts the count")

		tm, calls, _ = armedManager(policy)
		for range 100 {
			tm.recordRenewalOutcome(endpointOutage)
			tm.recordRenewalOutcome(fmt.Errorf("error renewing token: %w", timeoutError{}))
			time.Sleep(time.Hour)
		}
		require.Zero(t, calls.Load(), "outages alone never exit")

		tm, calls, _ = armedManager(policy)
		tm.recordRenewalOutcome(rejectedCredentials)
		for range 10 {
			time.Sleep(time.Minute)
			tm.recordRenewalOutcome(endpointOutage)
		}
		tm.recordRenewalOutcome(rejectedCredentials)
		require.Zero(t, calls.Load(), "outages do not count as rejections")
		tm.recordRenewalOutcome(rejectedCredentials)
		require.EqualValues(t, 1, calls.Load(), "outages do not reset the streak either")
	})
}

func TestUnarmedOrZeroPolicyNeverExitsEarly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unarmed := &TokenManager{}
		for range 100 {
			unarmed.recordRenewalOutcome(rejectedCredentials)
		}

		// A hand-built zero policy falls back to the defaults (10 and 10 minutes).
		tm, calls, _ := armedManager(CredentialRejectionExitPolicy{})
		for range config.DefaultCredentialRejectionExitCount - 1 {
			tm.recordRenewalOutcome(rejectedCredentials)
			time.Sleep(config.DefaultCredentialRejectionExitAfter)
		}
		require.Zero(t, calls.Load())
		tm.recordRenewalOutcome(rejectedCredentials)
		require.EqualValues(t, 1, calls.Load())
	})
}

// Spec criterion 22, end to end through the token endpoint: only real requests
// count, so the cooldown between attempts cannot inflate the streak.
func TestRejectedTokenEndpointExitsAfterSustainedStreak(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = fmt.Fprint(w, `{"error":"invalid_client","error_description":"Client authentication failed"}`)
		})}
		tm := newMemoryTokenManager(t, endpoint)
		tm.clientID, tm.clientSecret = "client", "rotated-away"
		defer func() { _ = tm.StopContext(context.Background()) }()
		var calls atomic.Int32
		tm.OnSustainedCredentialRejection(CredentialRejectionExitPolicy{MinRejections: 10, MinDuration: 10 * time.Minute},
			func(string) { calls.Add(1) })

		for len(endpoint.requests()) < 30 {
			_, err := tm.GetToken(t.Context())
			require.Error(t, err)
			require.True(t, tm.CredentialsRejected())
			// Callers during the cooldown get the cached error without a request.
			_, _ = tm.GetToken(t.Context())
			tm.mu.RLock()
			next := tm.nextAttemptAt
			tm.mu.RUnlock()
			sleepUntil(next)
			if requests := len(endpoint.requests()); requests < 10 {
				require.Zero(t, calls.Load(), "exited after %d requests", requests)
			}
		}
		// The renewal cooldown (5s doubling, at most 5m) puts the 10th request
		// past 10 minutes, so the count is the binding threshold here.
		require.EqualValues(t, 1, calls.Load())
	})
}

// Spec criterion 22 (invariant): over any sequence of outcomes and times, the
// exit callback runs at most once, only on a rejection that ends a streak of
// at least N rejections (no success in between) spanning at least D, and on
// the first such rejection.
func FuzzSustainedRejectionExitsOnceAndOnlyWhenSustained(f *testing.F) {
	f.Add(uint8(3), uint16(60), []byte{0, 10, 0, 10, 0, 10, 0, 50})
	f.Add(uint8(10), uint16(600), []byte{0, 255, 1, 0, 2, 3, 0, 255, 0, 255})
	f.Add(uint8(1), uint16(1), []byte{2, 1, 0, 0, 0, 1})
	f.Add(uint8(2), uint16(0), []byte{0, 0, 1, 0, 0, 0})
	f.Fuzz(func(t *testing.T, n uint8, seconds uint16, steps []byte) {
		policy := CredentialRejectionExitPolicy{MinRejections: int(n), MinDuration: time.Duration(seconds) * time.Second}
		// The thresholds in force: never an immediate or unbounded exit.
		effective := policy.normalized()
		require.GreaterOrEqual(t, effective.MinRejections, 1)
		require.Positive(t, effective.MinDuration)
		synctest.Test(t, func(t *testing.T) {
			tm, calls, _ := armedManager(policy)
			var (
				streak    []time.Time // rejection times since the last success
				firedAt   = -1
				shouldAt  = -1
				outcomes  = []error{rejectedCredentials, nil, endpointOutage}
				stepCount = len(steps) / 2
			)
			for i := range stepCount {
				outcome := outcomes[int(steps[2*i])%len(outcomes)]
				time.Sleep(time.Duration(steps[2*i+1]) * 7 * time.Second)
				before := calls.Load()
				tm.recordRenewalOutcome(outcome)
				switch {
				case outcome == nil:
					streak = streak[:0]
				case classifyTokenOutcome(outcome) == tokenClientRejected:
					streak = append(streak, time.Now())
				}
				sustained := classifyTokenOutcome(outcome) == tokenClientRejected &&
					len(streak) >= effective.MinRejections && time.Since(streak[0]) >= effective.MinDuration
				if sustained && shouldAt < 0 {
					shouldAt = i
				}
				if calls.Load() != before {
					require.Negative(t, firedAt, "the exit callback ran twice")
					firedAt = i
					require.True(t, sustained, "step %d: exit without a sustained streak (%d rejections over %v)",
						i, len(streak), time.Since(firstOr(streak, time.Now())))
				}
			}
			require.Equal(t, shouldAt, firedAt, "the exit must happen on the first sustained rejection")
			require.LessOrEqual(t, calls.Load(), int32(1))
		})
	})
}

func firstOr(times []time.Time, fallback time.Time) time.Time {
	if len(times) == 0 {
		return fallback
	}
	return times[0]
}
