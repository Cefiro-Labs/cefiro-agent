package auth

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The renewal loop, in synctest bubbles on an in-memory token endpoint: each
// test asserts how many requests the loop makes and when, in fake time.

// The loop fetches the first token at start and renews it exactly at renewAt:
// for expires_in 1200s, a fifth of the lifetime (4 minutes) before expiry.
func TestRenewalLoopRenewsAtRenewAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: issueTokens(1200)}
		tm := newMemoryTokenManager(t, endpoint)
		start := time.Now()
		tm.startRenewal()
		defer func() { _ = tm.StopContext(context.Background()) }()

		synctest.Wait()
		require.Equal(t, []time.Duration{0}, endpoint.arrivals(start), "the initial fetch, at start")
		tm.mu.RLock()
		renewAt := tm.renewAt
		tm.mu.RUnlock()
		require.Equal(t, 16*time.Minute, renewAt.Sub(start))

		time.Sleep(time.Until(renewAt) - time.Nanosecond)
		synctest.Wait()
		require.Len(t, endpoint.requests(), 1, "no renewal before renewAt")
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Equal(t, []time.Duration{0, 16 * time.Minute}, endpoint.arrivals(start), "one renewal, exactly at renewAt")
		token, err := tm.CachedToken()
		require.NoError(t, err)
		require.Equal(t, "ory_at_token_002_abcdef", token)
	})
}

// A failed initial fetch is retried by the loop itself: its next request,
// when the cooldown ends (at most 5 seconds on), gets the token.
func TestRenewalLoopRetriesAFailedFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: failFirst(1, issueTokens(3600))}
		tm := newMemoryTokenManager(t, endpoint)
		start := time.Now()
		tm.startRenewal()
		defer func() { _ = tm.StopContext(context.Background()) }()

		synctest.Wait()
		require.Equal(t, []time.Duration{0}, endpoint.arrivals(start))
		_, err := tm.CachedToken()
		require.Error(t, err, "the initial fetch failed")
		tm.mu.RLock()
		retryAt := tm.nextAttemptAt.Sub(start)
		tm.mu.RUnlock()
		require.LessOrEqual(t, retryAt, 5*time.Second)

		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, []time.Duration{0, retryAt}, endpoint.arrivals(start), "the loop retried once, when the cooldown ended")
		token, err := tm.CachedToken()
		require.NoError(t, err)
		require.Equal(t, "ory_at_token_001_abcdef", token)
	})
}

// Against an endpoint that refuses every request (503, Retry-After 120s) the
// loop makes one request per cooldown: never two within the server's
// Retry-After, and never more than the 5-minute cooldown cap plus the loop's
// 1-minute timer apart.
func TestRenewalLoopMakesOneRequestPerCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: failWith(http.StatusServiceUnavailable, 120)}
		tm := newMemoryTokenManager(t, endpoint)
		start := time.Now()
		tm.startRenewal()
		defer func() { _ = tm.StopContext(context.Background()) }()

		time.Sleep(time.Hour)
		synctest.Wait()
		arrivals := endpoint.arrivals(start)
		require.Equal(t, time.Duration(0), arrivals[0], "the initial fetch, at start")
		require.GreaterOrEqual(t, len(arrivals), 10, "the loop keeps trying: %v", arrivals)
		for i := 1; i < len(arrivals); i++ {
			gap := arrivals[i] - arrivals[i-1]
			require.GreaterOrEqual(t, gap, 120*time.Second, "request %d came %v after the previous one, inside Retry-After: %v", i, gap, arrivals)
			require.LessOrEqual(t, gap, 6*time.Minute, "request %d came %v after the previous one: %v", i, gap, arrivals)
		}
	})
}

// Stop while the loop waits out the cooldown between two attempts ends it at
// once: no fake time passes, no request follows, and the goroutine exits (the
// bubble fails the test if one is left).
func TestStopDuringRetryEndsLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: failWith(http.StatusServiceUnavailable, 0)}
		logs := &recordingLogger{}
		tm := newMemoryTokenManager(t, endpoint)
		tm.logger = logs.logger()
		start := time.Now()
		tm.startRenewal()

		// The initial fetch fails at 0 and the loop waits for the cooldown's end
		// (at most 5s); the request then fails again, and the next cooldown is
		// at least 7.5s.
		synctest.Wait()
		tm.mu.RLock()
		retryAt := tm.nextAttemptAt
		tm.mu.RUnlock()
		time.Sleep(time.Until(retryAt) + time.Second)
		synctest.Wait()
		require.Equal(t, []time.Duration{0, retryAt.Sub(start)}, endpoint.arrivals(start))
		require.True(t, logs.logged("Token renewal failed; retrying when the renewal cooldown ends"))

		stopped := time.Now()
		require.NoError(t, tm.StopContext(context.Background()))
		require.Zero(t, time.Since(stopped), "Stop does not wait out the cooldown")
		require.True(t, logs.logged("Stopping automatic token renewal"))

		time.Sleep(time.Hour)
		require.Len(t, endpoint.requests(), 2, "no request after Stop")
	})
}

// A loop whose first step runs after Stop() makes no request and ends at
// once: the initial fetch finds renewal closed and returns context.Canceled,
// and the loop's first select sees the stop. It needs no stop check of its own
// before that fetch.
func TestLoopStartingAfterStopMakesNoRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: issueTokens(3600)}
		tm := newMemoryTokenManager(t, endpoint)
		require.NoError(t, tm.StopContext(context.Background()))

		start := time.Now()
		require.Error(t, tm.startRenewal(), "a stopped manager starts no loop")
		synctest.Wait()
		require.Zero(t, time.Since(start), "the loop ends without waiting")
		require.Empty(t, endpoint.requests(), "no token request after Stop")
	})
}

func TestGetToken_RenewalFailsUsesCached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: failWith(http.StatusServiceUnavailable, 0)}
		tm := newMemoryTokenManager(t, endpoint)
		defer func() { _ = tm.StopContext(context.Background()) }()
		tm.currentToken = "still_valid_token_abc"
		tm.expiresAt = time.Now().Add(30 * time.Minute)
		tm.renewAt = time.Now().Add(-time.Minute) // in the renewal window: the renewal fails

		tok, err := tm.GetToken(context.Background())
		require.NoError(t, err)
		require.Equal(t, "still_valid_token_abc", tok)
		synctest.Wait()
		require.Len(t, endpoint.requests(), 1, "the background renewal ran and failed")
	})
}

// issueLifetimes answers request n with a new token valid for lifetimes[n-1]
// seconds (the last lifetime once they run out).
func issueLifetimes(lifetimes ...int) http.Handler {
	var mu sync.Mutex
	issued := 0
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		issued++
		n := issued
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"ory_at_token_%03d_abcdef","token_type":"bearer","expires_in":%d}`, n, lifetimes[min(n, len(lifetimes))-1])
	})
}

// Spec: agent-connection.md criteria 8 and 9. After a failed request the
// loop's next request comes exactly when the shared cooldown that failure
// recorded ends: never inside it, and not a minute later either. The
// cooldown is the loop's only backoff: it makes no retries of its own, which
// inside the cooldown only met the cached error.
func TestRenewalWaitsForSharedCooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: failFirst(4, issueTokens(3600))}
		tm := newMemoryTokenManager(t, endpoint)
		start := time.Now()
		tm.startRenewal()
		defer func() { _ = tm.StopContext(context.Background()) }()

		want := []time.Duration{0}
		for failed := 1; failed <= 4; failed++ {
			synctest.Wait()
			require.Equal(t, want, endpoint.arrivals(start), "after %d failed requests", failed)
			tm.mu.RLock()
			next := tm.nextAttemptAt
			tm.mu.RUnlock()
			want = append(want, next.Sub(start))
			time.Sleep(time.Until(next))
		}
		synctest.Wait()
		require.Equal(t, want, endpoint.arrivals(start), "one request as each cooldown ends")
		token, err := tm.CachedToken()
		require.NoError(t, err)
		require.Equal(t, "ory_at_token_001_abcdef", token)
	})
}

// Spec: agent-connection.md criterion 8. An on-demand renewal that moves the
// renewal time earlier (the API refused the token and the replacement lives
// 5 minutes) is kept: the loop, which was waiting for the first token's
// renewal time 16 minutes on, renews the replacement at its own renewal
// time.
func TestRenewalNoticesEarlierRenewAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: issueLifetimes(1200, 300, 3600)}
		tm := newMemoryTokenManager(t, endpoint)
		start := time.Now()
		tm.startRenewal()
		defer func() { _ = tm.StopContext(context.Background()) }()
		synctest.Wait()
		first, err := tm.CachedToken()
		require.NoError(t, err)

		time.Sleep(90 * time.Second)
		tm.RejectToken(first, status.Error(codes.Unauthenticated, "token revoked"))
		_, err = tm.GetToken(t.Context())
		require.NoError(t, err)
		tm.mu.RLock()
		renewAt := tm.renewAt
		tm.mu.RUnlock()
		require.Equal(t, 5*time.Minute+30*time.Second, renewAt.Sub(start), "a 5-minute token is renewed a minute before it expires")

		time.Sleep(time.Until(renewAt) - time.Nanosecond)
		synctest.Wait()
		require.Len(t, endpoint.requests(), 2, "no renewal before the replacement's renewal time")
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Equal(t, []time.Duration{0, 90 * time.Second, 5*time.Minute + 30*time.Second}, endpoint.arrivals(start),
			"the loop renews the replacement at its renewal time")
	})
}
