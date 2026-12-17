package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// Spec: docs/specs/agent-connection.md. A token endpoint whose name does not
// resolve (yet) is an outage, not a fatal configuration error: the startup
// retry keeps the process alive. The error comes from the real oauth2 client.
func TestTokenEndpointDNSFailureIsTransient(t *testing.T) {
	tm := newTestTokenManager(t, "https://api.cefiro.invalid/oauth2/token")
	tm.httpClient = newTokenHTTPClient()
	tm.httpClient.Transport = &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "api.cefiro.invalid", IsNotFound: true}}
	}}
	_, err := tm.GetToken(t.Context())
	require.Error(t, err)
	var dns *net.DNSError
	require.ErrorAs(t, err, &dns)
	require.True(t, agenterrors.IsTransient(err), err)
	// As wrapped by the preflight checker.
	require.True(t, agenterrors.IsTransient(fmt.Errorf("checker get_token: api token check failed: %w", err)))
	require.False(t, tm.CredentialsRejected())
}

// Spec: docs/specs/agent-connection.md, criteria 14 and 24. A transport error
// from the token endpoint is classified by its cause, not by the URL that
// net/http repeats in it: a host word such as "certificate" used to turn a
// refused connection into a permanent pre-flight stop. The URL goes to the
// log instead.
func TestTokenTransportErrorKeepsURLOutOfClassification(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	refused := lis.Addr().String()
	require.NoError(t, lis.Close())

	const tokenURL = "https://api.certificate-hub.example/oauth2/token"
	var logs bytes.Buffer
	tm := newTestTokenManager(t, tokenURL)
	tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	tm.httpClient = newTokenHTTPClient()
	tm.httpClient.Transport = &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, refused)
	}}
	_, err = tm.GetToken(t.Context())
	require.Error(t, err)
	require.ErrorContains(t, err, "connection refused")
	require.NotContains(t, err.Error(), "certificate-hub", "the URL belongs in the log, not the error")
	require.True(t, agenterrors.IsTransient(err), err)
	// As wrapped by the preflight checker.
	require.True(t, agenterrors.IsTransient(fmt.Errorf("checker get_token: api token check failed: %w", err)))
	require.False(t, tm.CredentialsRejected())
	require.Contains(t, logs.String(), "url="+tokenURL)
}

// A rotated or revoked secret is reported as such on readiness; an outage of
// the token endpoint is not.
func TestRejectedCredentialsAreReportedDistinctly(t *testing.T) {
	for _, tc := range []struct {
		code     int
		rejected bool
	}{{401, true}, {400, true}, {403, true}, {429, false}, {503, false}} {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.code)
				fmt.Fprint(w, `{"error":"invalid_client"}`)
			}))
			defer ts.Close()
			tm := newTestTokenManager(t, ts.URL)
			defer func() { _ = tm.StopContext(context.Background()) }()
			_, err := tm.GetToken(t.Context())
			require.Error(t, err)
			require.Equal(t, tc.rejected, tm.CredentialsRejected())
			_, cachedErr := tm.CachedToken()
			require.Error(t, cachedErr)
			if tc.rejected {
				require.ErrorContains(t, cachedErr, "credentials rejected")
				require.False(t, agenterrors.IsTransient(err))
			} else {
				require.NotContains(t, cachedErr.Error(), "credentials rejected")
			}
		})
	}
}

// Renewal is scheduled before expiry, never earlier than 5 minutes before it,
// and never before the last fifth of the token's lifetime.
func FuzzRenewalIsScheduledBeforeExpiry(f *testing.F) {
	for _, ttl := range []int64{1, 4, 5, int64(time.Minute), int64(25 * time.Minute), int64(time.Hour), int64(240 * time.Hour)} {
		f.Add(ttl)
	}
	f.Fuzz(func(t *testing.T, ttl int64) {
		if ttl <= 0 || ttl > int64(1000*time.Hour) {
			return
		}
		now := time.Unix(1_700_000_000, 0)
		expires := now.Add(time.Duration(ttl))
		renew := renewalTime(now, expires)
		lead := expires.Sub(renew)
		if renew.After(expires) || lead > 5*time.Minute || lead < 0 {
			t.Fatalf("ttl %v: renewal %v before expiry, want within [0, 5m]", time.Duration(ttl), lead)
		}
		if ttl >= 5 && !renew.Before(expires) {
			t.Fatalf("ttl %v: renewal not before expiry", time.Duration(ttl))
		}
		if 5*int64(renew.Sub(now)) < 4*ttl {
			t.Fatalf("ttl %v: renewal at %v is before the last fifth", time.Duration(ttl), renew.Sub(now))
		}
	})
}

// Spec: docs/specs/agent-connection.md criterion 8, at the manager. A renewal
// stores renewalTime's schedule: 12s before expiry for expires_in 60s, 5
// minutes before it for 3600s. A GetToken one nanosecond before that time
// makes no request; one at it returns the cached token and starts exactly one
// background renewal. FuzzRenewalIsScheduledBeforeExpiry proves renewalTime
// itself; this proves the manager schedules by it.
func TestManagerSchedulesRenewalAtRenewalTime(t *testing.T) {
	for _, tc := range []struct {
		expiresIn int
		lead      time.Duration
	}{{60, 12 * time.Second}, {3600, 5 * time.Minute}} {
		t.Run(fmt.Sprint(tc.expiresIn), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				endpoint := &memoryEndpoint{handler: issueTokens(tc.expiresIn)}
				tm := newMemoryTokenManager(t, endpoint)
				defer func() { _ = tm.StopContext(context.Background()) }()

				start := time.Now()
				first, err := tm.GetToken(t.Context())
				require.NoError(t, err)
				tm.mu.RLock()
				expiresAt, renewAt := tm.expiresAt, tm.renewAt
				tm.mu.RUnlock()
				require.Equal(t, start.Add(time.Duration(tc.expiresIn)*time.Second), expiresAt)
				require.Equal(t, expiresAt.Add(-tc.lead), renewAt)

				time.Sleep(time.Until(renewAt) - time.Nanosecond)
				token, err := tm.GetToken(t.Context())
				require.NoError(t, err)
				require.Equal(t, first, token)
				synctest.Wait()
				require.Len(t, endpoint.requests(), 1, "no renewal before renewAt")

				time.Sleep(time.Nanosecond)
				token, err = tm.GetToken(t.Context())
				require.NoError(t, err)
				require.Equal(t, first, token, "the caller keeps the usable token while it renews")
				synctest.Wait() // the background renewal
				require.Len(t, endpoint.requests(), 2, "exactly one renewal at renewAt")
				token, err = tm.GetToken(t.Context())
				require.NoError(t, err)
				require.NotEqual(t, first, token)
				require.Len(t, endpoint.requests(), 2)
			})
		})
	}
}

// After a failed renewal the next attempt waits at most 5 minutes, and never
// less than the server's Retry-After. The 5 minutes are a literal: the floor
// comes from agentwire.RetryAfter, the function that caps the hint, so a bound
// derived from it would move with a lost cap (TestRetryAfterBoundsUntrustedHints
// pins the cap in api/pkg/agentwire).
func FuzzRenewalBackoffHonoursRetryAfterWithinFiveMinutes(f *testing.F) {
	f.Add(1, "", 503)
	f.Add(7, "120", 429)
	f.Add(30, "100000", 503)
	f.Add(3, "Wed, 21 Oct 2099 07:28:00 GMT", 503)
	f.Add(2, "-5", 401)
	f.Fuzz(func(t *testing.T, failures int, retryAfter string, code int) {
		if failures < 1 || failures > 64 {
			return
		}
		synctest.Test(t, func(t *testing.T) {
			now := time.Now()
			tm := &TokenManager{}
			header := http.Header{}
			header.Set("Retry-After", retryAfter)
			var err error = &oauth2.RetrieveError{Response: &http.Response{StatusCode: code, Header: header}}
			if code%2 == 0 {
				err = errors.New("plain transport failure")
			}
			for range failures {
				tm.recordRenewalOutcome(err)
			}
			wait := tm.nextAttemptAt.Sub(now)
			floor := time.Duration(0)
			if code%2 != 0 {
				floor = agentwire.RetryAfter(retryAfter, now)
			}
			if wait <= 0 || wait < floor || wait > 5*time.Minute {
				t.Fatalf("failures=%d Retry-After=%q: wait %v, want in (0, 5m] and >= %v", failures, retryAfter, wait, floor)
			}
		})
	})
}
