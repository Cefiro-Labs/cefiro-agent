package auth

import (
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOAuthFailureClassificationUsesHTTPStatus(t *testing.T) {
	for _, code := range []int{429, 503, 401} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(code)
				fmt.Fprint(w, `{"error":"rate_limit_exceeded"}`)
			}))
			defer ts.Close()
			tm := newTestTokenManager(t, ts.URL)
			defer func() { _ = tm.StopContext(context.Background()) }()
			_, err := tm.GetToken(t.Context())
			require.Error(t, err)
			require.Equal(t, code != 401, agenterrors.IsTransient(fmt.Errorf("wrapped: %w", err)))
		})
	}
}

func TestOAuthFailureCooldownSharedBySequentialCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var recovered atomic.Bool
		endpoint := &memoryEndpoint{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if recovered.Load() {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"access_token":"replacement-valid-token","expires_in":3600,"token_type":"Bearer"}`)
				return
			}
			w.Header().Set("Retry-After", "120")
			http.Error(w, "unavailable", http.StatusTooManyRequests)
		})}
		tm := newMemoryTokenManager(t, endpoint)
		defer func() { _ = tm.StopContext(context.Background()) }()
		start := time.Now()
		tm.currentToken = "cached-valid-token"
		tm.expiresAt = start.Add(time.Minute)
		tm.renewAt = start.Add(-time.Second)
		// Exercise the renewal flight directly: GetToken now serves valid tokens
		// immediately while this flight proceeds asynchronously.
		_, err := tm.renewDeduped(context.Background())
		require.Error(t, err)
		require.Len(t, endpoint.requests(), 1, "one logical attempt must make exactly one HTTP request")
		for range 3 {
			_, err = tm.GetToken(t.Context())
			require.NoError(t, err)
		}
		synctest.Wait()
		require.Len(t, endpoint.requests(), 1)
		require.True(t, start.Add(120*time.Second).Equal(tm.nextAttemptAt), "next attempt %v", tm.nextAttemptAt.Sub(start))
		time.Sleep(61 * time.Second)
		_, err = tm.GetToken(t.Context())
		require.Error(t, err)
		require.Len(t, endpoint.requests(), 1)
		time.Sleep(60 * time.Second)
		recovered.Store(true)
		token, err := tm.GetToken(t.Context())
		require.NoError(t, err)
		require.Equal(t, "replacement-valid-token", token)
		require.Len(t, endpoint.requests(), 2)
		require.Zero(t, tm.renewalFailures)
		require.Nil(t, tm.renewalError)
		require.True(t, tm.nextAttemptAt.IsZero())
	})
}
