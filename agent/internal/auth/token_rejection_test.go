package auth

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRejectedCredentialRenewsAndLateRejectionCannotEvictReplacement(t *testing.T) {
	var requests atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"ory_at_replacement_token","token_type":"bearer","expires_in":3600}`)
	}))
	defer upstream.Close()
	tm := newTestTokenManager(t, upstream.URL)
	tm.currentToken, tm.expiresAt, tm.renewAt = "ory_at_rejected_token", time.Now().Add(time.Hour), time.Now().Add(55*time.Minute)
	defer func() { _ = tm.StopContext(context.Background()) }()
	tm.RejectToken("ory_at_rejected_token", status.Error(codes.Unauthenticated, "invalid token"))
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			token, err := tm.GetToken(context.Background())
			if err != nil || token != "ory_at_replacement_token" {
				t.Errorf("replacement token=%q err=%v", token, err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, requests.Load())
	// A caller may have observed the empty cache before that first flight, but
	// only enter singleflight after it completed. Its new leadership must recheck.
	delayedToken, delayedErr := tm.renewDeduped(t.Context())
	require.NoError(t, delayedErr)
	require.Equal(t, "ory_at_replacement_token", delayedToken)
	require.EqualValues(t, 1, requests.Load())
	// This is the other stream receiving a late rejection of the previous token.
	tm.RejectToken("ory_at_rejected_token", status.Error(codes.Unauthenticated, "invalid token"))
	for _, err := range []error{nil, status.Error(codes.Unavailable, "Hydra unavailable"), status.Error(codes.PermissionDenied, "forbidden"), agentwire.RenewalRequired()} {
		tm.RejectToken("ory_at_replacement_token", err)
		token, tokenErr := tm.GetToken(t.Context())
		require.NoError(t, tokenErr)
		require.Equal(t, "ory_at_replacement_token", token)
	}
	require.EqualValues(t, 1, requests.Load())
}

func TestRejectedTokenIsNotFallbackWhenRenewalFails(t *testing.T) {
	tm := newTestTokenManager(t, "http://127.0.0.1:1/token")
	tm.currentToken, tm.expiresAt, tm.renewAt = "ory_at_rejected_token", time.Now().Add(time.Hour), time.Now().Add(55*time.Minute)
	defer func() { _ = tm.StopContext(context.Background()) }()
	tm.RejectToken(tm.currentToken, status.Error(codes.Unauthenticated, "revoked"))
	token, err := tm.GetToken(t.Context())
	require.Error(t, err)
	require.Empty(t, token)
}
