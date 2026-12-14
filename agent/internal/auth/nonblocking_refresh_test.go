package auth

import (
	"context"
	"github.com/stretchr/testify/require"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidTokenDoesNotWaitForSlowRenewal(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"ory_at_replacement_token","expires_in":3600,"token_type":"Bearer"}`)
	}))
	defer server.Close()
	defer close(release)
	tm := newTestTokenManager(t, server.URL)
	defer func() { _ = tm.StopContext(context.Background()) }()
	tm.currentToken = "ory_at_valid_cached_token"
	tm.expiresAt = time.Now().Add(2 * time.Minute)
	tm.renewAt = time.Now().Add(-time.Minute)
	// The first call must return before the blocked OAuth request finishes.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	token, err := tm.GetToken(ctx)
	require.NoError(t, err)
	require.Equal(t, "ory_at_valid_cached_token", token)
	require.NoError(t, ctx.Err())
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("background renewal did not start")
	}
	for range 100 {
		token, err = tm.GetToken(ctx)
		require.NoError(t, err)
		require.Equal(t, "ory_at_valid_cached_token", token)
	}
	require.EqualValues(t, 1, calls.Load())
	require.NoError(t, tm.StopContext(ctx), "shutdown must cancel and drain the blocked renewal")
}

func TestCanceledCallerCannotUseCachedToken(t *testing.T) {
	tm := newTestTokenManager(t, "http://127.0.0.1:1")
	defer func() { _ = tm.StopContext(context.Background()) }()
	tm.currentToken = "ory_at_valid_cached_token"
	tm.expiresAt = time.Now().Add(time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	token, err := tm.GetToken(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, token)
}
