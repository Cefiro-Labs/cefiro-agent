package auth

import (
	"context"
	"github.com/stretchr/testify/require"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestStopContextCancelsAndDrainsDetachedOAuthRenewal(t *testing.T) {
	entered, cancelled, release := make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		entered <- struct{}{}
		select {
		case <-r.Context().Done():
			cancelled <- struct{}{}
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	tm := newTestTokenManager(t, server.URL)
	result := make(chan error, 1)
	go func() { _, err := tm.GetToken(context.Background()); result <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("OAuth request never began")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, tm.StopContext(ctx))
	select {
	case <-cancelled:
	case <-ctx.Done():
		t.Fatal("Stop did not cancel detached OAuth request")
	}
	require.Error(t, <-result)
	require.NoError(t, tm.StopContext(ctx))
}
