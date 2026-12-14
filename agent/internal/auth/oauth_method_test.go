package auth

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExplicitOAuthMethodPreservesCredentialEncodingAndSingleAttempt(t *testing.T) {
	const id, secret = "client+with:reserved%", "s+e/c=r:e%t&"
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "" || r.FormValue("client_id") != id || r.FormValue("client_secret") != secret {
			http.Error(w, "invalid encoding", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"access_token":"fixture-access-token","expires_in":3600,"token_type":"Bearer"}`)
	}))
	defer server.Close()
	manager := newTestTokenManager(t, server.URL)
	defer func() { _ = manager.StopContext(context.Background()) }()
	manager.clientID, manager.clientSecret = id, secret
	for range 2 {
		_, err := manager.renewToken(t.Context())
		require.NoError(t, err)
	}
	require.EqualValues(t, 2, calls.Load())
}
