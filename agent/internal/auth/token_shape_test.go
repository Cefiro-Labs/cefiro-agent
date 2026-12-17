package auth

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-connection.md, Lifecycle step 2 and criterion 9. An
// access token that fails the format check is a failed renewal: it is never
// cached or returned, and every caller waits out the shared cooldown instead
// of requesting a new token on each call (the pattern that once ended in
// rate_limit_exceeded). The error does not carry the token text.
func TestMalformedTokenEntersCooldown(t *testing.T) {
	var requests atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"abcde","token_type":"bearer","expires_in":3600}`)
	}))
	defer ts.Close()
	tm := newTestTokenManager(t, ts.URL)
	defer func() { _ = tm.StopContext(context.Background()) }()
	for range 5 {
		token, err := tm.GetToken(t.Context())
		require.Empty(t, token)
		require.ErrorContains(t, err, "malformed access token")
		require.NotContains(t, err.Error(), "abcde")
		// The endpoint's answer: the connection monitor never restarts for it
		// (agent-connection.md, Error classification).
		require.True(t, agenterrors.ExternalConnectionFailure(fmt.Errorf("failed to get authentication token: %w", err)))
	}
	require.EqualValues(t, 1, requests.Load(), "the cooldown serves later callers")

	tm.mu.RLock()
	outcome := classifyTokenOutcome(tm.renewalError)
	tm.mu.RUnlock()
	require.Equal(t, tokenOtherFailure, outcome, "neither a client rejection nor an issued token")
	require.False(t, tm.CredentialsRejected())
	_, cachedErr := tm.CachedToken()
	require.ErrorContains(t, cachedErr, "malformed access token", "readiness names the cause")
}

// Spec: docs/specs/agent-connection.md, Lifecycle step 2 and criterion 18.
// The agent requests exactly the scopes the API's RPCs require: agent:connect
// for the command channel, agent:report for reporting and logs. Hydra issues
// a token for any subset of a client's allowed scopes, so this works against
// an API that still registers more.
func TestAgentRequestsOnlyScopesTheAPIRequires(t *testing.T) {
	var mu sync.Mutex
	var requested []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mu.Lock()
		requested = append(requested, r.PostForm.Get("scope"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"access_token":"ory_at_scoped_token","token_type":"bearer","expires_in":3600}`)
	}))
	defer ts.Close()
	host, portText, err := net.SplitHostPort(ts.Listener.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)

	tm := NewTokenManager(slog.New(slog.NewTextHandler(io.Discard, nil)), config.APIConfig{
		Host: host,
		HTTP: config.HTTPConfig{Scheme: "http", Port: port, TokenPath: "/oauth2/token"},
	})
	defer func() { _ = tm.StopContext(context.Background()) }()
	_, err = tm.GetToken(t.Context())
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, requested)
	for _, scope := range requested {
		require.Equal(t, "agent:connect agent:report", scope)
		require.Equal(t, strings.Join(agentwire.AgentScopes(), " "), scope,
			"agentwire.AgentScopes is the set the API cross-checks against its RPC table (TestAgentScopesAreTheRPCScopes)")
	}
}
