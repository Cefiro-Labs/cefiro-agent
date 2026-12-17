package auth

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGetTokenFallsBackToValidCachedToken verifies F6: when renewal fails (Hydra
// unreachable) but the cached token is inside the pre-expiry window yet NOT
// expired, GetToken returns the cached token instead of erroring.
func TestGetTokenFallsBackToValidCachedToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &memoryEndpoint{handler: failWith(http.StatusServiceUnavailable, 0)}
		tm := newMemoryTokenManager(t, endpoint)
		defer func() { _ = tm.StopContext(context.Background()) }()
		// Inside the 5-min renewal window (needsRenew=true) but not yet expired.
		tm.currentToken = "ory_at_still_valid_cached_token"
		tm.expiresAt = time.Now().Add(2 * time.Minute)
		tm.renewAt = tm.expiresAt.Add(-5 * time.Minute)

		tok, err := tm.GetToken(context.Background())
		require.NoError(t, err)
		assert.Equal(t, "ory_at_still_valid_cached_token", tok)

		synctest.Wait() // the background renewal ran, and failed
		require.Len(t, endpoint.requests(), 1, "one background renewal")

		// Once actually expired, the fallback must not apply: renewal error surfaces.
		tm.expiresAt = time.Now().Add(-1 * time.Second)
		_, err = tm.GetToken(context.Background())
		require.Error(t, err)
	})
}

// NewTokenManager's manager asks the configured endpoint for the configured
// client's token, and its loop fetches that token at start, before any caller
// asks. An endpoint that refuses the connection fails the call as an outage.
func TestTokenManager(t *testing.T) {
	apiCfg := config.APIConfig{
		ClientID:     "test-client-id",
		ClientSecret: "test-client-secret",
		Host:         "api.cefiro.test",
		HTTP:         config.HTTPConfig{Port: 8443, Scheme: "https", TokenPath: "/oauth2/token"},
	}
	logger := slog.New(slog.DiscardHandler)

	t.Run("fetches the configured client's token at start", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			endpoint := &memoryEndpoint{handler: issueTokens(3600)}
			tm := newTokenManager(logger, apiCfg)
			tm.httpClient.Transport = endpoint
			start := time.Now()
			tm.startRenewal()
			defer func() { _ = tm.StopContext(context.Background()) }()

			synctest.Wait()
			requests := endpoint.requests()
			require.Len(t, requests, 1, "the loop fetches the first token before any caller asks")
			require.Equal(t, start, requests[0].at)
			require.Equal(t, "https://api.cefiro.test:8443/oauth2/token", requests[0].url)
			require.Equal(t, "client_credentials", requests[0].form.Get("grant_type"))
			require.Equal(t, "test-client-id", requests[0].form.Get("client_id"))
			require.Equal(t, "test-client-secret", requests[0].form.Get("client_secret"))

			token, err := tm.GetToken(t.Context())
			require.NoError(t, err)
			require.Equal(t, "ory_at_token_001_abcdef", token)
			require.Len(t, endpoint.requests(), 1, "the caller gets the cached token")
		})
	})

	t.Run("an unreachable endpoint fails the call as an outage", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			endpoint := &memoryEndpoint{} // refuses the connection
			tm := newTokenManager(logger, apiCfg)
			tm.httpClient.Transport = endpoint
			defer func() { _ = tm.StopContext(context.Background()) }()

			_, err := tm.GetToken(t.Context())
			require.ErrorContains(t, err, "error renewing token")
			require.ErrorIs(t, err, syscall.ECONNREFUSED)
			require.True(t, agenterrors.IsTransient(err), err)
			require.False(t, tm.CredentialsRejected())
			require.Len(t, endpoint.requests(), 1)
		})
	})
}

func TestIsValidTokenFormat(t *testing.T) {
	tm := &TokenManager{}

	cases := []struct {
		name  string
		token string
		want  bool
	}{
		// Ory Hydra opaque access token (the default strategy). The old
		// JWT-only check rejected these, forcing a token renewal on every
		// GetToken call and triggering Hydra's rate_limit_exceeded.
		{"ory opaque access token", "ory_at_ffJ9k2_long_opaque_token_value", true},
		{"jwt access token", "header.payload.signature", true},
		{"empty", "", false},
		{"too short", "abc", false},
		{"contains whitespace", "ory_at_with space", false},
		{"contains newline", "ory_at_token\ninjected", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, tm.isValidTokenFormat(c.token))
		})
	}
}

// Spec: agent-connection.md criterion 58. A token response without
// expires_in is cached for 55 minutes instead of counting as expired, which
// would request a token at every stream open.
func TestTokenManager_RenewToken_ZeroExpiryUsesFallback(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"token_without_expiry_abc","token_type":"Bearer"}`))
	}))
	defer ts.Close()

	tm := newTestTokenManager(t, ts.URL)
	before := time.Now()
	_, err := tm.renewToken(context.Background())
	require.NoError(t, err)
	after := time.Now()

	tm.mu.RLock()
	exp := tm.expiresAt
	tm.mu.RUnlock()
	assert.False(t, exp.Before(before.Add(55*time.Minute)), "expires at %s, renewed at %s", exp, before)
	assert.False(t, exp.After(after.Add(55*time.Minute)), "expires at %s, renewed at %s", exp, after)
}

// insecure_skip_verify used to only produce a log line while oauth2 kept using
// http.DefaultClient (verification still on); it now installs an HTTP client
// that actually skips verification, so the flag is either honoured or absent —
// never merely announced.
func TestNewTokenManager_InsecureTLS(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	apiCfg := config.APIConfig{
		ClientID:     "id",
		ClientSecret: "secret",
		Host:         "api.cefiro.test",
		HTTP:         config.HTTPConfig{Port: 8443, Scheme: "https", TokenPath: "/token"},
		TLS:          config.TLSConfig{InsecureSkipVerify: true},
	}
	tm := newTokenManager(logger, apiCfg)
	require.NotNil(t, tm.httpClient)
	tr, ok := tm.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	require.True(t, tr.TLSClientConfig.InsecureSkipVerify)

	apiCfg.TLS.InsecureSkipVerify = false
	secure := newTokenManager(logger, apiCfg)
	require.NotNil(t, secure.httpClient)
	require.NotNil(t, secure.httpClient.CheckRedirect)
	transport, ok := secure.httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	require.False(t, transport.TLSClientConfig.InsecureSkipVerify)
}

// newTestTokenManager is the manager newTokenManager builds for the client
// "client-id", asking tokenURL for its tokens. Its renewal loop is not
// started.
func newTestTokenManager(t *testing.T, tokenURL string) *TokenManager {
	t.Helper()
	tm := newTokenManager(slog.New(slog.NewTextHandler(io.Discard, nil)), config.APIConfig{ClientID: "client-id", ClientSecret: "client-secret"})
	tm.tokenURL = tokenURL
	return tm
}
