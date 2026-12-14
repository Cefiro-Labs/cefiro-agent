package auth

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-self-termination.md, criterion 3, and
// docs/specs/agent-connection.md, credential rotation. Only a 401 whose OAuth
// code is invalid_client, or absent, counts as a client rejection (and
// invalid_client with another 4xx). The API's token proxy now passes Hydra's
// status and code, so a 401 with another code is a configuration problem a
// new Secret cannot fix: it neither feeds the exit streak nor blames the
// Secret. An "error" that is not an RFC 6749 code, such as the prose an older
// proxy sent with every 401, counts as absent, so an agent behind an older API
// keeps its credential exit. The bodies are the ones the proxy emits.
func TestClientRejectionNeedsInvalidClientCode(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		rejected bool
	}{
		{"401 invalid_client", 401, `{"error":"invalid_client"}`, true},
		{"401 without a code", 401, `{}`, true},
		{"401 without a body", 401, ``, true},
		{"401 from an older proxy", 401, `{"error":"Invalid client credentials","message":"Invalid client credentials"}`, true},
		{"401 request_unauthorized", 401, `{"error":"request_unauthorized"}`, false},
		{"401 token_inactive", 401, `{"error":"token_inactive"}`, false},
		{"400 invalid_client", 400, `{"error":"invalid_client"}`, true},
		{"400 unauthorized_client", 400, `{"error":"unauthorized_client"}`, false},
		{"400 invalid_grant", 400, `{"error":"invalid_grant"}`, false},
		{"403 access_denied", 403, `{"error":"access_denied"}`, false},
		{"404 no token route", 404, `{"error":"Identity provider rejected token request"}`, false},
		{"429 invalid_client", 429, `{"error":"invalid_client"}`, false},
		{"503 invalid_client", 503, `{"error":"invalid_client"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, tc.body)
			}))
			defer ts.Close()
			tm := newTestTokenManager(t, ts.URL)
			defer func() { _ = tm.StopContext(context.Background()) }()
			_, err := tm.GetToken(t.Context())
			require.Error(t, err)

			want := tokenOtherFailure
			if tc.rejected {
				want = tokenClientRejected
			}
			require.Equal(t, want, classifyTokenOutcome(err), "exit streak")
			_, cached := tm.CachedToken()
			require.Error(t, cached)
			if tc.rejected {
				require.Contains(t, cached.Error(), "update the credentials Secret")
			} else {
				require.NotContains(t, cached.Error(), "Secret")
			}
		})
	}
}
