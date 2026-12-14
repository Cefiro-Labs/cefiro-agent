package auth

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-connection.md, credential rotation. Readiness blames
// the credentials Secret only when the token endpoint rejected the client
// (401 or invalid_client); a wrong token path or a refused scope names that
// instead, because updating the Secret would not fix it.
func TestTokenRejectionMessageNamesTheCause(t *testing.T) {
	for _, tc := range []struct {
		name, body  string
		code        int
		contains    []string
		notContains []string
	}{
		{"401", `{"error":"invalid_client"}`, 401, []string{"credentials rejected", "Secret"}, nil},
		{"401 without body", ``, 401, []string{"credentials rejected", "Secret"}, nil},
		{"400 invalid_client", `{"error":"invalid_client"}`, 400, []string{"credentials rejected", "Secret"}, nil},
		{"404 token path", `not found`, 404, []string{"HTTP 404", "AGENT_API_HTTP_TOKEN_PATH"}, []string{"Secret", "credentials rejected"}},
		{"400 invalid_scope", `{"error":"invalid_scope"}`, 400, []string{"invalid_scope", "refused the requested scopes"}, []string{"Secret", "credentials rejected"}},
		{"403 other", `{"error":"access_denied"}`, 403, []string{"HTTP 403", "access_denied"}, []string{"Secret", "credentials rejected"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.body != "" && tc.body[0] == '{' {
					w.Header().Set("Content-Type", "application/json")
				}
				w.WriteHeader(tc.code)
				fmt.Fprint(w, tc.body)
			}))
			defer ts.Close()
			tm := newTestTokenManager(t, ts.URL)
			defer func() { _ = tm.StopContext(context.Background()) }()
			_, err := tm.GetToken(t.Context())
			require.Error(t, err)
			_, cached := tm.CachedToken()
			require.Error(t, cached)
			for _, want := range tc.contains {
				require.Contains(t, cached.Error(), want)
			}
			for _, unwanted := range tc.notContains {
				require.NotContains(t, cached.Error(), unwanted)
			}
		})
	}
}
