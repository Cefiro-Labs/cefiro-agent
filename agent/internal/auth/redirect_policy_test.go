package auth

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestTokenEndpointRejectsRedirects(t *testing.T) {
	for _, code := range []int{301, 302, 307, 308} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			var calls atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"access_token":"must-not-be-accepted","expires_in":3600}`)
			}))
			defer target.Close()
			origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, code) }))
			defer origin.Close()
			tm := newTestTokenManager(t, origin.URL)
			defer func() { _ = tm.StopContext(context.Background()) }()
			tm.httpClient = newTokenHTTPClient()
			tm.httpClient.Transport = origin.Client().Transport
			_, err := tm.renewToken(t.Context())
			require.Error(t, err)
			var retrieve *oauth2.RetrieveError
			require.ErrorAs(t, err, &retrieve)
			require.Equal(t, code, retrieve.Response.StatusCode)
			require.Zero(t, calls.Load(), "credential requests must never reach redirect destination")
		})
	}
}

func TestTokenErrorPreservesRetryDataWithoutExposingBody(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, "sensitive-upstream-content")
	}))
	defer origin.Close()
	tm := newTestTokenManager(t, origin.URL)
	defer func() { _ = tm.StopContext(context.Background()) }()
	_, err := tm.renewToken(t.Context())
	require.Error(t, err)
	require.NotContains(t, err.Error(), "sensitive-upstream-content")
	var retrieve *oauth2.RetrieveError
	require.ErrorAs(t, err, &retrieve)
	require.Equal(t, "120", retrieve.Response.Header.Get("Retry-After"))
}
