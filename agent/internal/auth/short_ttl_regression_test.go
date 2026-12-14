package auth

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestShortTTLTokenIsCachedAcrossSequentialRequests(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"short_lived_valid_access_token","token_type":"Bearer","expires_in":60}`)
	}))
	defer server.Close()
	tm := newTestTokenManager(t, server.URL)
	defer func() { _ = tm.StopContext(context.Background()) }()
	for i := 0; i < 5; i++ {
		if _, err := tm.GetToken(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("renewed %d times for an unexpired short-TTL token", calls.Load())
	}
}
