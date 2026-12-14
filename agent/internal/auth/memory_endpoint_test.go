package auth

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"
)

// memoryEndpoint is the OAuth token endpoint as the manager's
// http.RoundTripper. Renewal tests run inside synctest bubbles, where only
// this works: httptest's socket I/O never counts as durably blocked, so fake
// time could not advance around it. No test using it opens a socket. Every
// request is recorded with its fake-time arrival, then served by handler; a
// nil handler refuses the connection, like a token endpoint that is down.
type memoryEndpoint struct {
	handler  http.Handler
	mu       sync.Mutex
	received []endpointRequest
}

type endpointRequest struct {
	at   time.Time
	url  string
	form url.Values
}

func (e *memoryEndpoint) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
		_ = r.Body.Close()
	}
	form, _ := url.ParseQuery(string(body))
	e.mu.Lock()
	e.received = append(e.received, endpointRequest{at: time.Now(), url: r.URL.String(), form: form})
	e.mu.Unlock()
	if e.handler == nil {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, r)
	response := rec.Result()
	response.Request = r
	return response, nil
}

func (e *memoryEndpoint) requests() []endpointRequest {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.received)
}

// arrivals is the fake time of every request, as offsets from start.
func (e *memoryEndpoint) arrivals(start time.Time) []time.Duration {
	var offsets []time.Duration
	for _, r := range e.requests() {
		offsets = append(offsets, r.at.Sub(start))
	}
	return offsets
}

// issueTokens answers every request with a new token valid for expiresIn
// seconds: ory_at_token_001_abcdef, then ..._002_..., and so on.
func issueTokens(expiresIn int) http.Handler {
	var mu sync.Mutex
	issued := 0
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		issued++
		n := issued
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"ory_at_token_%03d_abcdef","token_type":"bearer","expires_in":%d}`, n, expiresIn)
	})
}

// failWith answers every request with status and, when retryAfter is
// positive, a Retry-After of that many seconds.
func failWith(status int, retryAfter int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		}
		http.Error(w, "unavailable", status)
	})
}

// failFirst answers the first n requests with 503 and then issues tokens.
func failFirst(n int, then http.Handler) http.Handler {
	var mu sync.Mutex
	seen := 0
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen++
		failing := seen <= n
		mu.Unlock()
		if failing {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		then.ServeHTTP(w, r)
	})
}

// newMemoryTokenManager is newTestTokenManager on an in-memory endpoint. Its
// renewal loop is not started.
func newMemoryTokenManager(t *testing.T, endpoint *memoryEndpoint) *TokenManager {
	t.Helper()
	tm := newTestTokenManager(t, "https://api.cefiro.test/oauth2/token")
	tm.httpClient = newTokenHTTPClient()
	tm.httpClient.Transport = endpoint
	return tm
}

// recordingLogger keeps every record's message for assertions.
type recordingLogger struct {
	mu       sync.Mutex
	messages []string
}

func (l *recordingLogger) logger() *slog.Logger { return slog.New(l) }

func (l *recordingLogger) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (l *recordingLogger) Handle(_ context.Context, record slog.Record) error {
	l.mu.Lock()
	l.messages = append(l.messages, record.Message)
	l.mu.Unlock()
	return nil
}

func (l *recordingLogger) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *recordingLogger) WithGroup(string) slog.Handler { return l }

func (l *recordingLogger) logged(message string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Contains(l.messages, message)
}
