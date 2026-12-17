package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// startupRetryConfig paces the startup retry with a fixed step.
func startupRetryConfig(step time.Duration) *config.Config {
	cfg := minimalTestConfig()
	cfg.ReconnectDelay, cfg.MaxReconnectDelay = step, step
	return cfg
}

func TestStartupOutageSurvivesMultipleRounds(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	attempts := 0
	err := retryStartup(ctx, testLogger(), startupRetryConfig(time.Millisecond), func(context.Context) error {
		attempts++
		if attempts <= 8 {
			return status.Error(codes.Unavailable, "IAM unavailable")
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 9, attempts)
}

func TestStartupPermanentErrorAndCancellation(t *testing.T) {
	permanent := errors.New("invalid local configuration")
	require.ErrorIs(t, retryStartup(t.Context(), testLogger(), startupRetryConfig(time.Hour), func(context.Context) error { return permanent }), permanent)
	ctx, cancel := context.WithCancel(t.Context())
	err := retryStartup(ctx, testLogger(), startupRetryConfig(time.Hour), func(context.Context) error { cancel(); return status.Error(codes.Unavailable, "down") })
	require.ErrorIs(t, err, context.Canceled)
}

// roundTripFunc answers a request in memory.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Spec: docs/specs/agent-connection.md, criterion 55 and Lifecycle step 3.
// The pre-flight is one loop: each startup attempt runs the checks once,
// within 45 s, and the startup retry (reconnectPolicy) paces the next one.
// Against a Kubernetes API that keeps answering 503 (transient), the version
// probe runs once per attempt and the waits between probes are the startup
// retry's. An attempt whose checks hang ends at 45 s and
// is retried like any transient failure; one that fails for good ends the
// pre-flight at once. Each attempt used to run its own retry loop
// inside the startup retry.
func TestPreflightSingleLoopWithPerAttemptBudget(t *testing.T) {
	t.Run("one check per startup attempt", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var probes []time.Time
			kube, err := kubernetes.NewForConfig(&rest.Config{Host: "https://kube.invalid", Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				probes = append(probes, time.Now())
				if len(probes) == 8 {
					cancel() // a signal
				}
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","apiVersion":"v1","status":"Failure","code":503,"reason":"ServiceUnavailable"}`)),
					Request:    r,
				}, nil
			})})
			require.NoError(t, err)
			cfg := minimalTestConfig()
			cfg.ReconnectDelay, cfg.MaxReconnectDelay, cfg.RetryBackoffMultiplier = 3*time.Second, 40*time.Second, 3

			err = runPreFlight(ctx, testLogger(), kube, &fakeTokenManager{}, cfg)
			require.ErrorIs(t, err, context.Canceled, "a signal ends the pre-flight with the context's error")
			require.Len(t, probes, 8)
			policy := reconnectPolicy(cfg)
			step := policy.First()
			for i := 1; i < len(probes); i++ {
				inFinalQuarter(t, policy, "next pre-flight attempt", probes[i].Sub(probes[i-1]), step)
				step = policy.Next(step)
			}
		})
	})

	t.Run("each attempt within 45 s", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cfg := startupRetryConfig(time.Second)
			var starts []time.Time
			err := retryPreflight(t.Context(), testLogger(), cfg, func(ctx context.Context) error {
				starts = append(starts, time.Now())
				deadline, ok := ctx.Deadline()
				require.True(t, ok, "an attempt without a deadline")
				require.Equal(t, preflightBudget, time.Until(deadline))
				if len(starts) <= 2 {
					<-ctx.Done() // the checks hang on a silent dependency
					return fmt.Errorf("kubernetes api check failed: %w", ctx.Err())
				}
				return nil
			})
			require.NoError(t, err)
			require.Len(t, starts, 3)
			for i := 1; i < len(starts); i++ {
				gap := starts[i].Sub(starts[i-1])
				require.True(t, gap > preflightBudget+750*time.Millisecond && gap <= preflightBudget+time.Second,
					"attempt %d began %v after the previous one, want 45 s and one startup retry wait", i+1, gap)
			}
		})
	})

	t.Run("a permanent failure stops at once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			denied := errors.New("checker rbac_permission: kubernetes rbac check failed: permission denied")
			require.False(t, agenterrors.IsTransient(denied))
			attempts := 0
			start := time.Now()
			err := retryPreflight(t.Context(), testLogger(), startupRetryConfig(time.Hour), func(context.Context) error {
				attempts++
				return denied
			})
			require.ErrorIs(t, err, denied)
			require.Equal(t, 1, attempts)
			require.Zero(t, time.Since(start))
		})
	})
}

// newPreflightKubeClientset is a Kubernetes API that answers the pre-flight:
// its version, and every access review allowed.
func newPreflightKubeClientset(t *testing.T) *kubernetes.Clientset {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"gitVersion": "v1.28.0"})
	})
	mux.HandleFunc("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(&authorizationv1.SelfSubjectAccessReview{
			Status: authorizationv1.SubjectAccessReviewStatus{Allowed: true},
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL, Timeout: 2 * time.Second})
	require.NoError(t, err)
	return cs
}

// The pre-flight passes against a reachable Kubernetes API and API health
// endpoint, and its API check reads the token.
func TestRunPreFlight_Success(t *testing.T) {
	apiSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" && r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(apiSrv.Close)
	host, portStr, err := net.SplitHostPort(apiSrv.Listener.Addr().String())
	require.NoError(t, err)
	port, err := net.LookupPort("tcp", portStr)
	require.NoError(t, err)

	cfg := minimalTestConfig()
	cfg.API = config.APIConfig{Host: host, HTTP: config.HTTPConfig{Port: port, Scheme: "https"}, TLS: config.TLSConfig{InsecureSkipVerify: true}}
	tm := &fakeTokenManager{}
	require.NoError(t, runPreFlight(context.Background(), slog.New(slog.DiscardHandler), newPreflightKubeClientset(t), tm, cfg))
	require.Positive(t, tm.reads.Load(), "the API check read the token")
}
