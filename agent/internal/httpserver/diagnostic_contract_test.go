package httpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/ratelimit"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leakyChecker is a readiness checker whose message and details carry what
// the gate exists to hide: a token endpoint URL and a Ceph namespace.
type leakyChecker struct{ status health.HealthStatus }

func (leakyChecker) GetName() string { return "token_manager" }
func (c leakyChecker) CheckHealth(context.Context) health.ComponentHealth {
	return health.ComponentHealth{Name: "token_manager", Status: c.status,
		Message: "oauth2: cannot fetch token from https://api.example/oauth2/token",
		Details: map[string]any{"namespace": "rook-ceph"}}
}

// contractServer builds the diagnostic server as NewAgent does: a running
// health service, a system monitor and Ceph sources, with the server's own
// limiter. It must run inside a synctest bubble (the health loop).
func contractServer(t *testing.T, status health.HealthStatus, exposeSensitive bool) *DiagnosticServer {
	t.Helper()
	opts := testOptions()
	opts.Health.RegisterChecker(leakyChecker{status: status})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- opts.Health.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	synctest.Wait()
	require.Equal(t, status, opts.Health.GetOverallHealth().Status)

	opts.ExposeSensitive = exposeSensitive
	return NewDiagnosticServer(slog.New(slog.NewTextHandler(io.Discard, nil)), opts)
}

// clientPorts gives each request its own source port, as separate
// connections from one client have: the limit is per client IP.
var clientPorts atomic.Int32

// get sends GET path from clientIP to the handler the listener serves.
func (ds *DiagnosticServer) get(path, clientIP string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.RemoteAddr = net.JoinHostPort(clientIP, strconv.Itoa(40000+int(clientPorts.Add(1)%20000)))
	w := httptest.NewRecorder()
	ds.server.Handler.ServeHTTP(w, req)
	return w
}

// Spec: agent-diagnostics.md criterion 2. The ungated /health answers a JSON
// object with exactly status and version, 503 only when the agent is
// unhealthy (degraded is 200); the per-checker messages and details, which
// can name the token endpoint and the Ceph namespaces, never appear there.
func TestHealthReturnsOnlyStatusAndVersion(t *testing.T) {
	for status, code := range map[health.HealthStatus]int{
		health.HealthStatusHealthy:   http.StatusOK,
		health.HealthStatusDegraded:  http.StatusOK,
		health.HealthStatusUnhealthy: http.StatusServiceUnavailable,
	} {
		t.Run(string(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := contractServer(t, status, true).get("/health", "198.51.100.1")
				assert.Equal(t, code, w.Code)
				var body map[string]any
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
				assert.Equal(t, map[string]any{"status": string(status), "version": "test-version"}, body)
			})
		})
	}
}

// Spec: agent-diagnostics.md criterion 3. /health/details, the full health
// payload, answers 404 without AGENT_DIAGNOSTIC_EXPOSE_SENSITIVE, with a real
// health service registered, and serves the per-checker details with it.
func TestHealthDetailsIs404WithoutExposeSensitive(t *testing.T) {
	for _, expose := range []bool{false, true} {
		t.Run(fmt.Sprintf("expose=%t", expose), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := contractServer(t, health.HealthStatusHealthy, expose).get("/health/details", "198.51.100.1")
				if !expose {
					assert.Equal(t, http.StatusNotFound, w.Code)
					assert.NotContains(t, w.Body.String(), "oauth2")
					return
				}
				assert.Equal(t, http.StatusOK, w.Code)
				assert.Contains(t, w.Body.String(), "https://api.example/oauth2/token")
			})
		})
	}
}

// Spec: agent-diagnostics.md criterion 4. With the agent's limiter (10
// requests per second, burst 20, per client IP), every route but the health
// routes answers 429 once a client spent its burst, while another client
// keeps its own; the health routes, which the kubelet probes, are never
// limited.
func TestPerIPLimitAnswers429ButProbesAreExempt(t *testing.T) {
	limits := ratelimit.DefaultRateLimitConfig()
	require.Equal(t, &ratelimit.RateLimitConfig{RequestsPerSecond: 10, BurstSize: 20}, limits)
	limited := []string{"/", "/info", "/metrics", "/system/stats", "/ratelimit/stats",
		"/health/details", "/ceph/namespaces", "/ceph/rook-ceph/snapshot"}
	synctest.Test(t, func(t *testing.T) {
		server := contractServer(t, health.HealthStatusHealthy, true)
		// The fake clock stands still, so no token refills during the test.
		for i, path := range limited {
			client := fmt.Sprintf("198.51.100.%d", i+1)
			for range limits.BurstSize {
				require.NotEqual(t, http.StatusTooManyRequests, server.get(path, client).Code, path)
			}
			assert.Equal(t, http.StatusTooManyRequests, server.get(path, client).Code, "%s past the burst", path)
			assert.NotEqual(t, http.StatusTooManyRequests, server.get(path, "203.0.113.200").Code, "%s, another client", path)
		}
		for _, path := range []string{"/health", "/health/ready", "/health/live"} {
			for range 5 * limits.BurstSize {
				require.Equal(t, http.StatusOK, server.get(path, "192.0.2.1").Code, path)
			}
		}
	})
}

// Spec: agent-diagnostics.md criterion 3. The root page lists exactly the
// routes that answer: the gated ones only when they are exposed.
func TestRootPageListsExactlyTheServedRoutes(t *testing.T) {
	open := map[string]any{
		"/":                "This information page",
		"/health":          "Health status summary",
		"/health/ready":    "Kubernetes readiness probe",
		"/health/live":     "Kubernetes liveness probe",
		"/metrics":         "Pointer to the real Prometheus metrics listener (metrics are not served on this port)",
		"/system/stats":    "System resource statistics",
		"/ratelimit/stats": "Rate limiting statistics",
		"/info":            "Agent information",
	}
	gated := map[string]any{
		"/health/details":     "Per-component health check details",
		"/ceph/namespaces":    "List namespaces with Ceph connection info",
		"/ceph/{ns}/snapshot": "On-demand Ceph state snapshot for namespace",
	}
	for _, expose := range []bool{false, true} {
		t.Run(fmt.Sprintf("expose=%t", expose), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := contractServer(t, health.HealthStatusHealthy, expose).get("/", "198.51.100.1")
				require.Equal(t, http.StatusOK, w.Code)
				var page struct {
					Endpoints map[string]any `json:"endpoints"`
				}
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
				want := map[string]any{}
				for path, description := range open {
					want[path] = description
				}
				if expose {
					for path, description := range gated {
						want[path] = description
					}
				}
				assert.Equal(t, want, page.Endpoints)
			})
		})
	}
}

// Spec: agent-diagnostics.md criteria 1 and 7. The listener serves the
// declared routes and nothing else. The route table is the spec's list, each
// route with its access; each answers through its own registration on the
// mux the server serves, a gated one only with
// AGENT_DIAGNOSTIC_EXPOSE_SENSITIVE; any other path, a profiling path
// included, is 404, and so are the retired /debug/goroutines and
// /metrics/stats. The gating test used to list three routes by hand and build
// its server without a health service, so /health/details was never checked.
func TestEveryDiagnosticRouteIsDeclared(t *testing.T) {
	declared := map[string]routeAccess{
		"/health": accessHealth, "/health/ready": accessHealth, "/health/live": accessHealth,
		"/": accessOpen, "/info": accessOpen, "/metrics": accessOpen,
		"/system/stats": accessOpen, "/ratelimit/stats": accessOpen,
		"/health/details": accessSensitive, "/ceph/namespaces": accessSensitive,
		"/ceph/{ns}/snapshot": accessSensitive,
	}
	requestPath := func(pattern string) string {
		return strings.Replace(pattern, "{ns}", "rook-ceph", 1)
	}
	for _, expose := range []bool{false, true} {
		t.Run(fmt.Sprintf("expose=%t", expose), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := contractServer(t, health.HealthStatusHealthy, expose)
				table := map[string]routeAccess{}
				for _, route := range server.table {
					table[route.pattern] = route.access
				}
				require.Equal(t, declared, table)

				mux, ok := server.server.Handler.(*http.ServeMux)
				require.True(t, ok)
				for pattern, access := range declared {
					_, registered := mux.Handler(httptest.NewRequest(http.MethodGet, requestPath(pattern), nil))
					require.Equal(t, pattern, registered, "served by its own registration")
					code := server.get(requestPath(pattern), "198.51.100.1").Code
					if access == accessSensitive && !expose {
						assert.Equal(t, http.StatusNotFound, code, pattern)
					} else {
						assert.Equal(t, http.StatusOK, code, pattern)
					}
				}
				for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/vars", "/debug", "/healthz", "/admin",
					"/debug/goroutines", "/metrics/stats"} {
					assert.Equal(t, http.StatusNotFound, server.get(path, "198.51.100.1").Code, path)
				}
			})
		})
	}
}

// Spec: agent-diagnostics.md criterion 9. The snapshot route takes exactly
// one path segment as the namespace, whatever the method: a namespace with a
// slash, an empty one or a path that is not /ceph/{ns}/snapshot answers 404
// and collects nothing. The prefix route it replaces parsed the path by hand
// and collected "a/b" for /ceph/a/b/snapshot.
func TestCephSnapshotPatternRoute(t *testing.T) {
	var collected []string
	opts := testOptions()
	opts.ExposeSensitive = true
	opts.CephSnapshots = snapshotSourceFunc(func(_ context.Context, ns string) (cephcontract.CephStateSnapshot, error) {
		collected = append(collected, ns)
		return cephcontract.CephStateSnapshot{Namespace: ns}, nil
	})
	server := NewDiagnosticServer(slog.New(slog.NewTextHandler(io.Discard, nil)), opts)
	serve := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		server.server.Handler.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		return w
	}
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		assert.Equal(t, http.StatusOK, serve(method, "/ceph/rook-ceph/snapshot").Code, method)
	}
	for _, path := range []string{"/ceph/a/b/snapshot", "/ceph/rook-ceph/snapshot/", "/ceph/snapshot", "/cephonly", "/ceph/ns-only", "/ceph/rook-ceph"} {
		assert.Equal(t, http.StatusNotFound, serve(http.MethodGet, path).Code, path)
	}
	// The mux redirects an unclean path to its clean form, which is not a
	// snapshot path either.
	for _, path := range []string{"/ceph//snapshot", "/ceph/x/../snapshot"} {
		w := serve(http.MethodGet, path)
		assert.Equal(t, 3, w.Code/100, "%s redirects", path)
		assert.Equal(t, "/ceph/snapshot", w.Header().Get("Location"), path)
	}
	assert.Equal(t, []string{"rook-ceph", "rook-ceph"}, collected)
}

// Spec: agent-diagnostics.md criterion 7. No agent package links a profiling
// or variable-dump handler: net/http/pprof and expvar register themselves on
// the default mux at import, so not importing them is what keeps them off
// every listener.
func TestNoProfilingHandlerIsLinked(t *testing.T) {
	var found []string
	require.NoError(t, filepath.WalkDir("../..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, spec := range file.Imports {
			if importPath, _ := strconv.Unquote(spec.Path.Value); importPath == "net/http/pprof" || importPath == "expvar" {
				found = append(found, filepath.ToSlash(path)+": "+importPath)
			}
		}
		return nil
	}))
	require.Empty(t, found)
}
