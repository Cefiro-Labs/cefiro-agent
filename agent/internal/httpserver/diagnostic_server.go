package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/monitoring"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/ratelimit"
)

const (
	contentTypeHeader = "Content-Type"

	// snapshotTimeout bounds one on-demand Ceph collection. It is longer than
	// the server's WriteTimeout, so the snapshot route extends its own write
	// deadline by snapshotWriteMargin past it.
	snapshotTimeout     = 20 * time.Second
	snapshotWriteMargin = 5 * time.Second
	// maxConcurrentSnapshots caps the RADOS collections the diagnostic server
	// runs at once. The per-IP rate limiter allows a burst of 20, and every
	// snapshot is a full collection against the customer's mons.
	maxConcurrentSnapshots = 2
)

// CephNamespaceSource and CephSnapshotSource expose only diagnostic reads.
type CephNamespaceSource interface{ Namespaces() []string }
type CephSnapshotSource interface {
	Collect(context.Context, string) (cephcontract.CephStateSnapshot, error)
}

// DiagnosticOptions is everything the diagnostic server serves. It is fixed
// when the server is built, so nothing a handler reads changes while it
// serves, and every dependency is required: NewAgent builds them all first.
type DiagnosticOptions struct {
	// Address is the listen address (AGENT_DIAGNOSTIC_ADDRESS).
	Address string
	// Version is the ldflags-injected agent version /info shows.
	Version string
	// ExposeSensitive serves the sensitive routes, which reveal cluster
	// internals or make the agent read Ceph (AGENT_DIAGNOSTIC_EXPOSE_SENSITIVE).
	// The server listens on all interfaces with no auth (the kubelet probes
	// the pod IP), so without it they answer 404.
	ExposeSensitive bool
	Health          *health.HealthService
	System          *monitoring.SystemMonitor
	CephNamespaces  CephNamespaceSource
	CephSnapshots   CephSnapshotSource
}

// DiagnosticServer is an HTTP server for diagnostic endpoints
type DiagnosticServer struct {
	logger *slog.Logger
	server *http.Server
	listen func(string, string) (net.Listener, error)
	// served is closed once Serve returned; nil before Start.
	served <-chan struct{}
	opts   DiagnosticOptions
	// rateLimiter is the per-client-IP limiter; it runs no goroutine, so the
	// server owns it with nothing to stop.
	rateLimiter *ratelimit.MultiKeyRateLimiter
	// snapshotSlots holds one token per running snapshot collection.
	snapshotSlots chan struct{}

	// table is the route table setupRoutes registered; the root page lists it.
	table []diagnosticRoute
}

// NewDiagnosticServer builds the diagnostic server on opts.
func NewDiagnosticServer(logger *slog.Logger, opts DiagnosticOptions) *DiagnosticServer {
	ds := &DiagnosticServer{
		logger:        logging.Component(logger, "diagnostic_server"),
		listen:        net.Listen,
		opts:          opts,
		rateLimiter:   ratelimit.NewMultiKeyRateLimiter(ratelimit.DefaultRateLimitConfig(), logging.Component(logger, "diagnostic_rl")),
		snapshotSlots: make(chan struct{}, maxConcurrentSnapshots),
	}

	mux := http.NewServeMux()
	ds.setupRoutes(mux)

	ds.server = &http.Server{
		Addr:         opts.Address,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	return ds
}

// routeAccess is who may call a diagnostic route
// (docs/specs/agent-diagnostics.md).
type routeAccess int

const (
	// accessHealth: ungated and never rate-limited; the kubelet probes these
	// by pod IP.
	accessHealth routeAccess = iota
	// accessOpen: ungated, rate-limited per client IP.
	accessOpen
	// accessSensitive: 404 unless AGENT_DIAGNOSTIC_EXPOSE_SENSITIVE, then
	// rate-limited per client IP.
	accessSensitive
)

// diagnosticRoute is one route of the diagnostic listener. Its pattern is
// both what the mux registers and what the root page lists.
type diagnosticRoute struct {
	pattern     string
	description string
	access      routeAccess
	handler     http.HandlerFunc
}

// routes is the listener's whole surface: setupRoutes registers exactly these
// routes, with the wrapper their access names, and the root page lists them.
// Any other path answers 404.
func (ds *DiagnosticServer) routes() []diagnosticRoute {
	return []diagnosticRoute{
		{pattern: "/health", description: "Health status summary", access: accessHealth, handler: ds.healthSummaryHandler()},
		{pattern: "/health/ready", description: "Kubernetes readiness probe", access: accessHealth, handler: ds.opts.Health.ReadinessHandler()},
		{pattern: "/health/live", description: "Kubernetes liveness probe", access: accessHealth, handler: ds.opts.Health.LivenessHandler()},
		{pattern: "/health/details", description: "Per-component health check details", access: accessSensitive, handler: ds.opts.Health.HTTPHandler()},
		{pattern: "/", description: "This information page", access: accessOpen, handler: ds.rootHandler()},
		{pattern: "/info", description: "Agent information", access: accessOpen, handler: ds.infoHandler()},
		{pattern: "/metrics", description: "Pointer to the real Prometheus metrics listener (metrics are not served on this port)", access: accessOpen, handler: ds.metricsHandler()},
		// Runtime counters (goroutines, heap, GC) are no secret: open.
		{pattern: "/system/stats", description: "System resource statistics", access: accessOpen, handler: ds.systemStatsHandler()},
		{pattern: "/ratelimit/stats", description: "Rate limiting statistics", access: accessOpen, handler: ds.rateLimitStatsHandler()},
		// Ceph namespaces and the on-demand snapshot reveal cluster internals,
		// and a snapshot is a full RADOS collection against the mons. The
		// pattern takes one path segment as the namespace, for any method.
		{pattern: "/ceph/namespaces", description: "List namespaces with Ceph connection info", access: accessSensitive, handler: ds.cephNamespacesHandler()},
		{pattern: "/ceph/{ns}/snapshot", description: "On-demand Ceph state snapshot for namespace", access: accessSensitive, handler: ds.cephSnapshotHandler()},
	}
}

// sensitive wraps a handler so it 404s unless sensitive routes were explicitly
// enabled, and rate-limits per client IP when enabled. Anyone who can reach the
// pod IP can hit this server, and /ceph/{ns}/snapshot runs a full on-demand
// RADOS collection against the customer's mons — unauthenticated exposure of
// that is both an info leak and a load vector.
func (ds *DiagnosticServer) sensitive(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !ds.opts.ExposeSensitive {
			http.NotFound(w, r)
			return
		}
		ds.rateLimited(h)(w, r)
	}
}

// rateLimited wraps a handler with the per-client-IP limiter but no gate. Used
// for the always-on diagnostic endpoints (/, /info, /metrics, /*/stats): they
// run on an unauthenticated listener reachable at the pod IP, and
// /system/stats forces a stop-the-world runtime.ReadMemStats, so an
// unthrottled caller is a load vector.
func (ds *DiagnosticServer) rateLimited(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := r.RemoteAddr
		if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
			key = host
		}
		if !ds.rateLimiter.Allow("diag:" + key) {
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		h(w, r)
	}
}

// setupRoutes registers the route table, each route behind the wrapper its
// access names.
func (ds *DiagnosticServer) setupRoutes(mux *http.ServeMux) {
	ds.table = ds.routes()
	for _, route := range ds.table {
		switch route.access {
		case accessHealth:
			mux.HandleFunc(route.pattern, route.handler)
		case accessOpen:
			mux.HandleFunc(route.pattern, ds.rateLimited(route.handler))
		default: // accessSensitive; any other value fails closed behind the gate
			mux.HandleFunc(route.pattern, ds.sensitive(route.handler))
		}
	}
}

// Start binds the listener and serves on it.
func (ds *DiagnosticServer) Start() error {
	ds.logger.Info("Starting diagnostic server", "address", ds.server.Addr)
	served, err := serve(ds.server, ds.listen, ds.logger, "diagnostic server")
	if err != nil {
		return err
	}
	ds.served = served
	return nil
}

// Stop shuts the server down within ctx, then closes the connections still
// open, which cancels their requests (a running snapshot collection among
// them), and returns once Serve returned.
func (ds *DiagnosticServer) Stop(ctx context.Context) error {
	ds.logger.Info("Stopping diagnostic server")
	return shutdown(ctx, ds.server, ds.served)
}

// healthSummaryHandler serves the ungated /health: status + version only, with
// the same status codes as the full handler. The per-checker messages and
// details leak cluster internals (the apiserver version, the Ceph namespaces
// and, when Hydra fails, the oauth2 error with the token endpoint URL) on a
// listener that has no auth and no NetworkPolicy by default: any pod can
// reach it by pod IP. The full payload lives at /health/details behind
// sensitive(). Runtime counters are not among the secrets: /system/stats
// serves them openly.
func (ds *DiagnosticServer) healthSummaryHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		h := ds.opts.Health.GetOverallHealth()
		w.Header().Set(contentTypeHeader, "application/json")
		w.WriteHeader(health.HTTPStatus(h.Status))
		if err := json.NewEncoder(w).Encode(map[string]any{
			"status":  h.Status,
			"version": h.Version,
		}); err != nil {
			ds.logger.Error("Failed to encode health response", "error", err)
		}
	}
}

// metricsHandler points callers at the real Prometheus endpoint. The
// diagnostic port used to serve a hardcoded plain-text stub here, which read
// as "the agent exports no metrics" to anyone debugging a live pod.
func (ds *DiagnosticServer) metricsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(contentTypeHeader, "text/plain")
		w.WriteHeader(http.StatusOK)
		// No literal port here: the compiled-in default (:8081) is not what gets
		// deployed (:9090, the chart's config.metricsPort), and printing it sent
		// people debugging a live pod to the wrong port. Name the knob instead —
		// that is always right, whatever the deployment sets.
		w.Write([]byte("# Prometheus metrics are served on the metrics listener (config metrics_address / env AGENT_METRICS_ADDRESS), not on the diagnostic port.\n"))
	}
}

// systemStatsHandler handles system statistics
func (ds *DiagnosticServer) systemStatsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		stats := ds.opts.System.GetCurrentStats()
		stats["timestamp"] = time.Now()
		ds.respondJSON(w, stats)
	}
}

// rateLimitStatsHandler handles rate limiting statistics
func (ds *DiagnosticServer) rateLimitStatsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ds.respondJSON(w, map[string]interface{}{
			"timestamp":    time.Now(),
			"rate_limiter": ds.rateLimiter.GetStats(),
		})
	}
}

// infoHandler serves the agent's name and version.
func (ds *DiagnosticServer) infoHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ds.respondJSON(w, map[string]interface{}{
			"timestamp": time.Now(),
			"agent": map[string]interface{}{
				"name":    "Cefiro Storage Agent",
				"version": ds.opts.Version,
			},
		})
	}
}

// cephNamespacesHandler serves /ceph/namespaces.
func (ds *DiagnosticServer) cephNamespacesHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ns := ds.opts.CephNamespaces.Namespaces()
		resp := map[string]any{"namespaces": ns, "count": len(ns), "timestamp": time.Now()}
		ds.respondJSON(w, resp)
	}
}

// cephSnapshotHandler serves /ceph/{ns}/snapshot: the mux gives it exactly
// one non-empty path segment as the namespace.
func (ds *DiagnosticServer) cephSnapshotHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		namespace := r.PathValue("ns")
		select {
		case ds.snapshotSlots <- struct{}{}:
			defer func() { <-ds.snapshotSlots }()
		default:
			w.Header().Set("Retry-After", "5")
			http.Error(w, "a Ceph snapshot collection is already running; retry later", http.StatusTooManyRequests)
			return
		}
		// The collection budget outlasts the server's WriteTimeout: extend
		// this response's write deadline, or a slow but successful snapshot
		// ends in a reset connection.
		if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(snapshotTimeout + snapshotWriteMargin)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			ds.logger.Warn("Could not extend the snapshot write deadline", "error", err)
		}
		ctx, cancel := context.WithTimeout(r.Context(), snapshotTimeout)
		defer cancel()
		snap, err := ds.opts.CephSnapshots.Collect(ctx, namespace)
		if err != nil {
			http.Error(w, "error collecting Ceph state: "+err.Error(), http.StatusBadGateway)
			return
		}
		ds.respondJSON(w, snap)
	}
}

// rootHandler handles the root endpoint with information about available endpoints
func (ds *DiagnosticServer) rootHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}

		// Advertise the gated routes only when they actually answer. Listing them
		// while ExposeSensitive is false (the default) both contradicts the real
		// surface — they 404 — and hands the agent's internals to anyone who can
		// reach the pod IP, which is exactly what the gate exists to prevent.
		routes := map[string]string{}
		for _, route := range ds.table {
			if route.access == accessSensitive && !ds.opts.ExposeSensitive {
				continue
			}
			routes[route.pattern] = route.description
		}

		ds.respondJSON(w, map[string]interface{}{
			"message":   "Cefiro Storage Agent Diagnostic Server",
			"timestamp": time.Now(),
			"endpoints": routes,
		})
	}
}

// respondJSON responde con JSON
func (ds *DiagnosticServer) respondJSON(w http.ResponseWriter, data interface{}) {
	w.Header().Set(contentTypeHeader, "application/json")

	if err := json.NewEncoder(w).Encode(data); err != nil {
		ds.logger.Error("Failed to encode JSON response", "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
	}
}
