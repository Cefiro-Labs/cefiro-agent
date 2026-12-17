package httpserver

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// MetricsServer is the Prometheus metrics listener (AGENT_METRICS_ADDRESS):
// /metrics serves the default registry plus the extra gatherers.
type MetricsServer struct {
	logger *slog.Logger
	server *http.Server
	listen func(string, string) (net.Listener, error)
	// served is closed once Serve returned; nil before Start.
	served <-chan struct{}
}

// NewMetricsServer builds the metrics listener on address. Pass
// scraper.Manager.Registry() among extraGatherers to include the scraper's
// service-discovery and scrape metrics.
func NewMetricsServer(address string, logger *slog.Logger, extraGatherers ...prometheus.Gatherer) *MetricsServer {
	mux := http.NewServeMux()
	gatherers := append(prometheus.Gatherers{prometheus.DefaultGatherer}, extraGatherers...)
	mux.Handle("/metrics", promhttp.HandlerFor(gatherers, promhttp.HandlerOpts{}))
	return &MetricsServer{
		logger: logging.Component(logger, "metrics_server"),
		server: &http.Server{Addr: address, Handler: mux, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 120 * time.Second},
		listen: net.Listen,
	}
}

// Start binds the listener and serves on it.
func (m *MetricsServer) Start() error {
	served, err := serve(m.server, m.listen, m.logger, "metrics server")
	if err != nil {
		return err
	}
	m.served = served
	m.logger.Info("starting metrics server", "address", m.server.Addr)
	return nil
}

// Stop shuts the server down within ctx, then closes what is still open, and
// returns once Serve returned.
func (m *MetricsServer) Stop(ctx context.Context) error {
	m.logger.Info("stopping metrics server", "address", m.server.Addr)
	return shutdown(ctx, m.server, m.served)
}
