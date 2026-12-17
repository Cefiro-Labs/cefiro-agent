package connection

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

func TestConnectionMonitorMetricsCountTransitionsWithoutInventingSends(t *testing.T) {
	for _, service := range []string{"command_stream", "report_changes"} {
		t.Run(service, func(t *testing.T) {
			runConnectionMetricsTransitionCase(t, service)
		})
	}
}

type connectionMetricExpectation struct {
	connected   bool
	transitions int64
	failures    int64
}

func runConnectionMetricsTransitionCase(t *testing.T, service string) {
	t.Helper()
	collector, g := metricstest.New(t)
	monitor := NewConnectionMonitor(slog.New(slog.NewTextHandler(io.Discard, nil)), config.ConnectionMonitorConfig{}, nil, collector)
	update := func(up bool) { monitor.observeCommandStream(context.Background(), up, time.Time{}) }
	if service == "report_changes" {
		update = func(up bool) { monitor.observeReportChanges(context.Background(), up, time.Time{}) }
	}
	// The first observation is neither a failure nor a transition.
	checks := []connectionMetricExpectation{{false, 0, 0}, {false, 0, 1}, {true, 1, 0}, {true, 1, 0}, {false, 2, 1}, {false, 2, 2}, {true, 3, 0}}
	for index, check := range checks {
		update(check.connected)
		counters, gauges := readConnectionMetrics(t, g, service)
		assertConnectionMetrics(t, index, check, counters, gauges)
	}
}

func readConnectionMetrics(t *testing.T, g *metricstest.Gatherer, service string) (map[string]int64, map[string]int64) {
	t.Helper()
	counters, gauges := map[string]int64{}, map[string]int64{}
	for _, name := range []string{"cefiro_storage_agent_connection_state_changes_total", "cefiro_storage_agent_connection_send_failures_total"} {
		counters[name] = int64(g.Counter(name))
	}
	for _, name := range []string{"cefiro_storage_agent_connection_service_consecutive_failures", "cefiro_storage_agent_connection_service_up"} {
		if value, ok := g.Gauge(name, "service", service); ok {
			gauges[name] = int64(value)
		}
	}
	return counters, gauges
}

func assertConnectionMetrics(t *testing.T, index int, check connectionMetricExpectation, counters, gauges map[string]int64) {
	t.Helper()
	if got := counters["cefiro_storage_agent_connection_state_changes_total"]; got != check.transitions {
		t.Errorf("observation %d: transitions=%d, want %d", index, got, check.transitions)
	}
	if got := counters["cefiro_storage_agent_connection_send_failures_total"]; got != 0 {
		t.Errorf("observation %d: send failures=%d without any send", index, got)
	}
	if got := gauges["cefiro_storage_agent_connection_service_consecutive_failures"]; got != check.failures {
		t.Errorf("observation %d: failure ticks=%d, want %d", index, got, check.failures)
	}
	wantState := int64(0)
	if check.connected {
		wantState = 1
	}
	if got, ok := gauges["cefiro_storage_agent_connection_service_up"]; !ok || got != wantState {
		t.Errorf("observation %d: state=%d present=%t, want %d", index, got, ok, wantState)
	}
}

// A stream whose service is not wired is never observed, so no series claims it
// is down: the gauges are written once per observation, by observe.
func TestUnobservedStreamPublishesNoStateGauge(t *testing.T) {
	collector, g := metricstest.New(t)
	monitor := NewConnectionMonitor(slog.New(slog.NewTextHandler(io.Discard, nil)), config.ConnectionMonitorConfig{}, nil, collector)
	monitor.SetServices(probe{healthy: true}, nil)
	monitor.performHealthCheck(t.Context())

	up, ok := g.Gauge("cefiro_storage_agent_connection_service_up", "service", "command_stream")
	if !ok || up != 1 {
		t.Fatalf("command_stream service_up = %v (present %t), want 1", up, ok)
	}
	if _, ok := g.Gauge("cefiro_storage_agent_connection_service_up", "service", "report_changes"); ok {
		t.Fatal("report_changes service_up is published for a stream never observed")
	}
	if _, ok := g.Gauge("cefiro_storage_agent_connection_service_consecutive_failures", "service", "report_changes"); ok {
		t.Fatal("report_changes failure count is published for a stream never observed")
	}
}
