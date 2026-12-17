package metrics

import "github.com/prometheus/client_golang/prometheus"

// The agent-wide counters have callers without a Collector (the error handler,
// every recover site), so they are package-level families on the default
// registry, like cefiro_storage_agent_data_dropped_total.
var (
	// errorsTotal counts every error the agent handled
	// (docs/specs/agent-metrics.md criterion 4).
	errorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cefiro_storage_agent_errors_total",
		Help: "Errors handled by the agent, by component, operation, type and severity.",
	}, []string{"component", "operation", "type", "severity"})

	// panicsTotal counts every panic the agent recovers
	// (docs/specs/agent-metrics.md criterion 10).
	panicsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cefiro_storage_agent_panics_total",
		Help: "Panics recovered by the agent, by component and operation.",
	}, []string{"component", "operation"})
)

func init() {
	prometheus.MustRegister(errorsTotal, panicsTotal)
}

// CountError adds one handled error to cefiro_storage_agent_errors_total.
// ErrorHandler.HandleError calls it. component and operation are code
// literals, never object names; errorType and severity are the handler's
// closed vocabularies.
func CountError(component, operation, errorType, severity string) {
	errorsTotal.WithLabelValues(component, operation, errorType, severity).Inc()
}

// CountPanic adds one recovered panic to cefiro_storage_agent_panics_total. It is for
// packages that have no ErrorHandler; ErrorHandler.HandlePanic counts its own.
// component and operation are code literals, never object names.
func CountPanic(component, operation string) {
	panicsTotal.WithLabelValues(component, operation).Inc()
}
