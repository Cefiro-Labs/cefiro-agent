package metrics

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// Collector holds the agent's metric families. They are unexported: callers go
// through the Record* methods, which fix each family's label keys here, so the
// inventory test sees every label a family can carry
// (docs/specs/agent-metrics.md, criterion 2).
type Collector struct {
	// commandDuration times every processed command; its _count is the
	// number of commands, by payload_type and outcome.
	commandDuration *prometheus.HistogramVec
	heartbeatsTotal *prometheus.CounterVec
	// commandHandlersAbandoned counts handlers still running at the agent's
	// handler bound. Completed results that never reached the API are counted
	// by CountDrop(DropCommand, reason).
	commandHandlersAbandoned *prometheus.CounterVec
	// commandLegacyWrites counts Kubernetes writes that arrived as a legacy
	// payload instead of its generic form (label: payload_type).
	commandLegacyWrites *prometheus.CounterVec

	connectionAttempts  *prometheus.CounterVec
	healthCheckFailures *prometheus.CounterVec

	// CephConnManager metrics.
	cephParseErrors     *prometheus.CounterVec
	cephConnInfoUpdates *prometheus.CounterVec

	// Ceph connectivity metrics: the reading each Ceph collect records
	cephConnectivityAttempts *prometheus.CounterVec
	cephConnectivityLatency  *prometheus.HistogramVec

	// Connection state detection metrics
	heartbeatFailures      *prometheus.CounterVec
	sendFailures           *prometheus.CounterVec
	connectionStateChanges *prometheus.CounterVec

	// Retry/backoff: each wait before a retry; its _count is the number of
	// retries begun.
	retryDelay *prometheus.HistogramVec

	// ConnectionMonitor metrics
	connectionMonitorHealthChecks   *prometheus.CounterVec
	connectionMonitorRebootTriggers *prometheus.CounterVec

	// Latest values of the gauges. These are point-in-time readings (queue
	// depth, connectivity/service state, last-update timestamps): the setters
	// store the latest value and a scrape reports what is stored, instead of
	// adding absolute readings into counters. The Go runtime's readings are the
	// Go collector's go_* families on the same endpoint.
	cephConnectivity    *gaugeSet // label: namespace
	cephWatchers        *gaugeSet // labels: namespace, kind
	reportState         *gaugeSet // label: state
	changeQueueLength   *gaugeSet // no label
	connMonServiceState *gaugeSet // label: service
	connMonFailureCount *gaugeSet // label: service
	cephLastUpdate      *gaugeSet // label: namespace

	// families records what the builder registered, for the inventory test.
	families []family
}

// family is one registered metric as the naming gate saw it.
type family struct {
	name     string
	kind     Kind
	specKind string // the spec Inventory's kind: counter, gauge, up/down counter or histogram
}

// defaultBuckets are the histogram bounds the agent's duration families have
// always served, kept so a scraper's `le` values do not change with the
// library. They are millisecond-shaped bounds applied to values in seconds.
var defaultBuckets = []float64{0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000}

// fineBuckets are defaultBuckets with bounds below 5 s added, for the two
// families whose values are mostly under a second: the command duration and
// the Ceph connectivity round trip. Every default bound stays, so a query on
// an old `le` keeps its meaning; no other family takes them, which would only
// add series.
var fineBuckets = []float64{0, 0.005, 0.025, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000}

// builder registers metric families on reg and captures the first failure,
// letting NewCollector declare every family inline (one line each) and check
// once at the end, instead of repeating a create+if-err block per family.
type builder struct {
	reg        prometheus.Registerer
	err        error
	registered []prometheus.Collector
	families   []family
}

// add validates name against kind, then registers c. After the first failure
// it does nothing.
func (b *builder) add(name string, kind Kind, specKind string, c prometheus.Collector) {
	if b.err != nil {
		return
	}
	if err := ValidateName(name, kind); err != nil {
		b.err = err
		return
	}
	if err := b.reg.Register(c); err != nil {
		b.err = fmt.Errorf("failed to register %s: %w", name, err)
		return
	}
	b.registered = append(b.registered, c)
	b.families = append(b.families, family{name: name, kind: kind, specKind: specKind})
}

func (b *builder) counter(name, help string, labels ...string) *prometheus.CounterVec {
	v := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	b.add(name, KindCounter, "counter", v)
	return v
}

// histogram creates a histogram in seconds with the default bounds.
func (b *builder) histogram(name, help string, labels ...string) *prometheus.HistogramVec {
	return b.histogramWith(defaultBuckets, name, help, labels...)
}

// fineHistogram creates a histogram in seconds with the bounds below 5 s.
func (b *builder) fineHistogram(name, help string, labels ...string) *prometheus.HistogramVec {
	return b.histogramWith(fineBuckets, name, help, labels...)
}

func (b *builder) histogramWith(buckets []float64, name, help string, labels ...string) *prometheus.HistogramVec {
	v := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: name, Help: help, Buckets: buckets}, labels)
	b.add(name, KindHistogram, "histogram", v)
	return v
}

// gauge creates a gaugeSet; specKind is the kind the spec Inventory states.
func (b *builder) gauge(name, help, specKind string, labels ...string) *gaugeSet {
	g := newGaugeSet(name, help, labels)
	b.add(name, KindGauge, specKind, g)
	return g
}

// NewCollector creates the collector and registers its families on reg
// (prometheus.DefaultRegisterer in production, a private registry in tests).
// A second collector on the same registry fails with
// prometheus.AlreadyRegisteredError.
func NewCollector(reg prometheus.Registerer) (*Collector, error) {
	b := &builder{reg: reg}
	c := &Collector{
		commandDuration: b.fineHistogram("cefiro_storage_agent_command_duration_seconds", "The execution time of commands in seconds.", "payload_type", "outcome"),
		heartbeatsTotal: b.counter("cefiro_storage_agent_connection_heartbeats_total", "Heartbeats sent to the platform."),

		commandHandlersAbandoned: b.counter("cefiro_storage_agent_command_handlers_abandoned_total", "Command handlers still running when the agent's handler bound expired.", "type"),
		commandLegacyWrites:      b.counter("cefiro_storage_agent_command_legacy_writes_total", "Kubernetes writes received as a legacy payload instead of its generic form, by payload type.", "payload_type"),

		connectionAttempts:  b.counter("cefiro_storage_agent_connection_attempts_total", "Stream connection attempts by endpoint and result.", "endpoint", "protocol", "result"),
		healthCheckFailures: b.counter("cefiro_storage_agent_health_check_failures_total", "Health checks that reported a status other than healthy, by check.", "check"),

		cephParseErrors:     b.counter("cefiro_storage_agent_ceph_parse_errors_total", "Ceph parsing errors (Secrets/ConfigMaps).", "kind", "namespace", "reason"),
		cephConnInfoUpdates: b.counter("cefiro_storage_agent_ceph_conninfo_updates_total", "CephConnInfo updates per namespace.", "namespace"),

		cephConnectivityAttempts: b.counter("cefiro_storage_agent_ceph_connectivity_attempts_total", "Ceph connectivity readings by result, one per collect of a namespace.", "namespace", "result"),
		cephConnectivityLatency:  b.fineHistogram("cefiro_storage_agent_ceph_connectivity_latency_seconds", "Round trip of a Ceph collect's first answered command on its cached connection.", "namespace"),

		retryDelay: b.histogram("cefiro_storage_agent_retry_delay_seconds", "Backoff delay applied before a retry attempt.", "operation"),

		heartbeatFailures:      b.counter("cefiro_storage_agent_connection_heartbeat_failures_total", "Heartbeats that failed to send."),
		sendFailures:           b.counter("cefiro_storage_agent_connection_send_failures_total", "Command stream sends that failed."),
		connectionStateChanges: b.counter("cefiro_storage_agent_connection_state_changes_total", "Stream connection state changes seen by the connection monitor."),

		connectionMonitorHealthChecks:   b.counter("cefiro_storage_agent_connection_health_checks_total", "Health checks performed by the connection monitor, by result.", "result"),
		connectionMonitorRebootTriggers: b.counter("cefiro_storage_agent_connection_reboot_triggers_total", "Stream reboots triggered by the connection monitor, by reason.", "reason"),

		cephWatchers:        b.gauge("cefiro_storage_agent_ceph_watchers_active", "Active Rook Secret/ConfigMap watchers per Ceph namespace and kind.", "up/down counter", "namespace", "kind"),
		cephConnectivity:    b.gauge("cefiro_storage_agent_ceph_connectivity_up", "Ceph monitor reachability (1=reachable, 0=unreachable).", "gauge", "namespace"),
		cephLastUpdate:      b.gauge("cefiro_storage_agent_ceph_conninfo_last_update_timestamp_seconds", "Unix timestamp (seconds) of last CephConnInfo update per namespace.", "gauge", "namespace"),
		reportState:         b.gauge("cefiro_storage_agent_reporting_state", "Report persistence state: Unix seconds of the last persistence ACK and of the receipt awaited since.", "gauge", "state"),
		changeQueueLength:   b.gauge("cefiro_storage_agent_reporting_queue_depth", "Change sets waiting in the reporting queue in front of the stream.", "gauge"),
		connMonServiceState: b.gauge("cefiro_storage_agent_connection_service_up", "Stream state seen by the connection monitor (1=connected, 0=disconnected).", "gauge", "service"),
		connMonFailureCount: b.gauge("cefiro_storage_agent_connection_service_consecutive_failures", "Consecutive failures of a stream seen by the connection monitor.", "gauge", "service"),
	}
	if b.err != nil {
		for _, done := range b.registered {
			reg.Unregister(done)
		}
		return nil, b.err
	}
	c.families = b.families
	return c, nil
}

// Recording methods are organized by the spec's subsystems in separate files:
//   - collector_command.go: command durations, abandoned handlers, legacy writes
//   - collector_connection.go: connection attempts, heartbeats, stream failures, connection monitor
//   - collector_ceph.go: Ceph watchers, connectivity, parsing
//   - collector_reporting.go: reporting queue and state, retry delays, health check failures
