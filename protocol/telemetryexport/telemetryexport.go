// Package telemetryexport is the contract of telemetry export between the API and the agent
// (docs/specs/telemetry-export.md): a destination and its customization, the document the API sends an agent, the
// state the agent answers, and the one validation both sides run.
package telemetryexport

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Capability is what an agent that runs telemetry_export_request advertises, and the protocol of a Document and a
// Status (criteria 18 and 20).
const Capability = "telemetry-export-v1"

// The actions of telemetry_export_request. Any other action is refused by the agent and classified as ActionApply
// is (criterion 19).
const (
	ActionApply  = "apply"
	ActionStatus = "status"
)

// The kinds of a destination (D1).
const (
	KindRemoteWrite = "prometheus_remote_write"
	KindOTLP        = "otlp_http"
	KindLoki        = "loki"
	KindHTTPJSON    = "http_json"
)

// The signals.
const (
	SignalMetrics = "metrics"
	SignalLogs    = "logs"
)

// The authentication kinds (D6).
const (
	AuthNone   = "none"
	AuthBasic  = "basic"
	AuthBearer = "bearer"
	AuthHeader = "header"
)

// The formats (D7).
const (
	LogLineRaw      = "raw"
	LogLineJSON     = "json"
	PayloadNDJSON   = "ndjson"
	PayloadArray    = "array"
	CompressionNone = "none"
	CompressionGzip = "gzip"
)

// The bounds of the spec's Bounds table.
const (
	MaxDestinations   = 5
	MaxNameLength     = 63
	MaxEndpointBytes  = 2048
	MaxUsernameBytes  = 256
	MaxSecretBytes    = 4096
	MaxHeaders        = 10
	MaxHeaderValue    = 1024
	MaxCABundleBytes  = 32 << 10
	MaxDroppedLabels  = 32
	MaxRenamedLabels  = 16
	MaxAddedLabels    = 16
	MaxLabelValue     = 256
	MaxFilterEntries  = 32
	MaxFilterEntry    = 256
	MinItems          = 100
	MaxItems          = 5000
	DefaultItems      = 1000
	MinSeconds        = 1
	MaxSeconds        = 60
	DefaultFlush      = 5
	DefaultTimeout    = 10
	NameLabel         = "__name__"
	JobLabel          = "job"
	LabelNamespace    = "namespace"
	LabelPod          = "pod"
	LabelContainer    = "container"
	MaxDocumentBytes  = 1 << 20
	StateDisabled     = "disabled"
	StateIdle         = "idle"
	StateDelivering   = "delivering"
	StateFailing      = "failing"
	StateUnknown      = "unknown"
	ErrorTimeout      = "timeout"
	ErrorConnection   = "connection_failed"
	ErrorTLS          = "tls_failed"
	ErrorTarget       = "target_refused"
	ErrorPartial      = "partial_rejection"
	ErrorInvalidAck   = "invalid_acknowledgement"
	ErrorHTTPPrefix   = "http_"
	DropQueueFull     = "queue_full"
	DropRejected      = "backend_rejected"
	DropUnavailable   = "backend_unavailable"
	QueueItems        = 20000
	QueueBytes        = 16 << 20
	MaxBatchAge       = 5 * time.Minute
	StatusReadTimeout = 3 * time.Second
)

// The agent's own label (D16): every series and log entry the agent exports carries AgentLabel with the agent's name
// in Cefiro, an RFC 1123 label of at most MaxAgentNameBytes (agents.name).
const (
	AgentLabel        = "cefiro_agent"
	MaxAgentNameBytes = 63
)

// Destination is one external endpoint of one agent, with one signal, its credentials and its customization.
type Destination struct {
	ID       string            `json:"id"`
	Name     string            `json:"name"`
	Kind     string            `json:"kind"`
	Signal   string            `json:"signal"`
	Enabled  bool              `json:"enabled"`
	Endpoint string            `json:"endpoint"`
	Auth     Auth              `json:"auth"`
	Headers  map[string]string `json:"headers" extensions:"x-nullable"`
	TLS      TLS               `json:"tls"`
	Labels   Labels            `json:"labels"`
	Metrics  MetricFilter      `json:"metrics"`
	Logs     LogFilter         `json:"logs"`
	Format   Format            `json:"format"`
	Delivery Delivery          `json:"delivery"`
}

// Auth is how a destination authenticates. Secret is the password, the token or the header's value; it is set only
// in a Document and in a write's input, never in an answer (criterion 2).
type Auth struct {
	Kind     string `json:"kind"`
	Username string `json:"username,omitempty"`
	Header   string `json:"header,omitempty"`
	Secret   string `json:"secret,omitempty"`
}

// TLS is the transport's verification.
type TLS struct {
	InsecureSkipVerify bool   `json:"insecure_skip_verify"`
	CABundle           string `json:"ca_bundle,omitempty"`
}

// Labels is the transformation of a series' or an entry's labels, applied in the order drop, rename, add
// (criterion 25).
type Labels struct {
	Drop   []string          `json:"drop"`
	Rename map[string]string `json:"rename" extensions:"x-nullable"`
	Add    map[string]string `json:"add" extensions:"x-nullable"`
}

// MetricFilter selects the series of a metrics destination (criterion 23).
type MetricFilter struct {
	Include []string `json:"include"`
	Exclude []string `json:"exclude"`
	Jobs    []string `json:"jobs"`
	// ExcludeJobs are the scrape jobs never sent; an excluded job wins over Jobs.
	ExcludeJobs []string `json:"exclude_jobs"`
}

// LogFilter selects the entries of a logs destination (criterion 24).
type LogFilter struct {
	Namespaces []string `json:"namespaces"`
	Pods       []string `json:"pods"`
	Containers []string `json:"containers"`
	Contains   []string `json:"contains"`
	Excludes   []string `json:"excludes"`
	// The exclusion lists are globs like their inclusion lists; an excluded source wins over an included one.
	ExcludeNamespaces []string `json:"exclude_namespaces"`
	ExcludePods       []string `json:"exclude_pods"`
	ExcludeContainers []string `json:"exclude_containers"`
}

// Format is the body's shape, by kind: LogLine for loki, Payload for http_json, Compression for every kind but
// prometheus_remote_write (always snappy).
type Format struct {
	LogLine     string `json:"log_line,omitempty"`
	Payload     string `json:"payload,omitempty"`
	Compression string `json:"compression,omitempty"`
}

// Delivery is the batching of a destination.
type Delivery struct {
	MaxItems       int `json:"max_items"`
	FlushSeconds   int `json:"flush_seconds"`
	TimeoutSeconds int `json:"timeout_seconds"`
}

// Document is every enabled destination of one agent, credentials in clear, as the API sends it.
type Document struct {
	Protocol     string        `json:"protocol"`
	Destinations []Destination `json:"destinations"`
}

// NewDocument is the document of the destinations, in the order given.
func NewDocument(destinations []Destination) Document {
	if destinations == nil {
		destinations = []Destination{}
	}
	return Document{Protocol: Capability, Destinations: destinations}
}

// Revision is the SHA-256 of the document's JSON: what tells an applied document from the stored one. It is never
// part of an HTTP answer (it is derived from the credentials).
func (d Document) Revision() string {
	encoded, err := json.Marshal(d)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// Status is the agent's answer to both actions: the revision it runs and each destination's state (criterion 34).
type Status struct {
	Protocol     string              `json:"protocol"`
	Revision     string              `json:"revision"`
	Destinations []DestinationStatus `json:"destinations"`
}

// DestinationStatus is one destination's state since its document was applied. LastError is a class (ErrorTimeout,
// ErrorConnection, ErrorTLS, ErrorTarget, ErrorPartial, ErrorInvalidAck or ErrorHTTPPrefix and the status), never a body or a header.
type DestinationStatus struct {
	ID            string     `json:"id"`
	State         string     `json:"state"`
	LastSuccessAt *time.Time `json:"last_success_at" extensions:"x-nullable"`
	LastErrorAt   *time.Time `json:"last_error_at" extensions:"x-nullable"`
	LastError     string     `json:"last_error"`
	Sent          int64      `json:"sent_items"`
	Dropped       int64      `json:"dropped_items"`
	Queued        int64      `json:"queued_items"`
}
