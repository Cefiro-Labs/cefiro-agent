// Package config provides configuration types for the agent.
package config

import (
	"crypto/tls"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// TLSConfig holds the TLS configuration
type TLSConfig struct {
	// CAFile is the only CA the agent trusts for the API when set.
	CAFile string `mapstructure:"ca_file"`
	// CAAppendSystem also trusts the system roots alongside CAFile (an
	// explicit opt-in: a private CA pins the API to it by default).
	CAAppendSystem     bool   `mapstructure:"ca_append_system"`
	ClientCertFile     string `mapstructure:"client_cert_file"`
	ClientKeyFile      string `mapstructure:"client_key_file"`
	InsecureSkipVerify bool   `mapstructure:"insecure_skip_verify"`
}

// HTTPConfig holds the HTTP configuration for connecting to the API
type HTTPConfig struct {
	Port      int    `mapstructure:"port"`
	Scheme    string `mapstructure:"scheme"`
	TokenPath string `mapstructure:"token_path"`
}

// GRPCConfig holds the gRPC configuration
type GRPCConfig struct {
	MaxChangeSetBytes int  `mapstructure:"max_changeset_bytes"`
	Port              int  `mapstructure:"port"`
	TLSEnabled        bool `mapstructure:"tls_enabled"`
}

// APIConfig holds the configuration for connecting to the API
type APIConfig struct {
	Host         string     `mapstructure:"host"`
	ClientID     string     `mapstructure:"client_id"`
	ClientSecret string     `mapstructure:"client_secret"`
	HTTP         HTTPConfig `mapstructure:"http"`
	GRPC         GRPCConfig `mapstructure:"grpc"`
	TLS          TLSConfig  `mapstructure:"tls"`

	// clientTLS is the one credential generation LoadConfig read; see
	// ClientTLS.
	clientTLS *tls.Config
}

// ClientTLS returns a copy of the TLS configuration of every API transport:
// the token endpoint, the gRPC channel and the pre-flight. LoadConfig reads
// the files once, after validation, so they all use one credential
// generation: a CA or client certificate rotated on disk later (the kubelet
// updates mounted Secrets on its own) takes effect when the agent restarts.
// An APIConfig LoadConfig did not build (a test's) reads its files at each
// call, and one whose files it cannot use fails every handshake, naming the
// setting.
func (c APIConfig) ClientTLS() *tls.Config {
	if c.clientTLS != nil {
		return c.clientTLS.Clone()
	}
	loaded, err := c.TLS.Load()
	if err != nil {
		return &tls.Config{MinVersion: tls.VersionTLS12, VerifyConnection: func(tls.ConnectionState) error { return err }}
	}
	return loaded
}

// GRPCAddress returns the gRPC address
func (c *APIConfig) GRPCAddress() string {
	return net.JoinHostPort(c.endpointHost(), strconv.Itoa(c.GRPC.Port))
}

// endpointHost accepts historical bracketed literals as well as bare IPs.
func (c *APIConfig) endpointHost() string {
	return strings.TrimSuffix(strings.TrimPrefix(c.Host, "["), "]")
}

// HTTPURL uses the same host convention as gRPC (bare or bracketed IPv6, no zone).
func (c *APIConfig) HTTPURL(path string) string {
	return (&url.URL{Scheme: c.HTTP.Scheme, Host: net.JoinHostPort(c.endpointHost(), strconv.Itoa(c.HTTP.Port)), Path: path}).String()
}

// GRPCUseTLS determines whether gRPC uses TLS based on the configuration
func (c *APIConfig) GRPCUseTLS() bool {
	return c.GRPC.TLSEnabled
}

// K8sConfig holds the Kubernetes configuration
type K8sConfig struct {
	// KubeletAccess is how the agent reaches kubelet /stats and /metrics:
	// "direct" (kubelet HTTPS endpoint; RBAC nodes/stats + nodes/metrics),
	// "proxy" (API-server proxy; RBAC nodes/proxy, which also authorizes
	// kubelet exec) or "auto" (direct, per-node fallback to proxy).
	KubeletAccess string `mapstructure:"kubelet_access"`
	// KubeletCAFile verifies kubelet serving certs; empty = in-cluster CA.
	KubeletCAFile string `mapstructure:"kubelet_ca_file"`
	// KubeletInsecureSkipVerify disables kubelet serving-cert verification.
	KubeletInsecureSkipVerify bool `mapstructure:"kubelet_insecure_skip_verify"`
	// KubeletServiceAccount names the ServiceAccount (in the pod namespace)
	// whose short-lived token direct kubelet requests carry instead of the
	// agent's own. Empty (older charts): auto uses only the API-server proxy
	// and direct refuses to start, unless KubeletUseAgentToken.
	KubeletServiceAccount string `mapstructure:"kubelet_service_account"`
	// KubeletUseAgentToken, without KubeletServiceAccount, sends the agent's
	// own service-account token to every kubelet in direct and auto (the
	// behaviour before the kubelet reader). An explicit opt-in: root on any
	// node could replay that token.
	KubeletUseAgentToken bool `mapstructure:"kubelet_use_agent_token"`
	// KubeletTokenFile is where the agent writes that token. Required, as an
	// absolute path, with KubeletServiceAccount.
	KubeletTokenFile string `mapstructure:"kubelet_token_file"`
	// UnreachableExitAfter: when every request to the Kubernetes API has
	// failed without an answer for this long, the agent exits 1
	// (kubernetes_unreachable) and gives its identity up to a replacement
	// that can reach it. 0 never exits.
	UnreachableExitAfter time.Duration `mapstructure:"unreachable_exit_after"`
}

// HealthCheckConfig holds the health check configuration
type HealthCheckConfig struct {
	Interval                   time.Duration `mapstructure:"interval"`
	Timeout                    time.Duration `mapstructure:"timeout"`
	MemoryWarningThresholdMB   int           `mapstructure:"memory_warning_threshold_mb"`
	MemoryCriticalThresholdMB  int           `mapstructure:"memory_critical_threshold_mb"`
	GoroutineWarningThreshold  int           `mapstructure:"goroutine_warning_threshold"`
	GoroutineCriticalThreshold int           `mapstructure:"goroutine_critical_threshold"`
}

// DiscoveryConfig holds the discovery system configuration
type DiscoveryConfig struct {
	FullScanInterval  time.Duration `mapstructure:"full_scan_interval"`
	WatchInitialDelay time.Duration `mapstructure:"watch_initial_delay"`
	WatchMaxDelay     time.Duration `mapstructure:"watch_max_delay"`
	EventSendTimeout  time.Duration `mapstructure:"event_send_timeout"`
	ChangeBufferSize  int           `mapstructure:"change_buffer_size"`
	// FullScanTimeout is one full scan's read budget; its batches wait for room
	// in the change buffer until it ends.
	FullScanTimeout time.Duration `mapstructure:"full_scan_timeout"`
}

// LogsConfig holds the pod-log shipping (logtail) configuration. The agent
// polls Ceph-namespace pod logs via the Kubernetes API and ships them to the
// API over the unary ShipLogs RPC (ack-gated watermarks, at-least-once).
type LogsConfig struct {
	Enabled      bool          `mapstructure:"enabled"`
	PollInterval time.Duration `mapstructure:"poll_interval"`
	// MaxBatchBytes bounds one tick's shipped payload (gRPC message budget).
	// Containers that don't fit are picked up next tick — lag, never loss.
	MaxBatchBytes int `mapstructure:"max_batch_bytes"`
	// StartupLookback is how far back to read for containers seen for the
	// first time (agent restart re-covers this window; dedup is server-side
	// at-least-once).
	StartupLookback time.Duration `mapstructure:"startup_lookback"`
}

// ConnectionMonitorConfig holds the connection monitor configuration
type ConnectionMonitorConfig struct {
	Enabled              bool          `mapstructure:"enabled"`
	HealthCheckInterval  time.Duration `mapstructure:"health_check_interval"`
	FailureThreshold     int           `mapstructure:"failure_threshold"`
	RebootCooldownPeriod time.Duration `mapstructure:"reboot_cooldown_period"`
}

// DefaultTerminationLogPath is the kubelet's default terminationMessagePath.
// The agent also uses it for a configuration that failed to load.
const DefaultTerminationLogPath = "/dev/termination-log"

// Config represents the complete agent configuration.
// Sections must have a live consumer: dead knobs mislead operators (they
// "configure" behavior that doesn't exist) and their validations can even
// refuse boot over settings nothing reads — that happened with the removed
// bidirectional_heartbeat/reconnection/circuit_breaker sections.
type Config struct {
	MountMaintenanceEnabled bool `mapstructure:"mount_maintenance_enabled"`
	// NodeMaintenanceEnabled (AGENT_NODE_MAINTENANCE_ENABLED, the chart's
	// nodeMaintenance.enabled) configures node maintenance and advertises its
	// capability (docs/specs/node-maintenance.md, criterion 25).
	NodeMaintenanceEnabled bool `mapstructure:"node_maintenance_enabled"`
	// MirrorPeeringEnabled (AGENT_MIRROR_PEERING_ENABLED, the chart's
	// mirroring.peering.enabled) configures the mirroring executor and
	// advertises rbd-mirror-peering-v1 (docs/specs/mirroring.md, criterion 42).
	MirrorPeeringEnabled bool `mapstructure:"mirror_peering_enabled"`
	// MirrorFailoverEnabled (AGENT_MIRROR_FAILOVER_ENABLED, the chart's
	// mirroring.failover.enabled) configures the failover executor and
	// advertises rbd-mirror-failover-v1 (docs/specs/mirroring-failover.md,
	// criterion 2).
	MirrorFailoverEnabled bool `mapstructure:"mirror_failover_enabled"`
	// CephWorkloadPerfEnabled (AGENT_CEPH_WORKLOAD_PERF_ENABLED, the chart's
	// workloadPerformance.enabled) lets the workload performance sampler read
	// the managers' perf reports; off, it sends no Ceph command and ships each
	// source as disabled (docs/specs/workload-performance.md, criterion 8).
	CephWorkloadPerfEnabled bool `mapstructure:"ceph_workload_perf_enabled"`
	// AllowInsecureTransport is the only way to start with an insecure
	// setting (insecureSettings: a plaintext or unverified API transport, an
	// unverified kubelet). The agent then logs a warning at startup. Without
	// it, LoadConfig refuses the configuration.
	AllowInsecureTransport bool `mapstructure:"allow_insecure_transport"`
	// PodNamespace is the agent's own namespace: AGENT_POD_NAMESPACE (the
	// chart sets it from the downward API), else the mounted service-account
	// namespace, else empty (WarnUnknownNamespace). LoadConfig resolves it
	// once for every consumer: the write scope, the kubelet reader's token and
	// mount maintenance.
	PodNamespace string `mapstructure:"pod_namespace"`
	// RGWAdminOpsEnabled turns on the RGW admin operations (the rgw_ operations of
	// api/pkg/rgwadmin and the rgw-admin-ops-v1 capability). The chart sets it
	// from objectStorage.adminOps.enabled, which also renders the Role that
	// lets the agent read the admin user's Secret; the binary's default is off
	// (docs/specs/rgw-admin-operations.md, criterion 4).
	RGWAdminOpsEnabled bool `mapstructure:"rgw_admin_ops_enabled"`
	// RGWAdminOpsCAFile is the PEM bundle the agent trusts for a store gateway's
	// certificate, beside the cluster's service CA (never the system roots).
	// Unreadable or empty with the operations on fails the configuration check.
	RGWAdminOpsCAFile string `mapstructure:"rgw_admin_ops_ca_file"`
	PodName           string `mapstructure:"pod_name"`
	// CephNamespaces is AGENT_CEPH_NAMESPACES: the comma-separated namespaces
	// the chart's rbac.cephNamespaces Roles cover. Set, the pre-flight reviews
	// the Secret reads in each; empty, in every namespace
	// (docs/specs/agent-connection.md, criterion 92). CephNamespaceList splits it.
	CephNamespaces string `mapstructure:"ceph_namespaces"`
	// TerminationLogPath receives the reason the process exits (Kubernetes
	// shows it as the container's last termination message). Written only
	// when the file already exists; empty disables it.
	TerminationLogPath string `mapstructure:"termination_log_path"`
	// General
	LogLevel          string `mapstructure:"log_level"`
	MetricsAddress    string `mapstructure:"metrics_address"`
	DiagnosticAddress string `mapstructure:"diagnostic_address"`
	// DiagnosticExposeSensitive enables the diagnostic server's /ceph/* and
	// /debug/* routes. Off by default: the server has no auth and listens on the
	// pod IP (kubelet probes need it), so these routes would otherwise hand full
	// Ceph cluster state to anything that can reach the pod.
	DiagnosticExposeSensitive bool          `mapstructure:"diagnostic_expose_sensitive"`
	ShutdownTimeout           time.Duration `mapstructure:"shutdown_timeout"`
	// CephCollectInterval is the periodic Ceph state collection tick (the
	// backstop behind the event-driven nudges). Formerly hard-wired to
	// health_checks.interval, so tuning health probes silently retuned the mon
	// command load.
	CephCollectInterval time.Duration `mapstructure:"ceph_collect_interval"`

	// Connection
	HeartbeatInterval      time.Duration `mapstructure:"heartbeat_interval"`
	ReconnectDelay         time.Duration `mapstructure:"reconnect_delay"`
	MaxReconnectDelay      time.Duration `mapstructure:"max_reconnect_delay"`
	RetryBackoffMultiplier float64       `mapstructure:"retry_backoff_multiplier"`
	ConnectionTimeout      time.Duration `mapstructure:"connection_timeout"`
	ConnectionGracePeriod  time.Duration `mapstructure:"connection_grace_period"`

	// Credential rejection exit: once the token endpoint has rejected the
	// client credentials at least CredentialRejectionExitCount consecutive
	// times AND for at least CredentialRejectionExitAfter, the agent exits 1 so
	// Kubernetes restarts it and the credentials Secret is read again.
	CredentialRejectionExitCount int           `mapstructure:"credential_rejection_exit_count"`
	CredentialRejectionExitAfter time.Duration `mapstructure:"credential_rejection_exit_after"`

	// Debug flags
	DebugCephJSON bool `mapstructure:"debug_ceph_json"`

	// Component configs
	K8s               K8sConfig               `mapstructure:"k8s"`
	API               APIConfig               `mapstructure:"api"`
	HealthChecks      HealthCheckConfig       `mapstructure:"health_checks"`
	Discovery         DiscoveryConfig         `mapstructure:"discovery"`
	Logs              LogsConfig              `mapstructure:"logs"`
	ConnectionMonitor ConnectionMonitorConfig `mapstructure:"connection_monitor"`

	// unknownVariables is filled by LoadConfig; see WarnUnknownVariables.
	unknownVariables []string
}
