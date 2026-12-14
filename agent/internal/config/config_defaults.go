package config

import (
	"time"

	"github.com/spf13/viper"
)

// Declared defaults that another package also needs: auth's exit policy falls
// back to them when a hand-built policy leaves a threshold at zero, and a
// report queue built without a configuration (tests) uses the message limit.
const (
	DefaultCredentialRejectionExitCount = 10
	DefaultCredentialRejectionExitAfter = 10 * time.Minute
	DefaultMaxChangeSetBytes            = 15 << 20
)

// setDefaults configures default values for all configuration options.
// These defaults have the lowest priority and can be overridden by AGENT_* environment variables.
// Every key has one: viper reads a key's variable only when it knows the key.
func setDefaults(v *viper.Viper) {
	v.SetDefault("mount_maintenance_enabled", false)
	v.SetDefault("node_maintenance_enabled", false)
	v.SetDefault("mirror_peering_enabled", false)
	v.SetDefault("mirror_failover_enabled", false)
	v.SetDefault("ceph_workload_perf_enabled", true)
	v.SetDefault("rgw_admin_ops_enabled", false)
	v.SetDefault("rgw_admin_ops_ca_file", "")
	v.SetDefault("pod_namespace", "")
	v.SetDefault("pod_name", "")
	v.SetDefault("ceph_namespaces", "")
	// auto: direct kubelet access with a per-node fallback to the API-server
	// proxy, so a new binary keeps working under a chart that only grants
	// nodes/proxy.
	v.SetDefault("k8s.kubelet_access", "auto")
	v.SetDefault("k8s.kubelet_ca_file", "")
	v.SetDefault("k8s.kubelet_insecure_skip_verify", false)
	v.SetDefault("k8s.kubelet_service_account", "")
	v.SetDefault("k8s.kubelet_use_agent_token", false)
	v.SetDefault("k8s.kubelet_token_file", "")
	// Well above an API server restart or upgrade (docs/specs/agent-self-termination.md).
	v.SetDefault("k8s.unreachable_exit_after", "10m")
	// General configuration
	// The kubelet's default terminationMessagePath.
	v.SetDefault("termination_log_path", DefaultTerminationLogPath)
	v.SetDefault("log_level", "INFO")
	v.SetDefault("metrics_address", ":8081")
	v.SetDefault("diagnostic_address", ":8082")
	// Secure by default: /ceph/* and /debug/* need explicit opt-in (no auth on
	// the diagnostic server and it listens on the pod IP for kubelet probes).
	v.SetDefault("diagnostic_expose_sensitive", false)

	// Connection configuration
	v.SetDefault("heartbeat_interval", "30s")
	v.SetDefault("reconnect_delay", "5s")
	v.SetDefault("max_reconnect_delay", "5m")
	v.SetDefault("retry_backoff_multiplier", 2.0)
	v.SetDefault("connection_timeout", "30s")
	// Interval for persistent-outage diagnostics, and how long a transport may
	// fail on its certificate or TLS handshake before the api_tls_failure exit
	// (agent-connection criterion 36). Remote failures never tear down
	// collection, and nothing replaces the ClientConn: only Shutdown closes it.
	v.SetDefault("connection_grace_period", "90s")
	v.SetDefault("shutdown_timeout", "30s")
	// Exit after sustained credential rejection (both thresholds must hold).
	v.SetDefault("credential_rejection_exit_count", DefaultCredentialRejectionExitCount)
	v.SetDefault("credential_rejection_exit_after", DefaultCredentialRejectionExitAfter)

	// Periodic Ceph collection tick; matches the historical effective value
	// (it used to ride on health_checks.interval).
	v.SetDefault("ceph_collect_interval", "30s")

	// Debug flags
	v.SetDefault("debug_ceph_json", false)

	// API configuration. The credentials have no default: validation refuses
	// them empty. Their empty defaults only make the keys known to viper.
	v.SetDefault("api.client_id", "")
	v.SetDefault("api.client_secret", "")
	v.SetDefault("api.host", "localhost")
	v.SetDefault("api.http.port", 8080)
	v.SetDefault("api.http.scheme", "https")
	// Hydra's client-credentials endpoint, proxied by the API
	// (api/internal/handlers/http/router.go: POST /oauth2/token). The old
	// /application/o/token/ was an Authentik leftover that 404s on every token
	// fetch, surfacing only as an opaque oauth2 error from the preflight.
	v.SetDefault("api.http.token_path", "/oauth2/token")
	v.SetDefault("api.grpc.port", 9000)
	v.SetDefault("api.grpc.tls_enabled", true)
	v.SetDefault("api.grpc.max_changeset_bytes", DefaultMaxChangeSetBytes)
	v.SetDefault("api.tls.insecure_skip_verify", false)
	// Empty: the system roots, and no client certificate.
	v.SetDefault("api.tls.ca_file", "")
	v.SetDefault("api.tls.ca_append_system", false)
	v.SetDefault("api.tls.client_cert_file", "")
	v.SetDefault("api.tls.client_key_file", "")
	// TLS is mandatory. Plaintext HTTP or gRPC to the API is refused at startup
	// unless this is explicitly true (dev stacks, CI fixtures, labs).
	v.SetDefault("allow_insecure_transport", false)

	// Health check configuration
	v.SetDefault("health_checks.interval", "30s")
	v.SetDefault("health_checks.timeout", "10s")
	v.SetDefault("health_checks.memory_warning_threshold_mb", 512)
	v.SetDefault("health_checks.memory_critical_threshold_mb", 1024)
	v.SetDefault("health_checks.goroutine_warning_threshold", 1000)
	v.SetDefault("health_checks.goroutine_critical_threshold", 2000)

	// Discovery configuration
	v.SetDefault("discovery.full_scan_interval", "5m")
	v.SetDefault("discovery.watch_initial_delay", "2s")
	v.SetDefault("discovery.watch_max_delay", "60s")
	v.SetDefault("discovery.event_send_timeout", "5s")
	v.SetDefault("discovery.change_buffer_size", 8)
	v.SetDefault("discovery.full_scan_timeout", "3m")

	// Pod-log shipping (logtail) configuration
	v.SetDefault("logs.enabled", true)
	v.SetDefault("logs.poll_interval", "10s")
	v.SetDefault("logs.max_batch_bytes", 1536*1024) // stay under the 4MiB gRPC default
	v.SetDefault("logs.startup_lookback", "5m")

	// Connection monitor configuration
	v.SetDefault("connection_monitor.enabled", true)
	v.SetDefault("connection_monitor.health_check_interval", "30s")
	v.SetDefault("connection_monitor.failure_threshold", 3)
	v.SetDefault("connection_monitor.reboot_cooldown_period", "5m")

}
