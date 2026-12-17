package config

import (
	"crypto/x509"
	"fmt"
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
)

const (
	mustBePositive   = "must be > 0"
	mustBeAtLeastOne = "must be >= 1"

	// Discovery bounds. They used to be applied by silently clamping the
	// value; they are now validation errors.
	minFullScanInterval = 30 * time.Second
	// maxFullScanInterval keeps the installation's capacity census fresh: the
	// API treats one as fresh for 15 minutes and the cluster census comes with
	// the full scan.
	maxFullScanInterval  = 10 * time.Minute
	minEventSendTimeout  = 50 * time.Millisecond
	maxEventSendTimeout  = 30 * time.Second
	minWatchInitialDelay = 100 * time.Millisecond
	minFullScanTimeout   = time.Minute
	maxFullScanTimeout   = 30 * time.Minute

	// Interval bounds: a sub-second interval floods the API, the Kubernetes
	// API or the Ceph monitors. The heartbeat must stay well below the API's
	// 120s zombie threshold.
	minHeartbeatInterval    = time.Second
	maxHeartbeatInterval    = 60 * time.Second
	minHealthCheckInterval  = time.Second
	minMonitorCheckInterval = 5 * time.Second
	minCephCollectInterval  = time.Second

	// Message budgets. A ChangeSet limit below 1 MiB cannot hold an ordinary
	// resource or carry a report-v2 fragment, so reports would be dropped. One
	// log tick plus its per-entry metadata must stay under the 4 MiB default
	// gRPC message size. A ChangeSet limit above 15 MiB lets a set under it
	// travel whole in a frame over the API's 16 MB receive limit
	// (GRPC_MAX_RECEIVE_MESSAGE_SIZE), and every such frame tears the stream.
	minChangeSetBytes = 1 << 20
	maxChangeSetBytes = 15 << 20
	maxLogBatchBytes  = 3 << 20
)

// ValidationError is one refused setting. Field is its AGENT_* variable.
type ValidationError struct {
	Field   string
	Value   any
	Message string
}

// ValidationErrors is every setting a configuration refuses.
type ValidationErrors []ValidationError

// Error implements the error interface for ValidationErrors
func (ve ValidationErrors) Error() string {
	var sb strings.Builder
	for i, e := range ve {
		if i > 0 {
			sb.WriteString("; ")
		}
		fmt.Fprintf(&sb, "%s: %v (%s)", e.Field, e.Value, e.Message)
	}
	return sb.String()
}

// toEnvVar converts a dotted config key to its AGENT_* environment variable name
func toEnvVar(key string) string {
	return "AGENT_" + strings.ToUpper(strings.ReplaceAll(key, ".", "_"))
}

// addError records one refused setting under its configuration key.
type addError func(key string, value any, message string)

// validate reports every setting the configuration refuses, all at once,
// each named by its AGENT_* variable. It receives a copy: validation reports
// what is wrong and never rewrites the configuration the agent runs with (a
// clamped value would hide the operator's mistake).
func validate(cfg Config) error {
	var refused ValidationErrors
	add := func(key string, value any, message string) {
		refused = append(refused, ValidationError{Field: toEnvVar(key), Value: value, Message: message})
	}
	// Without them the agent cannot authenticate.
	if cfg.API.ClientID == "" {
		add("api.client_id", "", "required environment variable is not set")
	}
	if cfg.API.ClientSecret == "" {
		add("api.client_secret", "", "required environment variable is not set")
	}
	if n := cfg.API.GRPC.MaxChangeSetBytes; n < minChangeSetBytes || n > maxChangeSetBytes {
		add("api.grpc.max_changeset_bytes", n, "must be between 1048576 (1 MiB) and 15728640 (15 MiB, under the API's 16 MB receive limit) (0 is refused)")
	}
	validateGeneralConfig(&cfg, add)
	validateRGWAdminOps(&cfg, add)
	validateAPIConfig(&cfg.API, add)
	validateK8sConfig(&cfg.K8s, add)
	// Resilience invariants (reconnection, backoff, monitor, etc.)
	validateResilienceConfig(&cfg, add)
	// Discovery and the other duration and size tunables.
	validateDiscoveryConfig(&cfg.Discovery, add)
	validateDefaultedTunables(&cfg, add)
	// TLS is mandatory unless explicitly waived.
	validateTransport(&cfg, add)
	if len(refused) > 0 {
		return refused
	}
	return nil
}

// validateResilienceConfig validates temporal/numeric invariants of the
// resilience parameters. It only flags intrinsically broken configurations
// (not preferences), so the default combinations and those of healthy
// deployments remain valid.
func validateResilienceConfig(cfg *Config, add addError) { // NOSONAR -- cohesive contract/test double keeps explicit branch and interface semantics.
	if math.IsNaN(cfg.RetryBackoffMultiplier) || math.IsInf(cfg.RetryBackoffMultiplier, 0) || cfg.RetryBackoffMultiplier < 1.0 {
		add("retry_backoff_multiplier", cfg.RetryBackoffMultiplier,
			"must be a finite number >= 1.0 so the backoff does not shrink between attempts")
	}
	if cfg.ReconnectDelay <= 0 {
		add("reconnect_delay", cfg.ReconnectDelay, mustBePositive)
	}
	// 0 used to mean "unbounded": the reconnect backoff then grew without limit
	// (and could overflow time.Duration). Every reconnect wait is now bounded by
	// this value, so it must be set.
	if cfg.MaxReconnectDelay <= 0 {
		add("max_reconnect_delay", cfg.MaxReconnectDelay, "must be > 0: reconnect backoff is always bounded")
	} else if cfg.MaxReconnectDelay < cfg.ReconnectDelay {
		add("max_reconnect_delay", cfg.MaxReconnectDelay, "must be >= reconnect_delay")
	}

	// The monitor restarts only for internal failures. Outage logging intervals
	// do not constrain that independent recovery policy.
	if cfg.ConnectionMonitor.Enabled && cfg.ConnectionMonitor.FailureThreshold < 1 {
		add("connection_monitor.failure_threshold", cfg.ConnectionMonitor.FailureThreshold, mustBeAtLeastOne)
	}

	// Interval knobs feed time.NewTicker, which panics on <= 0, and a tiny
	// positive interval floods the API or the checkers: fail with a clear
	// config error at validation instead.
	if cfg.HealthChecks.Interval < minHealthCheckInterval {
		add("health_checks.interval", cfg.HealthChecks.Interval, "must be >= 1s")
	}
	// The API declares a command stream dead after 120s without a heartbeat
	// (api/internal/agent zombie threshold); above 60s one lost heartbeat is
	// enough to drop a healthy agent.
	if cfg.HeartbeatInterval < minHeartbeatInterval || cfg.HeartbeatInterval > maxHeartbeatInterval {
		add("heartbeat_interval", cfg.HeartbeatInterval, "must be between 1s and 60s (the API drops a stream after 120s without a heartbeat)")
	}
	if cfg.ConnectionMonitor.HealthCheckInterval < minMonitorCheckInterval {
		add("connection_monitor.health_check_interval", cfg.ConnectionMonitor.HealthCheckInterval, "must be >= 5s")
	}

	// Timeouts that silently break the agent when misconfigured to <= 0:
	//  - health_checks.timeout <= 0 makes every checker time out instantly, so
	//    readiness is permanently 503 and the pod never becomes Ready.
	//  - shutdown_timeout <= 0 gives the ordered shutdown an already-expired
	//    deadline, so SIGTERM skips draining and Stop() work is abandoned.
	if cfg.HealthChecks.Timeout <= 0 {
		add("health_checks.timeout", cfg.HealthChecks.Timeout, mustBePositive)
	} else if cfg.HealthChecks.Interval > 0 && cfg.HealthChecks.Timeout >= cfg.HealthChecks.Interval {
		// A check that may run longer than its cycle overlaps the next one
		// (the checker is then skipped and reported as timed out).
		add("health_checks.timeout", cfg.HealthChecks.Timeout, "must be < health_checks.interval")
	}
	if cfg.ShutdownTimeout <= 0 {
		add("shutdown_timeout", cfg.ShutdownTimeout, mustBePositive)
	}
	if cfg.ConnectionTimeout <= 0 {
		add("connection_timeout", cfg.ConnectionTimeout, mustBePositive)
	}
	// No "0 = never exit": a rotated or revoked credential must not leave the
	// agent retrying forever with a stale secret.
	if cfg.CredentialRejectionExitCount < 1 {
		add("credential_rejection_exit_count", cfg.CredentialRejectionExitCount,
			"must be >= 1: the exit after rejected credentials is always bounded")
	}
	if cfg.CredentialRejectionExitAfter <= 0 {
		add("credential_rejection_exit_after", cfg.CredentialRejectionExitAfter,
			"must be > 0: the exit after rejected credentials is always bounded")
	}

	// A threshold of 0 is NOT "no limit": MemoryHealthChecker compares
	// `currentUsage > criticalThreshold` and GoroutineHealthChecker
	// `runtime.NumGoroutine() > criticalThreshold`, so 0 makes the component
	// Unhealthy on every tick, the aggregate Unhealthy, /health/ready 503, and
	// the startupProbe kills the pod at 60s — a permanent CrashLoopBackOff with
	// nothing in the logs pointing at the config. These are env vars an operator
	// really turns (see deploy/helm/cefiro-storage-agent/values.yaml), and 0 is the natural
	// guess for "disable the limit".
	if cfg.HealthChecks.MemoryWarningThresholdMB <= 0 {
		add("health_checks.memory_warning_threshold_mb", cfg.HealthChecks.MemoryWarningThresholdMB, mustBePositive)
	}
	if cfg.HealthChecks.MemoryCriticalThresholdMB <= 0 {
		add("health_checks.memory_critical_threshold_mb", cfg.HealthChecks.MemoryCriticalThresholdMB, mustBePositive)
	}
	if cfg.HealthChecks.GoroutineWarningThreshold <= 0 {
		add("health_checks.goroutine_warning_threshold", cfg.HealthChecks.GoroutineWarningThreshold, mustBePositive)
	}
	if cfg.HealthChecks.GoroutineCriticalThreshold <= 0 {
		add("health_checks.goroutine_critical_threshold", cfg.HealthChecks.GoroutineCriticalThreshold, mustBePositive)
	}

	// Inverted warning/critical thresholds skip the Degraded early-warning stage
	// entirely: the checker jumps straight from healthy to Unhealthy (readiness
	// 503) with no prior signal — exactly the misconfiguration operators
	// hand-tuning the manifest values are most likely to make.
	if cfg.HealthChecks.MemoryCriticalThresholdMB > 0 &&
		cfg.HealthChecks.MemoryWarningThresholdMB > cfg.HealthChecks.MemoryCriticalThresholdMB {
		add("health_checks.memory_warning_threshold_mb", cfg.HealthChecks.MemoryWarningThresholdMB,
			"must be <= health_checks.memory_critical_threshold_mb")
	}
	if cfg.HealthChecks.GoroutineCriticalThreshold > 0 &&
		cfg.HealthChecks.GoroutineWarningThreshold > cfg.HealthChecks.GoroutineCriticalThreshold {
		add("health_checks.goroutine_warning_threshold", cfg.HealthChecks.GoroutineWarningThreshold,
			"must be <= health_checks.goroutine_critical_threshold")
	}
}

// validateDiscoveryConfig rejects the values the loader used to clamp.
func validateDiscoveryConfig(d *DiscoveryConfig, add addError) {
	if d.FullScanInterval < minFullScanInterval || d.FullScanInterval > maxFullScanInterval {
		add("discovery.full_scan_interval", d.FullScanInterval, "must be between 30s and 10m")
	}
	// No zero default here: 0 is rejected. Only the discoverer reads this
	// value; the report stream's Send has its own 30s bound.
	if d.EventSendTimeout < minEventSendTimeout || d.EventSendTimeout > maxEventSendTimeout {
		add("discovery.event_send_timeout", d.EventSendTimeout, "must be between 50ms and 30s")
	}
	if d.WatchInitialDelay < minWatchInitialDelay {
		add("discovery.watch_initial_delay", d.WatchInitialDelay, "must be >= 100ms")
	}
	if d.WatchMaxDelay <= 0 {
		add("discovery.watch_max_delay", d.WatchMaxDelay, mustBePositive)
	} else if d.WatchInitialDelay > d.WatchMaxDelay {
		add("discovery.watch_max_delay", d.WatchMaxDelay, "must be >= discovery.watch_initial_delay")
	}
	if d.ChangeBufferSize < 1 {
		add("discovery.change_buffer_size", d.ChangeBufferSize, mustBePositive)
	}
	if d.FullScanTimeout < minFullScanTimeout || d.FullScanTimeout > maxFullScanTimeout {
		add("discovery.full_scan_timeout", d.FullScanTimeout, "must be between 1m and 30m")
	}
}

// validateDefaultedTunables checks the duration and size tunables.
func validateDefaultedTunables(cfg *Config, add addError) {
	durations := []struct {
		field string
		value time.Duration
	}{
		{"connection_grace_period", cfg.ConnectionGracePeriod},
		{"connection_monitor.reboot_cooldown_period", cfg.ConnectionMonitor.RebootCooldownPeriod},
		{"logs.poll_interval", cfg.Logs.PollInterval},
		{"logs.startup_lookback", cfg.Logs.StartupLookback},
	}
	for _, d := range durations {
		if d.value <= 0 {
			add(d.field, d.value, mustBePositive)
		}
	}
	// Every collect is a RADOS connect plus a burst of mon commands (manager-module
	// ones forwarded by the monitor).
	if cfg.CephCollectInterval < minCephCollectInterval {
		add("ceph_collect_interval", cfg.CephCollectInterval, "must be >= 1s")
	}
	if cfg.Logs.MaxBatchBytes <= 0 {
		add("logs.max_batch_bytes", cfg.Logs.MaxBatchBytes, mustBePositive)
	} else if cfg.Logs.MaxBatchBytes > maxLogBatchBytes {
		add("logs.max_batch_bytes", cfg.Logs.MaxBatchBytes,
			"must be at most 3145728 (3 MiB): a batch and its metadata must fit the 4 MiB gRPC message limit")
	}
}

// insecureSettings is every setting that needs AGENT_ALLOW_INSECURE_TRANSPORT=true,
// in the order the startup warning lists them. Without the waiver each active
// one is refused (validateTransport); with it, InsecureSettings lists it for
// the startup warning. A plaintext transport carries the OAuth2 client secret,
// the bearer token and every ChangeSet (which include ConfigMap data and the
// literal environment values of reported workloads, never a Secret object) in
// the clear. Skipping certificate verification is the same exposure against a
// man in the middle, who can terminate TLS with any certificate. An unverified
// kubelet receives a bearer token (the kubelet reader's, or under an older
// chart the agent's own, with the chart's cluster-wide RBAC): whoever answers
// on a kubelet address could replay it.
var insecureSettings = []struct {
	key string
	// value is the setting's value while active, as the refusal and the
	// warning show it.
	value   any
	active  func(*Config) bool
	refusal string
}{
	{"api.http.scheme", "http", func(c *Config) bool { return c.API.HTTP.Scheme == "http" },
		"plaintext token endpoint refused: use https, or set AGENT_ALLOW_INSECURE_TRANSPORT=true for a development stack"},
	{"api.grpc.tls_enabled", false, func(c *Config) bool { return !c.API.GRPCUseTLS() },
		"plaintext gRPC refused: enable TLS, or set AGENT_ALLOW_INSECURE_TRANSPORT=true for a development stack"},
	{"api.tls.insecure_skip_verify", true, func(c *Config) bool { return c.API.TLS.InsecureSkipVerify },
		"unverified TLS refused: set AGENT_API_TLS_INSECURE_SKIP_VERIFY=false (provide AGENT_API_TLS_CA_FILE for a private CA), " +
			"or set AGENT_ALLOW_INSECURE_TRANSPORT=true for a development stack"},
	{"k8s.kubelet_insecure_skip_verify", true, func(c *Config) bool { return c.K8s.KubeletInsecureSkipVerify },
		"unverified kubelet TLS refused: set AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY=false (provide AGENT_K8S_KUBELET_CA_FILE for self-signed kubelet certificates), " +
			"or set AGENT_ALLOW_INSECURE_TRANSPORT=true to accept the risk"},
}

// validateTransport enforces verified TLS to the API and the kubelets: each
// active insecure setting is refused unless AGENT_ALLOW_INSECURE_TRANSPORT=true
// waives them all.
func validateTransport(cfg *Config, add addError) {
	if cfg.AllowInsecureTransport {
		return
	}
	for _, s := range insecureSettings {
		if s.active(cfg) {
			add(s.key, s.value, s.refusal)
		}
	}
}

// InsecureSettings lists every active insecure setting as VARIABLE=value: the
// plaintext or unverified API transports and an unverified kubelet. LoadConfig
// accepts them only with AGENT_ALLOW_INSECURE_TRANSPORT=true; the agent then
// lists them in its startup warning.
func (c *Config) InsecureSettings() []string {
	var insecure []string
	for _, s := range insecureSettings {
		if s.active(c) {
			insecure = append(insecure, fmt.Sprintf("%s=%v", toEnvVar(s.key), s.value))
		}
	}
	return insecure
}

// validateGeneralConfig validates general parameters
func validateGeneralConfig(cfg *Config, add addError) {
	if cfg.TerminationLogPath != "" && !filepath.IsAbs(cfg.TerminationLogPath) {
		add("termination_log_path", cfg.TerminationLogPath, "must be an absolute path (or empty to disable the termination message)")
	}
	validateListenAddresses(cfg, add)
	validateLogLevel(cfg, add)
	for _, ns := range cfg.CephNamespaceList() {
		if !dns1123Label.MatchString(ns) {
			add("ceph_namespaces", cfg.CephNamespaces, "each comma-separated name must be a DNS-1123 label")
			break
		}
	}
}

// validateListenAddresses requires host:port listen addresses with a port in
// 1-65535 and refuses a metrics server that would bind the diagnostic port
// (the second listener fails after pre-flight, and probes or metrics vanish).
func validateListenAddresses(cfg *Config, add addError) {
	type listener struct {
		field, addr, host string
		port              int
	}
	var parsed []listener
	for _, l := range []listener{{field: "metrics_address", addr: cfg.MetricsAddress}, {field: "diagnostic_address", addr: cfg.DiagnosticAddress}} {
		host, port, err := net.SplitHostPort(l.addr)
		n, convErr := strconv.Atoi(port)
		if err != nil || convErr != nil || n < 1 || n > 65535 {
			add(l.field, l.addr, "must be host:port (host may be empty) with a port between 1 and 65535")
			continue
		}
		// Normalize only numeric addresses. Preserve scopes on link-local IPv6
		// and leave DNS names independent of the resolver at startup.
		if ip, err := netip.ParseAddr(host); err == nil {
			if ip.Zone() == "" {
				ip = ip.Unmap()
			}
			host = ip.String()
		}
		l.host, l.port = host, n
		parsed = append(parsed, l)
	}
	if len(parsed) == 2 && parsed[0].port == parsed[1].port {
		wildcard := func(h string) bool { return h == "" || h == "0.0.0.0" || h == "::" }
		if parsed[0].host == parsed[1].host || wildcard(parsed[0].host) || wildcard(parsed[1].host) {
			add("metrics_address", cfg.MetricsAddress, "must not listen on the same port as AGENT_DIAGNOSTIC_ADDRESS ("+cfg.DiagnosticAddress+")")
		}
	}
}

func validateLogLevel(cfg *Config, add addError) {
	if cfg.LogLevel == "" {
		add("log_level", cfg.LogLevel, "cannot be empty")
		return
	}
	// The logger reads an unknown level as INFO; reject it here so a typo
	// (LOG_LEVEL=TRACE) surfaces at boot instead of muting DEBUG forever. The
	// logger and this check share one vocabulary.
	if _, ok := logging.ParseLevel(cfg.LogLevel); !ok {
		add("log_level", cfg.LogLevel, "must be one of DEBUG, INFO, WARN, ERROR")
	}
}

// validateAPIConfig validates the API configuration
func validateAPIConfig(cfg *APIConfig, add addError) {
	// Validar host
	if cfg.Host == "" {
		add("api.host", cfg.Host, "cannot be empty")
	} else if !validAPIHost(cfg.Host) {
		add("api.host", cfg.Host,
			"must be a bare hostname or IP address, without scheme, port, path or user (ports: AGENT_API_HTTP_PORT, AGENT_API_GRPC_PORT; scheme: AGENT_API_HTTP_SCHEME)")
	}

	// Validate HTTP configuration
	validateHTTPConfig(&cfg.HTTP, add)

	// Validate gRPC configuration
	validateGRPCConfig(&cfg.GRPC, add)

	// Each TLS file is checked with its own setting, so the error names the
	// variable to fix.
	if _, err := cfg.TLS.load(); err != nil {
		add(err.key, err.value, err.err.Error())
	}

	// api.tls.insecure_skip_verify is checked by validateTransport: it needs
	// the same waiver as plaintext. When waived, Load honours it for every
	// API transport.
}

// validateHTTPConfig validates the HTTP configuration
func validateHTTPConfig(cfg *HTTPConfig, add addError) {
	// Validar puerto
	if cfg.Port < 1 || cfg.Port > 65535 {
		add("api.http.port", cfg.Port, "must be between 1 and 65535")
	}

	// Validar scheme
	if !slices.Contains([]string{"http", "https"}, cfg.Scheme) {
		add("api.http.scheme", cfg.Scheme, "must be one of: http, https")
	}
}

// validateGRPCConfig validates the gRPC configuration
func validateGRPCConfig(cfg *GRPCConfig, add addError) {
	// Validar puerto
	if cfg.Port < 1 || cfg.Port > 65535 {
		add("api.grpc.port", cfg.Port, "must be between 1 and 65535")
	}
}

// validateK8sConfig validates the Kubernetes configuration
func validateK8sConfig(cfg *K8sConfig, add addError) {
	switch cfg.KubeletAccess {
	case "", KubeletAccessDirect, KubeletAccessProxy, KubeletAccessAuto:
	default:
		add("k8s.kubelet_access", cfg.KubeletAccess, "must be one of 'direct', 'proxy', 'auto'")
	}
	// The kubelet reader's token is written where the agent can write: an
	// empty or relative path would land in the read-only working directory and
	// every direct request would go out without a usable token.
	if cfg.KubeletServiceAccount != "" && !filepath.IsAbs(cfg.KubeletTokenFile) {
		add("k8s.kubelet_token_file", cfg.KubeletTokenFile,
			"must be an absolute path when AGENT_K8S_KUBELET_SERVICE_ACCOUNT is set")
	}
	// Without a kubelet reader, direct requests could only carry the agent's
	// own token (cluster-wide writes, every Secret), and root on any node
	// could replay it. auto then uses only the API-server proxy; direct has no
	// such route, so it does not start without the explicit opt-in.
	if cfg.KubeletAccess == KubeletAccessDirect && cfg.KubeletServiceAccount == "" && !cfg.KubeletUseAgentToken {
		add("k8s.kubelet_access", cfg.KubeletAccess,
			"direct kubelet access needs a kubelet reader: set AGENT_K8S_KUBELET_SERVICE_ACCOUNT and AGENT_K8S_KUBELET_TOKEN_FILE (the agent chart does), "+
				"use AGENT_K8S_KUBELET_ACCESS=proxy, or set AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true to send the agent's own token to every kubelet")
	}
	// A shorter bound would end the agent during an API server restart.
	if d := cfg.UnreachableExitAfter; d < 0 || (d > 0 && d < time.Minute) {
		add("k8s.unreachable_exit_after", d, "must be 0 (never exit) or at least 1m")
	}
}

// Kubelet access modes (AGENT_K8S_KUBELET_ACCESS). Kept in sync with
// agent/internal/kubelet.Mode; config stays a leaf package.
const (
	KubeletAccessDirect = "direct"
	KubeletAccessProxy  = "proxy"
	KubeletAccessAuto   = "auto"
)

// validAPIHost accepts a DNS name, an IPv4 address or an IPv6 address (bare or
// in brackets, without a zone). Anything else would be passed through:
// grpcutil.DialTarget keeps any "scheme://" target as is, and a port or path
// would be joined into the endpoint. A name whose last label is all digits is
// not a DNS name (no top-level domain is numeric): it is a malformed IPv4
// address such as 10.0.0.256, which would otherwise reach the resolver.
func validAPIHost(host string) bool {
	if inner, bracketed := strings.CutPrefix(host, "["); bracketed {
		address, closed := strings.CutSuffix(inner, "]")
		return closed && strings.Contains(address, ":") && net.ParseIP(address) != nil
	}
	if ip := net.ParseIP(host); ip != nil {
		return true
	}
	if len(host) > 253 {
		return false
	}
	labels := strings.Split(strings.TrimSuffix(host, "."), ".")
	for _, label := range labels {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		if strings.ContainsFunc(label, func(r rune) bool { return !isHostLabelRune(r) }) {
			return false
		}
	}
	last := labels[len(labels)-1]
	return strings.ContainsFunc(last, func(r rune) bool { return r < '0' || r > '9' })
}

func isHostLabelRune(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_'
}

// validateRGWAdminOps refuses a CA bundle the admin operations cannot use: with
// the operations on, a file that is set must be readable and hold a certificate
// (docs/specs/rgw-admin-operations.md, criterion 14).
func validateRGWAdminOps(cfg *Config, add addError) {
	if !cfg.RGWAdminOpsEnabled || cfg.RGWAdminOpsCAFile == "" {
		return
	}
	pem, err := os.ReadFile(cfg.RGWAdminOpsCAFile)
	if err != nil {
		add("rgw_admin_ops_ca_file", cfg.RGWAdminOpsCAFile, "the file cannot be read")
		return
	}
	if !x509.NewCertPool().AppendCertsFromPEM(pem) {
		add("rgw_admin_ops_ca_file", cfg.RGWAdminOpsCAFile, "the file holds no PEM certificate")
	}
}
