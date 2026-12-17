package config

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-connection.md, criteria 1-3.
func TestPlaintextTransportRequiresExplicitOptIn(t *testing.T) {
	for _, tc := range []struct {
		scheme  string
		grpcTLS bool
		refused []string
	}{
		{"https", true, nil},
		{"http", true, []string{"AGENT_API_HTTP_SCHEME"}},
		{"https", false, []string{"AGENT_API_GRPC_TLS_ENABLED"}},
		{"http", false, []string{"AGENT_API_HTTP_SCHEME", "AGENT_API_GRPC_TLS_ENABLED"}},
	} {
		for _, allow := range []bool{false, true} {
			cfg := validTestConfig()
			cfg.API.HTTP.Scheme = tc.scheme
			cfg.API.GRPC.TLSEnabled = tc.grpcTLS
			cfg.AllowInsecureTransport = allow
			err := validate(*cfg)
			assert.Len(t, cfg.InsecureSettings(), len(tc.refused), "%s grpcTLS=%t", tc.scheme, tc.grpcTLS)
			if allow || len(tc.refused) == 0 {
				assert.NoError(t, err, "%s grpcTLS=%t allow=%t", tc.scheme, tc.grpcTLS, allow)
				continue
			}
			require.Error(t, err, "%s grpcTLS=%t", tc.scheme, tc.grpcTLS)
			for _, field := range tc.refused {
				assert.Contains(t, err.Error(), field)
			}
			assert.Contains(t, err.Error(), "AGENT_ALLOW_INSECURE_TRANSPORT=true")
		}
	}
}

func TestLoadConfigRefusesPlaintextUnlessAllowed(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_API_HTTP_SCHEME", "http")
	t.Setenv("AGENT_API_GRPC_TLS_ENABLED", "false")

	_, err := LoadConfig()
	require.ErrorContains(t, err, "AGENT_ALLOW_INSECURE_TRANSPORT")

	t.Setenv("AGENT_ALLOW_INSECURE_TRANSPORT", "true")
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.True(t, cfg.AllowInsecureTransport)
	assert.Equal(t, []string{"AGENT_API_HTTP_SCHEME=http", "AGENT_API_GRPC_TLS_ENABLED=false"}, cfg.InsecureSettings())
}

// Spec criterion 21: disabling certificate verification needs the same waiver
// as plaintext, whatever the transport, and the error names both variables.
func TestSkipVerifyRequiresExplicitOptIn(t *testing.T) {
	for _, scheme := range []string{"https", "http"} {
		for _, grpcTLS := range []bool{true, false} {
			for _, skip := range []bool{false, true} {
				for _, allow := range []bool{false, true} {
					cfg := validTestConfig()
					cfg.API.HTTP.Scheme = scheme
					cfg.API.GRPC.TLSEnabled = grpcTLS
					cfg.API.TLS.InsecureSkipVerify = skip
					cfg.AllowInsecureTransport = allow
					name := fmt.Sprintf("%s grpcTLS=%t skip=%t allow=%t", scheme, grpcTLS, skip, allow)
					err := validate(*cfg)
					assert.Equal(t, skip, slices.Contains(cfg.InsecureSettings(), "AGENT_API_TLS_INSECURE_SKIP_VERIFY=true"), name)
					plaintext := map[bool]int{false: 1, true: 0}
					assert.Len(t, cfg.InsecureSettings(), plaintext[scheme == "https"]+plaintext[grpcTLS]+map[bool]int{false: 0, true: 1}[skip], name)
					if allow || !skip {
						if err != nil {
							assert.NotContains(t, err.Error(), "AGENT_API_TLS_INSECURE_SKIP_VERIFY", name)
						}
						if allow {
							assert.NoError(t, err, name)
						}
						continue
					}
					require.Error(t, err, name)
					assert.Contains(t, err.Error(), "AGENT_API_TLS_INSECURE_SKIP_VERIFY", name)
					assert.Contains(t, err.Error(), "AGENT_ALLOW_INSECURE_TRANSPORT=true", name)
				}
			}
		}
	}
}

func TestLoadConfigRefusesSkipVerifyUnlessAllowed(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_API_TLS_INSECURE_SKIP_VERIFY", "true")

	_, err := LoadConfig()
	require.ErrorContains(t, err, "AGENT_API_TLS_INSECURE_SKIP_VERIFY")
	require.ErrorContains(t, err, "AGENT_ALLOW_INSECURE_TRANSPORT")

	t.Setenv("AGENT_ALLOW_INSECURE_TRANSPORT", "true")
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, []string{"AGENT_API_TLS_INSECURE_SKIP_VERIFY=true"}, cfg.InsecureSettings())
}

// Spec criterion 4 and the invariant "validation reports, never rewrites":
// out-of-range values fail at startup; nothing is clamped.
func TestOutOfRangeValuesAreRejectedNotClamped(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
		field  string
	}{
		{"full scan below 30s", func(c *Config) { c.Discovery.FullScanInterval = 5 * time.Second }, "AGENT_DISCOVERY_FULL_SCAN_INTERVAL"},
		{"full scan above 10m", func(c *Config) { c.Discovery.FullScanInterval = 10*time.Minute + time.Second }, "AGENT_DISCOVERY_FULL_SCAN_INTERVAL"},
		{"event send timeout below 50ms", func(c *Config) { c.Discovery.EventSendTimeout = time.Millisecond }, "AGENT_DISCOVERY_EVENT_SEND_TIMEOUT"},
		{"event send timeout above 30s", func(c *Config) { c.Discovery.EventSendTimeout = time.Minute }, "AGENT_DISCOVERY_EVENT_SEND_TIMEOUT"},
		{"event send timeout zero", func(c *Config) { c.Discovery.EventSendTimeout = 0 }, "AGENT_DISCOVERY_EVENT_SEND_TIMEOUT"},
		{"watch initial delay below 100ms", func(c *Config) { c.Discovery.WatchInitialDelay = 10 * time.Millisecond }, "AGENT_DISCOVERY_WATCH_INITIAL_DELAY"},
		{"watch max below initial", func(c *Config) {
			c.Discovery.WatchInitialDelay = 10 * time.Second
			c.Discovery.WatchMaxDelay = time.Second
		}, "AGENT_DISCOVERY_WATCH_MAX_DELAY"},
		{"negative change buffer", func(c *Config) { c.Discovery.ChangeBufferSize = -1 }, "AGENT_DISCOVERY_CHANGE_BUFFER_SIZE"},
		// Effective values: an initial delay above the maximum is refused
		// whatever the maximum's source (TestZeroResolvesBeforeCrossFieldRules).
		{"watch initial above the default max", func(c *Config) { c.Discovery.WatchInitialDelay = 90 * time.Second }, "AGENT_DISCOVERY_WATCH_MAX_DELAY"},
		// 0 used to mean "unbounded"; it is now refused as such, not only
		// because it is below reconnect_delay.
		{"max reconnect delay zero", func(c *Config) { c.MaxReconnectDelay = 0 }, "AGENT_MAX_RECONNECT_DELAY: 0s (must be > 0: reconnect backoff is always bounded)"},
		{"max reconnect delay negative", func(c *Config) { c.MaxReconnectDelay = -time.Second }, "AGENT_MAX_RECONNECT_DELAY"},
		{"multiplier NaN", func(c *Config) { c.RetryBackoffMultiplier = math.NaN() }, "AGENT_RETRY_BACKOFF_MULTIPLIER"},
		{"multiplier infinite", func(c *Config) { c.RetryBackoffMultiplier = math.Inf(1) }, "AGENT_RETRY_BACKOFF_MULTIPLIER"},
		{"negative ceph collect interval", func(c *Config) { c.CephCollectInterval = -time.Second }, "AGENT_CEPH_COLLECT_INTERVAL"},
		{"negative logs poll interval", func(c *Config) { c.Logs.PollInterval = -time.Second }, "AGENT_LOGS_POLL_INTERVAL"},
		{"negative logs batch", func(c *Config) { c.Logs.MaxBatchBytes = -1 }, "AGENT_LOGS_MAX_BATCH_BYTES"},
		// Spec criterion 22: 0 never means "never exit".
		{"credential rejection count zero", func(c *Config) { c.CredentialRejectionExitCount = 0 }, "AGENT_CREDENTIAL_REJECTION_EXIT_COUNT"},
		{"credential rejection count negative", func(c *Config) { c.CredentialRejectionExitCount = -1 }, "AGENT_CREDENTIAL_REJECTION_EXIT_COUNT"},
		{"credential rejection period zero", func(c *Config) { c.CredentialRejectionExitAfter = 0 }, "AGENT_CREDENTIAL_REJECTION_EXIT_AFTER"},
		{"credential rejection period negative", func(c *Config) { c.CredentialRejectionExitAfter = -time.Minute }, "AGENT_CREDENTIAL_REJECTION_EXIT_AFTER"},
		// Self-termination criterion 9: 0 never steps down; anything shorter
		// than a minute would during an API server restart.
		{"kubernetes unreachable bound negative", func(c *Config) { c.K8s.UnreachableExitAfter = -time.Minute }, "AGENT_K8S_UNREACHABLE_EXIT_AFTER"},
		{"kubernetes unreachable bound below 1m", func(c *Config) { c.K8s.UnreachableExitAfter = 30 * time.Second }, "AGENT_K8S_UNREACHABLE_EXIT_AFTER"},
		// Interval bounds: the API drops a stream after 120s without a
		// heartbeat, and sub-second intervals flood their targets.
		{"heartbeat below 1s", func(c *Config) { c.HeartbeatInterval = 999 * time.Millisecond }, "AGENT_HEARTBEAT_INTERVAL"},
		{"heartbeat above 60s", func(c *Config) { c.HeartbeatInterval = 61 * time.Second }, "AGENT_HEARTBEAT_INTERVAL"},
		{"heartbeat at the API threshold", func(c *Config) { c.HeartbeatInterval = 2 * time.Minute }, "AGENT_HEARTBEAT_INTERVAL"},
		{"health interval 10ms", func(c *Config) {
			c.HealthChecks.Interval = 10 * time.Millisecond
			c.HealthChecks.Timeout = 5 * time.Millisecond
		}, "AGENT_HEALTH_CHECKS_INTERVAL"},
		{"health timeout equals interval", func(c *Config) { c.HealthChecks.Timeout = c.HealthChecks.Interval }, "AGENT_HEALTH_CHECKS_TIMEOUT"},
		{"health timeout above interval", func(c *Config) {
			c.HealthChecks.Interval = 5 * time.Second
			c.HealthChecks.Timeout = 10 * time.Second
		}, "AGENT_HEALTH_CHECKS_TIMEOUT"},
		{"monitor interval below 5s", func(c *Config) { c.ConnectionMonitor.HealthCheckInterval = 4 * time.Second }, "AGENT_CONNECTION_MONITOR_HEALTH_CHECK_INTERVAL"},
		{"ceph collect below 1s", func(c *Config) { c.CephCollectInterval = 100 * time.Millisecond }, "AGENT_CEPH_COLLECT_INTERVAL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(cfg)
			// ValidateConfig receives a copy, so it cannot rewrite the value
			// the operator declared: it can only refuse it.
			require.ErrorContains(t, validate(*cfg), tc.field)
		})
	}
	// The interval bounds accept their limits.
	cfg := validTestConfig()
	cfg.HeartbeatInterval = time.Second
	cfg.HealthChecks.Interval, cfg.HealthChecks.Timeout = time.Second, 999*time.Millisecond
	cfg.ConnectionMonitor.HealthCheckInterval = 5 * time.Second
	cfg.CephCollectInterval = time.Second
	require.NoError(t, validate(*cfg))
	cfg.HeartbeatInterval = time.Minute
	require.NoError(t, validate(*cfg))
}

func TestLoadConfigFailsInsteadOfClampingDiscovery(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_DISCOVERY_FULL_SCAN_INTERVAL", "5s")
	_, err := LoadConfig()
	require.ErrorContains(t, err, "AGENT_DISCOVERY_FULL_SCAN_INTERVAL")

	t.Setenv("AGENT_DISCOVERY_FULL_SCAN_INTERVAL", "5m")
	t.Setenv("AGENT_MAX_RECONNECT_DELAY", "0s")
	_, err = LoadConfig()
	require.ErrorContains(t, err, "AGENT_MAX_RECONNECT_DELAY")
}

// configLeafKeys walks Config's mapstructure tags: the keys Unmarshal can fill.
func configLeafKeys(t reflect.Type, prefix string) []string {
	var keys []string
	for i := range t.NumField() {
		f := t.Field(i)
		tag := f.Tag.Get("mapstructure")
		if tag == "" || tag == "-" {
			continue
		}
		key := prefix + tag
		if f.Type.Kind() == reflect.Struct && f.Type != reflect.TypeOf(time.Duration(0)) {
			keys = append(keys, configLeafKeys(f.Type, key+".")...)
			continue
		}
		keys = append(keys, key)
	}
	return keys
}

// Spec criterion 6 (code side): every field is reachable from an AGENT_*
// variable, and every default names a real field. viper's AutomaticEnv only
// fills keys it already knows, so a field without a default (an empty one for
// the credentials and TLS files) would be silently unconfigurable.
func TestEveryConfigFieldIsReachableFromTheEnvironment(t *testing.T) {
	v := viper.New()
	setDefaults(v)
	known := v.AllKeys()
	fields := configLeafKeys(reflect.TypeOf(Config{}), "")
	slices.Sort(known)
	slices.Sort(fields)
	assert.Equal(t, fields, known)
}

// Spec criterion 7 (code side). viper reads a key from its automatic name
// (AGENT_ + the key, dots as underscores), and the agent binds no other name:
// one variable per key, the documented one. A binding to another name would
// add a second, lower-priority variable instead of renaming the key's. The API
// ports used to be the keys api.http.http_port and api.grpc.grpc_port, bound
// to AGENT_API_HTTP_PORT and AGENT_API_GRPC_PORT: the undocumented
// AGENT_API_HTTP_HTTP_PORT and AGENT_API_GRPC_GRPC_PORT were read too, and won
// over the documented names.
func TestAutomaticEnvNamesEqualDocumentedVariables(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_API_HTTP_PORT", "8443")
	t.Setenv("AGENT_API_GRPC_PORT", "9443")
	t.Setenv("AGENT_API_HTTP_HTTP_PORT", "1111")
	t.Setenv("AGENT_API_GRPC_GRPC_PORT", "2222")
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, 8443, cfg.API.HTTP.Port, "the documented variable sets the token endpoint port")
	assert.Equal(t, 9443, cfg.API.GRPC.Port, "the documented variable sets the gRPC port")
	assert.NotContains(t, knownVariables(), "AGENT_API_HTTP_HTTP_PORT")
	assert.NotContains(t, knownVariables(), "AGENT_API_GRPC_GRPC_PORT")
}

// chartDefaultEnv is the ConfigMap the agent chart renders with default
// values. tests/unit/test_helm_agent_config_surface.py fails when it drifts from
// the chart (this module's tests cannot read deploy/).
var chartDefaultEnv = map[string]string{
	"AGENT_MOUNT_MAINTENANCE_ENABLED":                  "true",
	"AGENT_NODE_MAINTENANCE_ENABLED":                   "true",
	"AGENT_MIRROR_PEERING_ENABLED":                     "false",
	"AGENT_MIRROR_FAILOVER_ENABLED":                    "false",
	"AGENT_CEPH_WORKLOAD_PERF_ENABLED":                 "true",
	"AGENT_RGW_ADMIN_OPS_ENABLED":                      "true",
	"AGENT_LOG_LEVEL":                                  "INFO",
	"AGENT_DEBUG_CEPH_JSON":                            "false",
	"AGENT_METRICS_ADDRESS":                            ":9090",
	"AGENT_DIAGNOSTIC_ADDRESS":                         ":8082",
	"AGENT_K8S_KUBELET_ACCESS":                         "auto",
	"AGENT_K8S_KUBELET_CA_FILE":                        "",
	"AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY":           "false",
	"AGENT_K8S_KUBELET_SERVICE_ACCOUNT":                "cefiro-storage-agent-kubelet-reader",
	"AGENT_K8S_KUBELET_TOKEN_FILE":                     "/var/run/cefiro/kubelet-token/token",
	"AGENT_API_HOST":                                   "agents.storage.cefiro.io",
	"AGENT_API_HTTP_SCHEME":                            "https",
	"AGENT_API_HTTP_PORT":                              "443",
	"AGENT_API_HTTP_TOKEN_PATH":                        "/oauth2/token",
	"AGENT_API_GRPC_MAX_CHANGESET_BYTES":               "15728640",
	"AGENT_API_GRPC_PORT":                              "443",
	"AGENT_API_GRPC_TLS_ENABLED":                       "true",
	"AGENT_API_TLS_INSECURE_SKIP_VERIFY":               "false",
	"AGENT_ALLOW_INSECURE_TRANSPORT":                   "false",
	"AGENT_HEALTH_CHECKS_MEMORY_WARNING_THRESHOLD_MB":  "358",
	"AGENT_HEALTH_CHECKS_MEMORY_CRITICAL_THRESHOLD_MB": "460",
	"AGENT_SHUTDOWN_TIMEOUT":                           "30s",
}

// Spec criterion 5: a default chart install passes the agent's validation.
func TestChartDefaultEnvironmentIsValid(t *testing.T) {
	for key, value := range chartDefaultEnv {
		t.Setenv(key, value)
	}
	t.Setenv("AGENT_API_CLIENT_ID", "client")
	t.Setenv("AGENT_API_CLIENT_SECRET", "secret")
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, ":8082", cfg.DiagnosticAddress)
	assert.Empty(t, cfg.InsecureSettings())
	assert.Empty(t, cfg.unknownVariables, "the chart sets no variable the agent ignores")
	assert.Equal(t, 10, cfg.CredentialRejectionExitCount)
	assert.Equal(t, 10*time.Minute, cfg.CredentialRejectionExitAfter)
	assert.Equal(t, 10*time.Minute, cfg.K8s.UnreachableExitAfter)
}

// Spec: agent-self-termination.md criteria 4 and 8; agent-connection.md,
// configuration surface. AGENT_TERMINATION_LOG_PATH set and empty disables
// the termination message. viper takes an empty variable for an unset one,
// so it used to leave /dev/termination-log in place, a file the kubelet
// always creates. Every other variable keeps that rule: empty is its default.
func TestEmptyTerminationPathEnvDisablesMessage(t *testing.T) {
	t.Setenv("AGENT_API_CLIENT_ID", "client")
	t.Setenv("AGENT_API_CLIENT_SECRET", "secret")

	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, DefaultTerminationLogPath, cfg.TerminationLogPath, "unset, the default stands")

	t.Setenv("AGENT_TERMINATION_LOG_PATH", "/var/log/agent-termination")
	cfg, err = LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, "/var/log/agent-termination", cfg.TerminationLogPath, "set, the variable wins")

	t.Setenv("AGENT_TERMINATION_LOG_PATH", "")
	t.Setenv("AGENT_LOG_LEVEL", "")
	t.Setenv("AGENT_METRICS_ADDRESS", "")
	cfg, err = LoadConfig()
	require.NoError(t, err)
	assert.Empty(t, cfg.TerminationLogPath, "set and empty, the message is disabled")
	assert.Equal(t, "INFO", cfg.LogLevel, "any other variable set and empty keeps its default")
	assert.Equal(t, ":8081", cfg.MetricsAddress, "any other variable set and empty keeps its default")
}

// Spec criterion 4. Validation reports every refused setting at once, under
// its AGENT_* variable, missing credentials included: the credential check
// used to run first and stop, so each restart named one more variable.
func TestValidateReportsEveryErrorAtOnce(t *testing.T) {
	t.Setenv("AGENT_API_CLIENT_ID", "")
	t.Setenv("AGENT_API_CLIENT_SECRET", "")
	t.Setenv("AGENT_HEARTBEAT_INTERVAL", "2m")
	t.Setenv("AGENT_API_HTTP_SCHEME", "http")
	t.Setenv("AGENT_DISCOVERY_FULL_SCAN_INTERVAL", "5s")

	_, err := LoadConfig()
	var refused ValidationErrors
	require.ErrorAs(t, err, &refused, "%v", err)
	var fields []string
	for _, e := range refused {
		fields = append(fields, e.Field)
	}
	assert.ElementsMatch(t, []string{
		"AGENT_API_CLIENT_ID", "AGENT_API_CLIENT_SECRET", "AGENT_HEARTBEAT_INTERVAL",
		"AGENT_API_HTTP_SCHEME", "AGENT_DISCOVERY_FULL_SCAN_INTERVAL",
	}, fields)
}

// Spec criteria 1, 2, 21 and 28. One table holds every setting that needs
// AGENT_ALLOW_INSECURE_TRANSPORT=true, and both the startup refusal and the
// startup warning read it: a waivable setting cannot be refused without being
// listed when waived, or listed without being refused. Every row, active
// alone, is refused naming its variable and the waiver; with the waiver it
// starts and is the one setting listed.
func TestInsecureSettingsTableDrivesRefusalAndWarning(t *testing.T) {
	cases := map[string]struct {
		activate func(*Config)
		listed   string
	}{
		"api.http.scheme":                  {func(c *Config) { c.API.HTTP.Scheme = "http" }, "AGENT_API_HTTP_SCHEME=http"},
		"api.grpc.tls_enabled":             {func(c *Config) { c.API.GRPC.TLSEnabled = false }, "AGENT_API_GRPC_TLS_ENABLED=false"},
		"api.tls.insecure_skip_verify":     {func(c *Config) { c.API.TLS.InsecureSkipVerify = true }, "AGENT_API_TLS_INSECURE_SKIP_VERIFY=true"},
		"k8s.kubelet_insecure_skip_verify": {func(c *Config) { c.K8s.KubeletInsecureSkipVerify = true }, "AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY=true"},
	}
	var keys []string
	for _, s := range insecureSettings {
		keys = append(keys, s.key)
	}
	require.ElementsMatch(t, slices.Collect(maps.Keys(cases)), keys, "every waivable setting has a case here")
	assert.Empty(t, validTestConfig().InsecureSettings(), "a verified configuration lists none")

	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			cfg := validTestConfig()
			cases[key].activate(cfg)
			var refused ValidationErrors
			require.ErrorAs(t, validate(*cfg), &refused)
			require.Len(t, refused, 1, "%v", refused)
			assert.Equal(t, toEnvVar(key), refused[0].Field)
			assert.Contains(t, refused[0].Message, "AGENT_ALLOW_INSECURE_TRANSPORT=true")

			cfg.AllowInsecureTransport = true
			require.NoError(t, validate(*cfg))
			assert.Equal(t, []string{cases[key].listed}, cfg.InsecureSettings())
		})
	}
}
