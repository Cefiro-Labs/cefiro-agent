package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-connection.md, criterion 44. An AGENT_* variable that
// no setting reads (a typo in extraEnv) used to be dropped without a word, so
// the agent ran with the default. It is now named in one startup warning, and
// the agent still starts: the kubelet injects AGENT_* variables of its own for
// a Service named agent-*, and those are not named.
func TestUnknownAgentEnvIsWarned(t *testing.T) {
	t.Setenv("AGENT_API_CLIENT_ID", "client")
	t.Setenv("AGENT_API_CLIENT_SECRET", "secret")
	t.Setenv("AGENT_LOG_LEVEL", "DEBUG")
	t.Setenv("AGENT_HEARTBEAT_INTERVALL", "10s")
	t.Setenv("AGENT_LOGS_ENABLE", "false")
	for _, link := range []string{
		"AGENT_FOO_SERVICE_HOST", "AGENT_FOO_SERVICE_PORT", "AGENT_FOO_SERVICE_PORT_HTTPS",
		"AGENT_FOO_PORT", "AGENT_FOO_PORT_443_TCP", "AGENT_FOO_PORT_443_TCP_PROTO",
		"AGENT_FOO_PORT_443_TCP_PORT", "AGENT_FOO_PORT_443_TCP_ADDR", "AGENT_FOO_PORT_53_UDP",
		"AGENT_SERVICE_HOST", "AGENT_SERVICE_PORT", "AGENT_PORT", "AGENT_PORT_8080_TCP",
	} {
		t.Setenv(link, "10.0.0.1")
	}

	cfg, err := LoadConfig()
	require.NoError(t, err, "an unknown variable is a warning, not a startup error")
	assert.Equal(t, []string{"AGENT_HEARTBEAT_INTERVALL", "AGENT_LOGS_ENABLE"}, cfg.unknownVariables)
	assert.Equal(t, 30*time.Second, cfg.HeartbeatInterval, "the misspelled value is not applied")

	var logs bytes.Buffer
	cfg.WarnUnknownVariables(slog.New(slog.NewTextHandler(&logs, nil)))
	out := logs.String()
	assert.Equal(t, 1, strings.Count(out, "level=WARN"), out)
	assert.Contains(t, out, "AGENT_HEARTBEAT_INTERVALL")
	assert.Contains(t, out, "AGENT_LOGS_ENABLE")
	assert.NotContains(t, out, "AGENT_FOO")
	assert.NotContains(t, out, "AGENT_LOG_LEVEL")

	// Every name viper reads is known, and only those: each key is read from
	// one name, its automatic one, which every binding repeats
	// (TestAutomaticEnvNamesEqualDocumentedVariables).
	assert.Empty(t, unknownVariables([]string{
		"AGENT_API_HTTP_PORT=443", "AGENT_API_GRPC_PORT=443", "AGENT_K8S_KUBELET_ACCESS=auto",
		"AGENT_API_CLIENT_ID=client", "PATH=/bin", "agent_lowercase=1",
	}))

	logs.Reset()
	(&Config{}).WarnUnknownVariables(slog.New(slog.NewTextHandler(&logs, nil)))
	assert.Empty(t, logs.String(), "no warning without unknown variables")
}

// Spec: docs/specs/agent-connection.md, criterion 44. A retired setting is
// read, not unknown: an older manifest renders AGENT_STATE_DIRECTORY empty,
// and that agent starts without a warning naming it. Set, it stops startup
// instead (agent-kinds-and-outbox criterion 7).
func TestRetiredSettingIsNotWarnedAsUnknown(t *testing.T) {
	t.Setenv("AGENT_API_CLIENT_ID", "client")
	t.Setenv("AGENT_API_CLIENT_SECRET", "secret")
	t.Setenv("AGENT_STATE_DIRECTORY", "")

	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Empty(t, cfg.unknownVariables)

	t.Setenv("AGENT_STATE_DIRECTORY", "/var/lib/cefiro-storage-agent")
	_, err = LoadConfig()
	require.ErrorContains(t, err, "AGENT_STATE_DIRECTORY is no longer supported")
}

// Spec: docs/specs/agent-connection.md, criterion 44 and the configuration
// surface. AGENT_K8S_MODE and AGENT_MAX_CONNECTION_RETRIES were removed:
// nothing read either one. An older chart still renders the first and an
// operator may have set the second; neither stops startup (a 0 retry count
// used to), and the startup warning names both as variables no setting reads.
func TestRemovedKnobsAreWarnedNotRefused(t *testing.T) {
	t.Setenv("AGENT_API_CLIENT_ID", "client")
	t.Setenv("AGENT_API_CLIENT_SECRET", "secret")
	t.Setenv("AGENT_K8S_MODE", "kubeconfig")
	t.Setenv("AGENT_MAX_CONNECTION_RETRIES", "0")

	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, []string{"AGENT_K8S_MODE", "AGENT_MAX_CONNECTION_RETRIES"}, cfg.unknownVariables)
}

// Spec: docs/specs/agent-connection.md, criterion 62. The removed settings
// AGENT_PREFLIGHT_RETRY_DELAY, AGENT_MAX_PREFLIGHT_RETRIES and
// AGENT_COMMAND_STREAM_WAIT_TIMEOUT are no longer validated: a manifest that
// still sets one starts, even with a value their old rules refused, and the
// startup warning names them as variables no setting reads.
func TestRemovedDeprecatedSettingsAreWarnedNotRefused(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_PREFLIGHT_RETRY_DELAY", "0")
	t.Setenv("AGENT_MAX_PREFLIGHT_RETRIES", "0")
	t.Setenv("AGENT_COMMAND_STREAM_WAIT_TIMEOUT", "30s")

	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, []string{"AGENT_COMMAND_STREAM_WAIT_TIMEOUT", "AGENT_MAX_PREFLIGHT_RETRIES", "AGENT_PREFLIGHT_RETRY_DELAY"}, cfg.unknownVariables)
}
