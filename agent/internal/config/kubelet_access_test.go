package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKubeletAccessDefaults(t *testing.T) {
	setTestCredentials(t)

	cfg, err := LoadConfig()
	require.NoError(t, err)
	// auto keeps a new binary working under a chart that only grants nodes/proxy.
	assert.Equal(t, KubeletAccessAuto, cfg.K8s.KubeletAccess)
	assert.Empty(t, cfg.K8s.KubeletCAFile)
	assert.False(t, cfg.K8s.KubeletInsecureSkipVerify)
}

func TestKubeletAccessFromEnv(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_K8S_KUBELET_ACCESS", "direct")
	t.Setenv("AGENT_K8S_KUBELET_SERVICE_ACCOUNT", "cefiro-storage-agent-kubelet-reader")
	t.Setenv("AGENT_K8S_KUBELET_TOKEN_FILE", "/var/run/cefiro/kubelet-token/token")
	t.Setenv("AGENT_K8S_KUBELET_CA_FILE", "/etc/cefiro/kubelet-ca.crt")
	t.Setenv("AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY", "true")
	// An unverified kubelet needs the insecure waiver (kubelet spec criterion 28).
	t.Setenv("AGENT_ALLOW_INSECURE_TRANSPORT", "true")

	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, KubeletAccessDirect, cfg.K8s.KubeletAccess)
	assert.Equal(t, "/etc/cefiro/kubelet-ca.crt", cfg.K8s.KubeletCAFile)
	assert.True(t, cfg.K8s.KubeletInsecureSkipVerify)
}

func TestKubeletAccessRejectsUnknownModeAtLoad(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_K8S_KUBELET_ACCESS", "nodes-proxy")

	_, err := LoadConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AGENT_K8S_KUBELET_ACCESS")
}

func TestValidateConfig_KubeletAccessEnum(t *testing.T) {
	for _, ok := range []string{"", "direct", "proxy", "auto"} {
		cfg := validTestConfig()
		cfg.K8s.KubeletAccess = ok
		// direct needs a kubelet reader (TestDirectWithoutReaderRefusesBoot).
		cfg.K8s.KubeletServiceAccount = "cefiro-storage-agent-kubelet-reader"
		cfg.K8s.KubeletTokenFile = "/var/run/cefiro/kubelet-token/token"
		assert.NoError(t, validate(*cfg), ok)
	}
	for _, bad := range []string{"Direct", "kubelet", "both"} {
		cfg := validTestConfig()
		cfg.K8s.KubeletAccess = bad
		err := validate(*cfg)
		require.Error(t, err, bad)
		assert.Contains(t, err.Error(), "AGENT_K8S_KUBELET_ACCESS")
	}
}

// Kubelet spec criterion 35: with a kubelet reader the token file must be an
// absolute path; without one, the file is not needed (older charts).
func TestKubeletReaderTokenFileMustBeAbsolute(t *testing.T) {
	for _, file := range []string{"", "token", "./run/token"} {
		cfg := validTestConfig()
		cfg.K8s.KubeletServiceAccount = "cefiro-storage-agent-kubelet-reader"
		cfg.K8s.KubeletTokenFile = file
		err := validate(*cfg)
		require.Error(t, err, file)
		assert.Contains(t, err.Error(), "AGENT_K8S_KUBELET_TOKEN_FILE")
	}
	cfg := validTestConfig()
	cfg.K8s.KubeletServiceAccount = "cefiro-storage-agent-kubelet-reader"
	cfg.K8s.KubeletTokenFile = "/var/run/cefiro/kubelet-token/token"
	assert.NoError(t, validate(*cfg))
	cfg = validTestConfig()
	cfg.K8s.KubeletTokenFile = "relative-but-unused"
	assert.NoError(t, validate(*cfg))

	setTestCredentials(t)
	t.Setenv("AGENT_K8S_KUBELET_SERVICE_ACCOUNT", "cefiro-storage-agent-kubelet-reader")
	_, err := LoadConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AGENT_K8S_KUBELET_TOKEN_FILE")
	t.Setenv("AGENT_K8S_KUBELET_TOKEN_FILE", "/var/run/cefiro/kubelet-token/token")
	loaded, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, "cefiro-storage-agent-kubelet-reader", loaded.K8s.KubeletServiceAccount)
	assert.Equal(t, "/var/run/cefiro/kubelet-token/token", loaded.K8s.KubeletTokenFile)
}

// Kubelet spec criterion 35; agent-self-termination config_invalid. direct
// without a kubelet reader would send the agent's own token to every kubelet:
// the agent refuses to start and the error names AGENT_K8S_KUBELET_ACCESS,
// AGENT_K8S_KUBELET_SERVICE_ACCOUNT and the opt-in. A reader or the opt-in
// accepts it; auto and proxy without a reader start (auto then uses only the
// API-server proxy).
func TestDirectWithoutReaderRefusesBoot(t *testing.T) {
	cfg := validTestConfig()
	cfg.K8s.KubeletAccess = KubeletAccessDirect
	err := validate(*cfg)
	require.Error(t, err)
	for _, name := range []string{"AGENT_K8S_KUBELET_ACCESS", "AGENT_K8S_KUBELET_SERVICE_ACCOUNT", "AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true"} {
		assert.Contains(t, err.Error(), name)
	}

	cfg.K8s.KubeletServiceAccount = "cefiro-storage-agent-kubelet-reader"
	cfg.K8s.KubeletTokenFile = "/var/run/cefiro/kubelet-token/token"
	assert.NoError(t, validate(*cfg), "with a kubelet reader")
	cfg = validTestConfig()
	cfg.K8s.KubeletAccess = KubeletAccessDirect
	cfg.K8s.KubeletUseAgentToken = true
	assert.NoError(t, validate(*cfg), "with the opt-in")
	for _, mode := range []string{"", KubeletAccessAuto, KubeletAccessProxy} {
		cfg = validTestConfig()
		cfg.K8s.KubeletAccess = mode
		assert.NoError(t, validate(*cfg), mode)
	}

	setTestCredentials(t)
	t.Setenv("AGENT_K8S_KUBELET_ACCESS", "direct")
	_, err = LoadConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "AGENT_K8S_KUBELET_SERVICE_ACCOUNT")
	t.Setenv("AGENT_K8S_KUBELET_USE_AGENT_TOKEN", "true")
	loaded, err := LoadConfig()
	require.NoError(t, err)
	assert.True(t, loaded.K8s.KubeletUseAgentToken)
}
