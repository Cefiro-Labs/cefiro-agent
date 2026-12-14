package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadConfig_UnparseableDuration(t *testing.T) {
	setTestCredentials(t)
	t.Setenv("AGENT_HEARTBEAT_INTERVAL", "not-a-duration")

	_, err := LoadConfig()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to unmarshal config")
	assert.Contains(t, err.Error(), "AGENT_HEARTBEAT_INTERVAL")
	assert.NotContains(t, err.Error(), "'heartbeat_interval'", "the variable, not viper's key")
}

// A value that is not its type is refused naming the AGENT_* variable, for a
// duration, an integer and a boolean, nested keys included.
func TestLoadConfig_UnparseableValueNamesTheVariable(t *testing.T) {
	for _, variable := range []string{"AGENT_HEARTBEAT_INTERVAL", "AGENT_API_HTTP_PORT", "AGENT_API_TLS_INSECURE_SKIP_VERIFY"} {
		t.Run(variable, func(t *testing.T) {
			setTestCredentials(t)
			t.Setenv(variable, "not-a-value")

			_, err := LoadConfig()
			require.Error(t, err)
			assert.Contains(t, err.Error(), variable+" ")
		})
	}
}
