package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadConfig(t *testing.T) {

	t.Run("should load configuration from the environment correctly", func(t *testing.T) {
		for key, value := range map[string]string{
			"AGENT_LOG_LEVEL":            "DEBUG",
			"AGENT_HEARTBEAT_INTERVAL":   "15s",
			"AGENT_API_CLIENT_ID":        "test-client-id",
			"AGENT_API_CLIENT_SECRET":    "test-client-secret",
			"AGENT_API_HOST":             "api.example.com",
			"AGENT_API_HTTP_SCHEME":      "https",
			"AGENT_API_HTTP_PORT":        "443",
			"AGENT_API_HTTP_TOKEN_PATH":  "/oauth2/token",
			"AGENT_API_GRPC_PORT":        "4433",
			"AGENT_API_GRPC_TLS_ENABLED": "true",
		} {
			t.Setenv(key, value)
		}

		cfg, err := LoadConfig()
		require.NoError(t, err)
		require.NotNil(t, cfg)

		assert.Equal(t, "DEBUG", cfg.LogLevel)
		assert.Equal(t, 15*time.Second, cfg.HeartbeatInterval)
		assert.Equal(t, "test-client-id", cfg.API.ClientID)
		assert.Equal(t, "test-client-secret", cfg.API.ClientSecret)
		assert.Equal(t, "https", cfg.API.HTTP.Scheme)
		assert.Equal(t, "api.example.com", cfg.API.Host)
		assert.Equal(t, 443, cfg.API.HTTP.Port)
		assert.Equal(t, 4433, cfg.API.GRPC.Port)
		assert.Empty(t, cfg.InsecureSettings())
	})

	t.Run("should apply default values for missing fields", func(t *testing.T) {
		// Only the required variables
		setTestCredentials(t)

		cfg, err := LoadConfig()
		require.NoError(t, err)
		require.NotNil(t, cfg)

		assert.Equal(t, "INFO", cfg.LogLevel)         // Default value
		assert.Equal(t, "https", cfg.API.HTTP.Scheme) // Secure default
		// Hydra's token endpoint as served by the API. The previous default
		// (/application/o/token/) was an Authentik leftover that 404s.
		assert.Equal(t, "/oauth2/token", cfg.API.HTTP.TokenPath) // Default value
		assert.Empty(t, cfg.InsecureSettings())                  // verified TLS by default
	})

	t.Run("should return error if required client credentials are missing", func(t *testing.T) {
		// Set and empty counts as unset, so a client ID in the test
		// process's environment cannot satisfy the check.
		t.Setenv("AGENT_API_CLIENT_ID", "")
		t.Setenv("AGENT_API_CLIENT_SECRET", "")
		t.Setenv("AGENT_LOG_LEVEL", "INFO")

		_, err := LoadConfig()
		require.Error(t, err)
		for _, name := range []string{"AGENT_API_CLIENT_ID", "AGENT_API_CLIENT_SECRET"} {
			assert.Contains(t, err.Error(), name+":  (required environment variable is not set)")
		}
	})

	t.Run("should test GRPCAddress method", func(t *testing.T) {
		setTestCredentials(t)
		t.Setenv("AGENT_API_HOST", "localhost")
		t.Setenv("AGENT_API_GRPC_PORT", "9000")

		cfg, err := LoadConfig()
		require.NoError(t, err)

		assert.Equal(t, "localhost:9000", cfg.API.GRPCAddress())
	})
}
