package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAPIConfig_TLSHelpers(t *testing.T) {
	t.Run("GRPCUseTLS reflects tls_enabled", func(t *testing.T) {
		assert.True(t, (&APIConfig{GRPC: GRPCConfig{TLSEnabled: true}}).GRPCUseTLS())
		assert.False(t, (&APIConfig{GRPC: GRPCConfig{TLSEnabled: false}}).GRPCUseTLS())
	})

	t.Run("GRPCAddress formats host and port", func(t *testing.T) {
		cfg := APIConfig{Host: "api.example.com", GRPC: GRPCConfig{Port: 4433}}
		assert.Equal(t, "api.example.com:4433", cfg.GRPCAddress())
	})
}
