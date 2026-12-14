package config

import (
	"github.com/stretchr/testify/require"
	"net"
	"net/url"
	"testing"
)

func TestEndpointsShareIPv6HostConvention(t *testing.T) {
	for _, host := range []string{"api.example.com", "127.0.0.1", "::1", "[::1]", "fe80::1%eth0", "[fe80::1%eth0]"} {
		t.Run(host, func(t *testing.T) {
			cfg := APIConfig{Host: host, HTTP: HTTPConfig{Scheme: "https", Port: 8443}, GRPC: GRPCConfig{Port: 4433}}
			gh, gp, err := net.SplitHostPort(cfg.GRPCAddress())
			require.NoError(t, err)
			require.Equal(t, "4433", gp)
			for _, path := range []string{"/health", "/oauth2/token"} {
				u, err := url.Parse(cfg.HTTPURL(path))
				require.NoError(t, err)
				require.Equal(t, gh, u.Hostname())
				require.Equal(t, "8443", u.Port())
				require.Equal(t, path, u.Path)
			}
		})
	}
}
