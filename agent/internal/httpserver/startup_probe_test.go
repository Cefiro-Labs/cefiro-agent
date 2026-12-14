package httpserver

import (
	"context"

	"github.com/stretchr/testify/require"
	"net"
	"net/http"
	"testing"
)

func TestStartupProbeLiveButNeverReadyAndReleasesPort(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	require.NoError(t, listener.Close())
	stop, err := StartStartupProbe(context.Background(), addr)
	require.NoError(t, err)
	defer stop()
	for path, want := range map[string]int{"/health/live": 200, "/health/ready": 503, "/health": 503, "/debug": 404} {
		resp, err := http.Get("http://" + addr + path)
		require.NoError(t, err)
		require.Equal(t, want, resp.StatusCode)
		require.NoError(t, resp.Body.Close())
	}
	stop()
	stop()
	listener, err = net.Listen("tcp", addr)
	require.NoError(t, err)
	require.NoError(t, listener.Close())
}
