package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

// Run against a real gRPC server: it connects, then returns the context's
// cancellation, with the connection monitor off and on.
func TestAgent_Run_ConnectThenCancel(t *testing.T) {
	for _, monitorEnabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("connection monitor enabled=%t", monitorEnabled), func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			grpcServer := grpc.NewServer()
			go func() { _ = grpcServer.Serve(lis) }()
			t.Cleanup(func() {
				grpcServer.Stop()
				_ = lis.Close()
			})

			port := lis.Addr().(*net.TCPAddr).Port
			a := newTestAgent(t, withConfig(func(cfg *config.Config) {
				cfg.API.Host = "127.0.0.1"
				cfg.API.GRPC.Port = port
				cfg.API.GRPC.TLSEnabled = false
				cfg.ConnectionTimeout = 2 * time.Second
				cfg.ConnectionGracePeriod = 200 * time.Millisecond
				cfg.ConnectionMonitor.Enabled = monitorEnabled
				cfg.Logs.Enabled = false
				cfg.ShutdownTimeout = 10 * time.Second
			}))

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- a.Run(ctx) }()

			require.Eventually(t, a.apiClient.IsConnected, 3*time.Second, 50*time.Millisecond, "agent should connect to local gRPC server")

			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("Run did not exit after context cancellation")
			}
			require.NoError(t, a.Shutdown(context.Background()))
		})
	}
}

// Spec: docs/specs/agent-connection.md, Lifecycle steps 4 and 5, criteria 15
// and 63. An API that is down when the agent starts and comes up later: the
// agent keeps dialling the connection NewAgent built, and once it is Ready
// both streams open on it and the report stream delivers, with nothing built
// after the dial.
func TestRunConnectsWhenTheAPIComesUpLater(t *testing.T) {
	api := &shutdownAPI{ready: make(chan struct{})}
	listener := bufconn.Listen(1 << 20)
	var up atomic.Bool
	a := newTestAgent(t, withConfig(func(cfg *config.Config) {
		cfg.API.GRPC.TLSEnabled = false
		cfg.ShutdownTimeout = 10 * time.Second
	}), withDependencies(func(deps *agentDependencies) {
		deps.apiDialOptions = []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			if !up.Load() {
				return nil, errors.New("connection refused")
			}
			return listener.DialContext(ctx)
		})}
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	time.Sleep(200 * time.Millisecond) // several dials fail meanwhile
	require.False(t, a.apiClient.IsConnected())
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, api)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	up.Store(true)

	select {
	case <-api.ready:
	case err := <-done:
		t.Fatalf("Run returned before the API came up: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the report stream never came up once the API did")
	}
	require.Eventually(t, a.commandStreamService.IsHealthy, 10*time.Second, 10*time.Millisecond, "the command stream never came up")
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.NoError(t, a.Shutdown(context.Background()))
}
