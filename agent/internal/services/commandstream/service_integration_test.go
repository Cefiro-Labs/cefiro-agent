package commandstream

import (
	"context"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testCommandStreamService(t *testing.T) (*Service, *bidirectionalCommandStream) {
	t.Helper()
	stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command, 4)}
	return testCommandStreamServiceOn(t, &switchClient{current: &mockAgentCommandClient{stream: stream}}), stream
}

// testCommandStreamServiceOn is a service whose streams client opens.
func testCommandStreamServiceOn(t *testing.T, client v1.AgentCommandClient) *Service {
	t.Helper()
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)

	cfg := &config.Config{HeartbeatInterval: 30 * time.Millisecond}
	return NewService(logger, client, eh, mc, cfg, ServiceResources{}, func(string) {})
}

func TestService_StartStopWithMockStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, stream := testCommandStreamService(t)
		svc.streamManager.reconnector.NoteDown(status.Error(codes.AlreadyExists, "previous conflict"))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		require.NoError(t, svc.Start(ctx))
		assert.True(t, svc.IsRunning())
		assert.False(t, svc.IsHealthy())
		require.Error(t, svc.LastDownErr())
		stream.recvCh <- &v1.Command{}
		synctest.Wait()
		require.True(t, svc.IsHealthy())
		require.NoError(t, svc.LastDownErr())

		require.NoError(t, svc.StopContext(context.Background()))
		assert.False(t, svc.IsRunning())
	})
}

func TestService_IsHealthyWhenNotRunning(t *testing.T) {
	svc, _ := testCommandStreamService(t)
	assert.False(t, svc.IsHealthy())
}

func TestService_SettersAndDelegates(t *testing.T) {
	svc, _ := testCommandStreamService(t)

	svc.SetVersionInfo("agent-v", "k8s-v", "20.2.4")
	require.NoError(t, svc.SetHooks(Hooks{Restart: func(string) {}}))
	assert.NotNil(t, svc.commandDispatcher.hooks.Restart, "the dispatcher runs the fence-leak restart")

	// The result channel is buffered at construction, even before Start.
	require.NoError(t, svc.commandProcessor.sendCommandResult(receivedCommand{}, &v1.CommandResult{CommandId: "x"}))
}

func TestService_SendResultWhenRunning(t *testing.T) {
	svc, stream := testCommandStreamService(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	require.NoError(t, svc.Start(ctx))
	defer func() { _ = svc.StopContext(context.Background()) }()

	require.NoError(t, svc.commandProcessor.sendCommandResult(receivedCommand{}, &v1.CommandResult{
		CommandId: "svc-result",
		Payload: &v1.CommandResult_Heartbeat{
			Heartbeat: &v1.Heartbeat{Timestamp: time.Now().Unix()},
		},
	}))

	require.Eventually(t, func() bool {
		for _, r := range stream.sentResults() {
			if r.CommandId == "svc-result" {
				return true
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond)
}

func TestService_StartUsesConfigHeartbeatInterval(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg      *config.Config
		interval time.Duration
	}{
		"configured": {&config.Config{HeartbeatInterval: 25 * time.Millisecond}, 25 * time.Millisecond},
		"default":    {nil, 30 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger := slog.Default()
				eh := agenterrors.NewErrorHandler(logger)
				mc, _ := metrics.NewCollector(prometheus.NewRegistry())
				stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command)}
				svc := NewService(logger, &mockAgentCommandClient{stream: stream}, eh, mc, tc.cfg, ServiceResources{}, func(string) {})
				require.NoError(t, svc.Start(context.Background()))
				defer func() { _ = svc.StopContext(context.Background()) }()
				heartbeats := func() int {
					return len(slices.DeleteFunc(commandIDs(stream.sentResults()), func(id string) bool { return id != CommandIDHeartbeat }))
				}

				time.Sleep(tc.interval - time.Millisecond)
				synctest.Wait()
				require.Zero(t, heartbeats(), "no heartbeat before the first interval")
				time.Sleep(time.Millisecond)
				synctest.Wait()
				require.Equal(t, 1, heartbeats(), "the first heartbeat at the interval")
				time.Sleep(tc.interval)
				synctest.Wait()
				require.Equal(t, 2, heartbeats())
			})
		})
	}
}

// Start's goroutines read the hooks without a lock, so SetHooks refuses once a
// Start began, and the hooks installed before it stay.
func TestSetHooksRefusedOnceStarted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, _ := testCommandStreamService(t)
		require.NoError(t, svc.SetHooks(Hooks{Restart: func(string) {}}))
		require.NoError(t, svc.Start(t.Context()))
		require.ErrorIs(t, svc.SetHooks(Hooks{}), errHooksAfterStart)
		require.NotNil(t, svc.commandDispatcher.hooks.Restart, "a refused SetHooks replaced the installed hooks")
		require.NoError(t, svc.StopContext(context.Background()))
		require.ErrorIs(t, svc.SetHooks(Hooks{}), errHooksAfterStart, "a stopped service's goroutines may still be draining")
	})
}
