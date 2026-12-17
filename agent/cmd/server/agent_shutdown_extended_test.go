package main

import (
	"context"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/httpserver"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/commandstream"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAgent_Shutdown_idempotent(t *testing.T) {
	a := &Agent{
		config:       minimalTestConfig(),
		logger:       testLogger(),
		errorHandler: testErrorHandler(t),
		orchestrator: lifecycle.NewOrchestrator(testLogger()),
	}
	require.NoError(t, a.Shutdown(context.Background()))
	require.NoError(t, a.Shutdown(context.Background()))
}

func TestAgent_Shutdown_withComponents(t *testing.T) {
	cfg := minimalTestConfig()
	logger := testLogger()
	rm := newFakeResourceManagerForCeph(t)
	mgr := ceph.NewCephConnManager(rm, logger)
	autoCollector := buildTestAutoCollectorFromRM(t, rm)

	orch := lifecycle.NewOrchestrator(logger)
	orch.Register(lifecycle.NewServerComponent("metrics", httpserver.NewMetricsServer(":0", logger)))

	tokens := &fakeTokenManager{}
	a := &Agent{
		dependencies:      defaultAgentDependencies(),
		config:            cfg,
		logger:            logger,
		errorHandler:      testErrorHandler(t),
		metricsCollector:  testMetricsCollector(t),
		orchestrator:      orch,
		cephStack:         newCephStack(logger, mgr, autoCollector, func(context.Context, <-chan ceph.CephResourceChange) {}),
		cephConnMgr:       mgr,
		cephAutoCollector: autoCollector,
		tokenManager:      tokens,
		commandStreamService: commandstream.NewService(
			logger, nil, testErrorHandler(t), testMetricsCollector(t),
			cfg, commandstream.ServiceResources{ResourceManager: rm}, func(string) {},
		),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, orch.StartAll(ctx))
	require.NoError(t, a.cephStack.StartAll(ctx))

	err := a.Shutdown(ctx)
	assert.NoError(t, err)
	assert.EqualValues(t, 1, tokens.stops.Load(), "Shutdown stops the token manager")
}

// A panic mid-shutdown used to be logged and then swallowed: Shutdown had no
// named return, so it reported nil and runMain printed "Agent shut down
// gracefully" + exit 0 while everything past the panic point was skipped.
func TestAgent_Shutdown_panicSurfacesAsError(t *testing.T) {
	a := &Agent{dependencies: defaultAgentDependencies(), config: minimalTestConfig(),
		logger:       testLogger(),
		errorHandler: testErrorHandler(t),
		orchestrator: lifecycle.NewOrchestrator(testLogger()),
		cephStack: startedGroup(t, &stubComponent{name: "ceph_auto_collector", stop: func(context.Context) error {
			panic("boom during ceph auto collector stop")
		}}),
	}

	err := a.Shutdown(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "panic during stop")
}

// Shutdown stops pod-log shipping and waits for it, before the connections
// phase closes the API client it ships over: left running, it would nil-deref
// on the closed client every tick.
func TestAgent_Shutdown_stopsLogTail(t *testing.T) {
	a := &Agent{
		config:       minimalTestConfig(),
		logger:       testLogger(),
		errorHandler: testErrorHandler(t),
		orchestrator: lifecycle.NewOrchestrator(testLogger()),
	}
	shipping := make(chan context.Context, 1)
	require.NoError(t, a.logtailRun.Start(context.Background(), func(ctx context.Context) error {
		shipping <- ctx
		<-ctx.Done()
		return nil
	}))
	logCtx := <-shipping

	require.NoError(t, a.Shutdown(context.Background()))
	assert.ErrorIs(t, logCtx.Err(), context.Canceled)
	assert.False(t, a.logtailRun.Running(), "Shutdown waited for pod-log shipping to return")
}

// api_connectivity stays healthy on a Ready ClientConn even when neither stream
// is up. Functional readiness must wait for both channels; startup and liveness
// are independent of this dependency health.
func TestStreamHealthCheckerNotReadyWithoutAcceptedStreams(t *testing.T) {
	a := newTestAgent(t)
	h := streamHealthChecker{agent: a}.CheckHealth(context.Background())

	assert.Equal(t, "api_streams", streamHealthChecker{}.GetName())
	assert.Equal(t, health.HealthStatusUnhealthy, h.Status)
	assert.Contains(t, h.Message, "command_stream=false")
	assert.Contains(t, h.Message, "report_changes=false")
	assert.Equal(t, false, h.Details["command_stream"])
	assert.Equal(t, false, h.Details["report_changes"])
}
