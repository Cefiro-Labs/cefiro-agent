package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/typed/apiextensions/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
)

// Spec: agent-lifecycle.md criterion 3. The ordered shutdown runs the spec's
// phases in the spec's order, which stops every producer before its consumer
// and every user of the API connection before the connection. The scraper
// and the node-fs collector used to stop with the diagnostics, after the
// command stream they queue on. The ceph phase stops the Ceph group, which
// NewAgent fills in this start order, in reverse.
func TestShutdownPhaseOrderMatchesSpec(t *testing.T) {
	var names []string
	for _, phase := range (&Agent{}).shutdownPhases() {
		names = append(names, phase.Name)
	}
	require.Equal(t, []string{
		"service_start_tasks", "logtail", "connection_monitor",
		"telemetry_producers", "command_stream", "diagnostics", "ceph", "reporting", "connections",
	}, names)

	cfg, logger, restCfg, typed := newAgentTestInputs(t)
	a, err := newAgentWithDependencies(cfg, logger, &fakeTokenManager{}, restCfg, typed, defaultAgentDependencies())
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
	// telemetry_export is not a producer of the lane: it is the exporter the producers also offer to
	// (docs/specs/telemetry-export.md, criterion 35), stopped with them, before the connections close.
	require.Equal(t, []string{"scraper_manager", "kubelet_access", "telemetry_export", "nodefs_collector", "workload_perf_sampler"}, a.telemetryProducers.Components(),
		"the producers of the command stream's telemetry lane and the exporter, in start order")
	require.Equal(t, []string{
		"health_service", "diagnostic_server", "metrics_server",
		"operator_install_rbac_probe", "kubernetes_version_refresher", "mapper_refresh",
	}, a.orchestrator.Components(), "the diagnostics, in start order")
	require.Equal(t, []string{"ceph_conn_manager", "ceph_auto_collector", "ceph_change_listener"},
		a.cephStack.Components(), "the Ceph stack, in start order: the listener stops before the collector it reads, the connection manager last")
}

// recordingComponent records its start and its stop; its start can fail.
type recordingComponent struct {
	name     string
	startErr error
	record   func(string)
}

func (c *recordingComponent) Name() string { return c.name }
func (c *recordingComponent) Start(context.Context) error {
	c.record("start " + c.name)
	return c.startErr
}
func (c *recordingComponent) Stop(context.Context) error {
	c.record("stop " + c.name)
	return nil
}

// Spec: agent-lifecycle.md criterion 1. Components start in order: the Ceph
// stack, the diagnostics, then the telemetry producers. The first start that
// fails ends the start and the run (run_failed); it stops nothing itself, and
// the one ordered shutdown stops every component that started, once, in
// reverse order across the three groups. The failed component and those after
// it are never stopped.
func TestStartFailureStopsStartedInReverse(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(event string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, event)
	}
	group := func(names ...string) *lifecycle.Orchestrator {
		o := lifecycle.NewOrchestrator(testLogger())
		for _, name := range names {
			var startErr error
			if name == "failing" {
				startErr = errors.New("bind: address already in use")
			}
			o.Register(&recordingComponent{name: name, startErr: startErr, record: record})
		}
		return o
	}
	entryDeps := defaultMainDependencies()
	stubMainPipeline(t, entryDeps, nil)
	cfg, err := entryDeps.mainLoadConfig()
	require.NoError(t, err)
	cfg.TerminationLogPath = terminationLog(t)
	entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
		return &Agent{dependencies: cloneAgentDependencies(defaultAgentDependencies()), config: cfg, logger: testLogger(),
			errorHandler:       testErrorHandler(t),
			cephStack:          group("ceph"),
			orchestrator:       group("first", "second"),
			telemetryProducers: group("third", "failing", "never_started"),
		}, nil
	}
	entryDeps.mainRunAgent = func(a *Agent, ctx context.Context) error { return a.Run(ctx) }

	require.Equal(t, exitCodeFailure, runMainWithDependencies(entryDeps))
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{
		"start ceph", "start first", "start second", "start third", "start failing",
		"stop third", "stop second", "stop first", "stop ceph",
	}, events)
	message := readTerminationLog(t, cfg.TerminationLogPath)
	assert.True(t, strings.HasPrefix(message, "run_failed: failed to start components: bind: address already in use"), "%q", message)
}

// Spec: agent-lifecycle.md criterion 2. Shutdown cancels the service context
// before its first phase, so every service, start retry and orchestrated
// component is cancelled at once and the phases only join them. Here the
// first phase waits for a start task that ends only once a component of a
// later phase has seen its cancellation: were the cancellation left to that
// later phase, the first one would time out and the shutdown would fail.
func TestShutdownCancelsEveryServiceBeforeTheFirstPhase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		componentCtx := make(chan context.Context, 1)
		diagnostics := lifecycle.NewOrchestrator(testLogger())
		diagnostics.Register(lifecycle.NewFuncComponent("diagnostic", func(ctx context.Context) { componentCtx <- ctx }, func() {}))
		cfg := minimalTestConfig()
		cfg.ShutdownTimeout = 30 * time.Second
		a := &Agent{config: cfg, logger: testLogger(), errorHandler: testErrorHandler(t), orchestrator: diagnostics}
		serviceCtx := a.serviceContext()
		require.NoError(t, diagnostics.StartAll(serviceCtx))
		running := <-componentCtx

		_, finish, admitted := a.beginServiceStart()
		require.True(t, admitted)
		go func() {
			defer finish()
			<-running.Done()
		}()
		require.NoError(t, a.Shutdown(context.Background()))
	})
}

// goroutineStacks returns every live goroutine's stack, by goroutine ID.
func goroutineStacks() map[string]string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	stacks := map[string]string{}
	for _, stack := range strings.Split(string(buf), "\n\n") {
		if fields := strings.Fields(stack); len(fields) > 1 && fields[0] == "goroutine" {
			stacks[fields[1]] = stack
		}
	}
	return stacks
}

// Spec: agent-lifecycle.md criterion 6. Once Shutdown returned nil, no
// goroutine the agent started is left. The agent NewAgent builds connects to
// an API that accepts both streams, with the connection monitor, pod-log
// shipping and the node-fs collector on, reports its first scan, and is shut
// down; every goroutine that did not exist before it was built has ended
// (the API's end of the connection included, once the agent closed it).
func TestNoAgentGoroutineSurvivesShutdown(t *testing.T) {
	api := &shutdownAPI{ready: make(chan struct{})}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, api)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	cfg, logger, restCfg, typed := newAgentTestInputs(t)
	cfg.ShutdownTimeout = 10 * time.Second
	cfg.ConnectionMonitor = config.ConnectionMonitorConfig{Enabled: true, HealthCheckInterval: time.Second, FailureThreshold: 3, RebootCooldownPeriod: 5 * time.Minute}
	cfg.Logs = config.LogsConfig{Enabled: true, PollInterval: time.Second, MaxBatchBytes: 1 << 20, StartupLookback: time.Minute}
	deps := cloneAgentDependencies(defaultAgentDependencies())
	cfg.API.GRPC.TLSEnabled = false
	deps.apiDialOptions = []grpc.DialOption{grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() })}
	// The Kubernetes API is the fixture's: no request leaves the process.
	// Without a metadata client the fixture's resource manager also serves
	// the metadata-only listings from its own objects.
	deps.agentNewResourceManager = func(dynamic.Interface, kubernetes.Interface, apiextensionsv1.ApiextensionsV1Interface, kube.RESTMappingFunc, *slog.Logger) (*kube.ResourceManager, error) {
		return newFakeResourceManagerForCeph(t).(*kube.ResourceManager), nil
	}
	deps.agentNewMetadataClient = func(*rest.Config) (metadata.Interface, error) { return nil, nil }

	before := goroutineStacks()
	a, err := newAgentWithDependencies(cfg, logger, &fakeTokenManager{}, restCfg, typed, deps)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran := make(chan error, 1)
	go func() { ran <- a.Run(ctx) }()
	select {
	case <-api.ready:
	case <-time.After(30 * time.Second):
		t.Fatal("the report stream never came up")
	}
	cancel()
	require.ErrorIs(t, <-ran, context.Canceled)
	require.NoError(t, a.Shutdown(context.Background()), "the ordered shutdown completed")

	var leaked []string
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		leaked = leaked[:0]
		for id, stack := range goroutineStacks() {
			if _, existed := before[id]; !existed && !strings.Contains(stack, "TestNoAgentGoroutineSurvivesShutdown") {
				leaked = append(leaked, stack)
			}
		}
		if len(leaked) == 0 || time.Now().After(deadline) {
			break
		}
	}
	slices.Sort(leaked)
	require.Empty(t, leaked, "goroutines left after Shutdown:\n\n%s", strings.Join(leaked, "\n\n"))
}
