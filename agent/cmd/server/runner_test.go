package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/grpcutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/commandstream"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/connection"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/reporting"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// refusingCommandStream is the agent's AgentCommand client with a command
// stream that never opens: its first open fails before reaching the API.
type refusingCommandStream struct{ v1.AgentCommandClient }

func (refusingCommandStream) CommandStream(context.Context, ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	return nil, status.Error(codes.Unavailable, "command stream unavailable")
}

// reportOpeningAPI serves the report stream as shutdownAPI does and records
// when the first one arrived.
type reportOpeningAPI struct {
	shutdownAPI
	reported chan time.Time
	once     sync.Once
}

func (r *reportOpeningAPI) ReportChanges(stream v1.AgentCommand_ReportChangesServer) error {
	r.once.Do(func() { r.reported <- time.Now() })
	return r.shutdownAPI.ReportChanges(stream)
}

// Spec: docs/specs/agent-connection.md, criterion 54 and Lifecycle step 5.
// ReportChanges starts as soon as the command stream's start returned, even
// when its first open failed: the command stream's reconnector retries it,
// and nothing waits for it. The agent used to wait up to 30 s for the command
// stream to run before it started reporting.
func TestReportChangesStartsWithoutCommandStreamWait(t *testing.T) {
	api := &reportOpeningAPI{shutdownAPI: shutdownAPI{ready: make(chan struct{})}, reported: make(chan time.Time, 1)}
	a := newTestAgent(t, withInMemoryAPI(serveAPI(t, api)),
		withDependencies(func(deps *agentDependencies) {
			deps.agentNewCommandClient = func(cc grpc.ClientConnInterface) v1.AgentCommandClient {
				return refusingCommandStream{v1.NewAgentCommandClient(cc)}
			}
		}))
	connect(t, a)

	started := time.Now()
	go a.startStreams()
	select {
	case at := <-api.reported:
		require.Less(t, at.Sub(started), 5*time.Second)
	case <-time.After(10 * time.Second):
		t.Fatal("ReportChanges did not open within 10 s: it waited for the command stream to run")
	}
	require.Equal(t, codes.Unavailable, status.Code(a.commandStreamService.LastDownErr()), "the command stream's first open failed")
}

// Spec: docs/specs/agent-connection.md, Lifecycle step 4. NewAgent builds the
// API connection, without connecting it, and every service on it: the
// command stream, the report stream with its discoverer, and pod-log
// shipping, each with every dependency in its constructor. Once the
// connection is Ready, starting them is all Run does: no setter, no
// accessor, no service built after the dial. They used to be built (the
// report stream and pod-log shipping) or completed (the command stream's
// client) after the first dial, through setters and a mutex-guarded accessor.
func TestNewAgentBuildsServicesWithoutSetters(t *testing.T) {
	for _, setter := range []struct {
		value any
		name  string
	}{
		{&commandstream.Service{}, "SetClient"},
		{&reporting.Service{}, "SetConnectionMonitor"},
		{&reporting.Service{}, "SetRadosResync"},
		// The connection monitor's health check is the one writer of its
		// stream states (agent-connection criterion 17): nothing pushes them.
		{&commandstream.Service{}, "SetDisconnectionCallback"},
		{&commandstream.Service{}, "SetReconnectionCallback"},
		{&connection.ConnectionMonitor{}, "UpdateCommandStreamState"},
		{&connection.ConnectionMonitor{}, "UpdateReportChangesState"},
	} {
		_, found := reflect.TypeOf(setter.value).MethodByName(setter.name)
		require.False(t, found, "%T still has %s", setter.value, setter.name)
	}

	api := &shutdownAPI{ready: make(chan struct{})}
	a := newTestAgent(t, withInMemoryAPI(serveAPI(t, api)), withConfig(func(cfg *config.Config) {
		cfg.ConnectionMonitor.Enabled = true
		cfg.Logs = config.LogsConfig{Enabled: true, PollInterval: time.Hour, MaxBatchBytes: 1 << 20, StartupLookback: time.Minute}
	}))
	require.NotNil(t, a.commandStreamService)
	require.NotNil(t, a.eventReportingService)
	require.NotNil(t, a.logtailService)
	require.NotNil(t, a.apiClient.Conn(), "the API connection is built")
	require.False(t, a.apiClient.IsConnected(), "and not connected before Run dials")

	connect(t, a)
	a.startStreams()
	a.startLogTail()
	select {
	case <-api.ready:
	case <-time.After(10 * time.Second):
		t.Fatal("the report stream never came up")
	}
	require.True(t, a.logtailRun.Running())
	require.Eventually(t, a.commandStreamService.IsHealthy, 10*time.Second, 10*time.Millisecond, "the command stream never came up")
}

// A cancelled context ends the transport supervision before its first probe.
func TestWaitForConnectionLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := cloneAgentDependencies(defaultAgentDependencies())
		var probes atomic.Int32
		deps.connectionLossGetState = func(*grpc.ClientConn) connectivity.State {
			probes.Add(1)
			return connectivity.TransientFailure
		}
		a := &Agent{dependencies: deps, config: minimalTestConfig(), logger: testLogger()}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		start := time.Now()
		a.waitForConnectionLoss(ctx, nil)
		assert.Zero(t, time.Since(start))
		assert.Zero(t, probes.Load())
	})
}

func TestAgent_Run_ContextCancelled(t *testing.T) {
	a := newTestAgent(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := a.Run(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

// Spec: agent-lifecycle.md criterion 1. A Ceph service that fails to start
// fails the run (run_failed) before the API dial: the Ceph stack is the first
// component group Run starts. Here the auto-collector was stopped before, so
// its start is refused.
func TestAgent_Run_StartCephServicesError(t *testing.T) {
	dialled := false
	a := newTestAgent(t, withDependencies(func(deps *agentDependencies) {
		deps.runAPIConnect = func(*Agent, context.Context) error {
			dialled = true
			return nil
		}
	}))
	// Its own Ceph stack, whose auto-collector was stopped first.
	rm := newFakeResourceManagerForCeph(t)
	mgr := ceph.NewCephConnManager(rm, testLogger())
	collector := buildTestAutoCollectorFromRM(t, rm)
	require.NoError(t, collector.Stop(context.Background()))
	a.cephStack = newCephStack(testLogger(), mgr, collector, func(context.Context, <-chan ceph.CephResourceChange) {})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := a.Run(ctx)
	require.ErrorContains(t, err, "failed to start components")
	require.ErrorContains(t, err, "cannot be restarted")
	require.False(t, dialled, "the Ceph stack starts before the API dial")
	// The ordered shutdown stops the manager that started.
	require.NoError(t, a.Shutdown(context.Background()))
}

// certificateDialFailure is what saas.Client.WaitForReady returns when the agent
// does not trust the API's certificate. The dial carries no per-RPC
// credentials and only waits for the channel to be Ready, so a certificate or
// a TLS alert is the only permanent failure it reports; a gRPC
// PermissionDenied cannot come out of it.
func certificateDialFailure() error {
	return fmt.Errorf("failed to connect to gRPC platform: %w", &grpcutil.NotReadyError{
		Cause:               context.DeadlineExceeded,
		LastConnectionError: `connection error: desc = "transport: authentication handshake failed: tls: failed to verify certificate: x509: certificate signed by unknown authority"`,
	})
}

// Spec: agent-self-termination.md criterion 5 (api_dial_permanent);
// agent-connection.md criterion 15. A dial that fails on the API's
// certificate ends Run with the permanent dial error, after the ordered
// shutdown.
func TestAgent_Run_NonRecoverableError(t *testing.T) {
	a := newTestAgent(t, withDependencies(func(deps *agentDependencies) {
		deps.runAPIConnect = func(*Agent, context.Context) error { return certificateDialFailure() }
	}))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := a.Run(ctx)
	require.ErrorIs(t, err, errAPIDialPermanent)
	assert.Contains(t, err.Error(), "x509: certificate signed by unknown authority")
}

// Spec: docs/specs/agent-connection.md criterion 15. A transient dial failure
// retries without a restart: under fake time the loop keeps dialling, paced by
// the reconnect backoff, for as long as the context lives, and Run returns only
// when the context ends. The test it replaces only waited for a real deadline,
// so a loop that stopped dialling after one failure and blocked passed it.
func TestTransientConnectFailureKeepsRetrying(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := cloneAgentDependencies(defaultAgentDependencies())
		var attempts atomic.Int32
		deps.runAPIConnect = func(*Agent, context.Context) error {
			attempts.Add(1)
			return status.Error(codes.Unavailable, "down")
		}
		cfg := minimalTestConfig()
		cfg.ReconnectDelay = time.Second
		cfg.MaxReconnectDelay = 4 * time.Second
		cfg.RetryBackoffMultiplier = 2
		// Fake time and a real agent's network listeners do not mix: the
		// three component groups Run starts are empty here.
		a := &Agent{dependencies: deps, config: cfg,
			logger:             testLogger(),
			errorHandler:       testErrorHandler(t),
			metricsCollector:   testMetricsCollector(t),
			cephStack:          lifecycle.NewOrchestrator(testLogger()),
			orchestrator:       lifecycle.NewOrchestrator(testLogger()),
			telemetryProducers: lifecycle.NewOrchestrator(testLogger()),
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()

		// Every wait is at most max_reconnect_delay (4s), so each minute of
		// fake time holds at least 15 more dials.
		previous := int32(0)
		for minute := 1; minute <= 10; minute++ {
			time.Sleep(time.Minute)
			synctest.Wait()
			select {
			case err := <-done:
				t.Fatalf("Run returned after %d minutes of transient failures: %v", minute, err)
			default:
			}
			now := attempts.Load()
			require.GreaterOrEqual(t, now-previous, int32(15), "minute %d: dials stopped", minute)
			previous = now
		}

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestAgent_Run_OrchestratorStartFailure(t *testing.T) {
	// The diagnostics' metrics server cannot bind.
	a := newTestAgent(t, withConfig(func(cfg *config.Config) { cfg.MetricsAddress = ":-1" }))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := a.Run(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to start components")
}

// Each subtest runs in a synctest bubble: the poll ticker and the context
// deadline use fake time, so how many polls fit before the deadline no longer
// depends on scheduler load (-race on a busy runner used to stretch them).
func TestWaitForConnectionLoss_ControlledStates(t *testing.T) {
	deps := defaultAgentDependencies()
	deps.connectionLossPollInterval = 5 * time.Millisecond

	conn, err := grpc.NewClient("passthrough:///loss-test", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	t.Run("first transient failure nudges connect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			deps := cloneAgentDependencies(deps)

			calls := 0
			deps.connectionLossGetState = func(*grpc.ClientConn) connectivity.State {
				calls++
				if calls == 1 {
					return connectivity.TransientFailure
				}
				return connectivity.Ready
			}
			nudged := false
			deps.connectionLossNudgeConnect = func(*grpc.ClientConn) { nudged = true }

			cfg := minimalTestConfig()
			cfg.ConnectionGracePeriod = time.Second
			a := &Agent{dependencies: deps, config: cfg, logger: testLogger()}
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
			defer cancel()
			a.waitForConnectionLoss(ctx, conn)
			assert.True(t, nudged)
			assert.GreaterOrEqual(t, calls, 1)
		})
	})

	// A permanently IDLE conn is what both-streams-dead looks like to grpc-go
	// (pick-first parks the conn between backoff cycles with no pending RPC).
	// Treating IDLE as recovery reset the grace on every poll, so the redial
	// branch was unreachable and the agent sat there forever.
	t.Run("persistent idle waits for cancellation beyond grace", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			deps := cloneAgentDependencies(deps)
			deps.connectionLossGetState = func(*grpc.ClientConn) connectivity.State {
				return connectivity.Idle
			}
			nudged := false
			deps.connectionLossNudgeConnect = func(*grpc.ClientConn) { nudged = true }

			cfg := minimalTestConfig()
			cfg.ConnectionGracePeriod = 1 * time.Millisecond
			a := &Agent{dependencies: deps, config: cfg, logger: testLogger()}
			// Remote outages must not end the session when grace expires.
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			done := make(chan struct{})
			go func() {
				a.waitForConnectionLoss(ctx, conn)
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("waitForConnectionLoss never returned on a persistently idle connection")
			}
			assert.Nil(t, a.requestedExit(), "an idle channel is no TLS failure: no exit is requested")
			assert.True(t, nudged, "idle connection must be nudged to reconnect")
			assert.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		})
	})

	t.Run("grace exceeded keeps services until cancellation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			deps := cloneAgentDependencies(deps)
			deps.connectionLossGetState = func(*grpc.ClientConn) connectivity.State {
				return connectivity.Connecting
			}
			deps.connectionLossNudgeConnect = func(*grpc.ClientConn) {}

			cfg := minimalTestConfig()
			cfg.ConnectionGracePeriod = 1 * time.Millisecond
			a := &Agent{dependencies: deps, config: cfg, logger: testLogger()}
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()

			done := make(chan struct{})
			go func() {
				a.waitForConnectionLoss(ctx, conn)
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("waitForConnectionLoss did not return after grace exceeded")
			}
			assert.Nil(t, a.requestedExit(), "a channel still connecting past the grace period requests no exit")
			assert.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		})
	})

	t.Run("recovery clears failingSince", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			deps := cloneAgentDependencies(deps)

			calls := 0
			deps.connectionLossGetState = func(*grpc.ClientConn) connectivity.State {
				calls++
				switch calls {
				case 1:
					return connectivity.TransientFailure
				case 2:
					return connectivity.Idle
				default:
					return connectivity.Ready
				}
			}
			deps.connectionLossNudgeConnect = func(*grpc.ClientConn) {}

			cfg := minimalTestConfig()
			cfg.ConnectionGracePeriod = time.Second
			a := &Agent{dependencies: deps, config: cfg, logger: testLogger()}
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
			defer cancel()
			a.waitForConnectionLoss(ctx, conn)
			assert.GreaterOrEqual(t, calls, 2)
		})
	})
}

// Spec: agent-self-termination.md, the invariant "the ordered shutdown runs
// at most once per process": only runMain runs it. However the run ends (a
// signal during the start, an exit the agent requests, a dial that cannot
// succeed), Run returns without stopping anything, and the one ordered
// shutdown that follows stops what started and reports its incomplete stop.
// Run used to shut down itself on a signal or a permanent dial failure, and
// runMain then read that result back.
func TestRunReturnsWithoutShuttingDown(t *testing.T) {
	for _, tc := range []struct {
		name  string
		dial  func(*Agent, context.Context) error
		start func(a *Agent, signal context.CancelFunc)
		want  error
	}{
		{"signal", nil, func(_ *Agent, signal context.CancelFunc) { signal() }, context.Canceled},
		{"requested exit", nil, func(a *Agent, _ context.CancelFunc) {
			a.requestOrderedRestart(exitAPIShutdownNotification, "rolling update")
		}, context.Canceled},
		{"permanent dial failure", func(*Agent, context.Context) error { return certificateDialFailure() },
			func(*Agent, context.CancelFunc) {}, errAPIDialPermanent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, signal := context.WithCancel(context.Background())
			defer signal()
			var stops atomic.Int32
			a := newTestAgent(t, withDependencies(func(deps *agentDependencies) {
				if tc.dial != nil {
					deps.runAPIConnect = tc.dial
				}
			}))
			a.cephStack = startableGroup(&stubComponent{name: "failing_stop",
				start: func(context.Context) error { tc.start(a, signal); return nil },
				stop:  func(context.Context) error { stops.Add(1); return errors.New("shutdown fail") },
			})

			ran := make(chan error, 1)
			go func() { ran <- a.Run(ctx) }()
			select {
			case err := <-ran:
				require.ErrorIs(t, err, tc.want)
			case <-time.After(10 * time.Second):
				t.Fatal("the run did not end")
			}
			require.Zero(t, stops.Load(), "Run stopped a component")
			a.shutdownMu.Lock()
			shuttingDown := a.shuttingDown
			a.shutdownMu.Unlock()
			require.False(t, shuttingDown, "Run began the ordered shutdown")

			require.ErrorContains(t, a.Shutdown(context.Background()), "shutdown fail")
			require.EqualValues(t, 1, stops.Load(), "the ordered shutdown stops what started, once")
		})
	}
}

// Spec: agent-self-termination.md criterion 3. An exit requested, or a
// Shutdown begun, before Run has already ended the run: Run starts nothing
// and returns context.Canceled at once. The service context used to be
// derived from Run's caller when Run began, and only a check of the shutdown
// flag cancelled it; an exit requested earlier let Run start every component
// on a cancelled context.
func TestRunEndedBeforeItBeganStartsNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(t *testing.T, a *Agent)
	}{
		{"exit requested", func(_ *testing.T, a *Agent) {
			a.requestFailureExit(exitCredentialsRejected, "401 invalid_client")
			<-a.serviceContext().Done()
		}},
		{"shutdown begun", func(t *testing.T, a *Agent) {
			require.NoError(t, a.Shutdown(context.Background()))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var starts atomic.Int32
			a := newTestAgent(t)
			a.cephStack = startableGroup(&stubComponent{name: "never_started",
				start: func(context.Context) error { starts.Add(1); return nil }})
			tc.end(t, a)

			ran := make(chan error, 1)
			go func() { ran <- a.Run(context.Background()) }()
			select {
			case err := <-ran:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(10 * time.Second):
				t.Fatal("Run did not return for a run that already ended")
			}
			require.Zero(t, starts.Load(), "Run started a component")
		})
	}
}

func TestAgent_Run_remainingBranches(t *testing.T) {
	deps := defaultAgentDependencies()
	deps.waitForConnectionLossFn = func(*Agent, context.Context, *grpc.ClientConn) {}

	// Run's redial loop steps its wait: each dial after a transient failure
	// waits the jittered step, (3/4, 1] of it, and the step doubles up to
	// max_reconnect_delay.
	t.Run("backoff timer increases delay", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			deps := cloneAgentDependencies(deps)
			var mu sync.Mutex
			var dials []time.Time
			deps.runAPIConnect = func(*Agent, context.Context) error {
				mu.Lock()
				dials = append(dials, time.Now())
				mu.Unlock()
				return status.Error(codes.Unavailable, "down")
			}

			cfg := minimalTestConfig()
			cfg.ReconnectDelay = 8 * time.Second
			cfg.MaxReconnectDelay = 12 * time.Second
			cfg.RetryBackoffMultiplier = 2.0
			// Fake time: the three component groups Run starts are empty.
			a := &Agent{dependencies: deps, config: cfg,
				logger:             testLogger(),
				errorHandler:       testErrorHandler(t),
				metricsCollector:   testMetricsCollector(t),
				cephStack:          lifecycle.NewOrchestrator(testLogger()),
				orchestrator:       lifecycle.NewOrchestrator(testLogger()),
				telemetryProducers: lifecycle.NewOrchestrator(testLogger()),
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- a.Run(ctx) }()
			time.Sleep(30 * time.Second)
			synctest.Wait()
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)

			mu.Lock()
			defer mu.Unlock()
			require.GreaterOrEqual(t, len(dials), 3)
			first, second := dials[1].Sub(dials[0]), dials[2].Sub(dials[1])
			assert.True(t, first > 6*time.Second && first <= 8*time.Second, "first wait %v, want in (6s, 8s]", first)
			assert.True(t, second > 9*time.Second && second <= 12*time.Second, "second wait %v, want in (9s, 12s]: the step doubled to the 12s cap", second)
		})
	})

	// A connection monitor that fails to start is logged and the session
	// goes on: Run ends only with its context.
	t.Run("connection monitor start failure continues", func(t *testing.T) {
		deps := cloneAgentDependencies(deps)
		monitorStart := make(chan struct{})
		deps.connectionMonitorStartFn = func(*Agent, context.Context) error {
			close(monitorStart)
			return errors.New("start fail")
		}

		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		grpcServer := grpc.NewServer()
		go func() { _ = grpcServer.Serve(lis) }()
		t.Cleanup(func() { grpcServer.Stop(); _ = lis.Close() })

		port := lis.Addr().(*net.TCPAddr).Port
		a := newTestAgent(t, withDependencies(func(d *agentDependencies) {
			d.connectionMonitorStartFn, d.waitForConnectionLossFn, d.runAPIConnect = deps.connectionMonitorStartFn, deps.waitForConnectionLossFn, deps.runAPIConnect
		}), withConfig(func(cfg *config.Config) {
			cfg.API.Host = "127.0.0.1"
			cfg.API.GRPC.Port = port
			cfg.API.GRPC.TLSEnabled = false
			cfg.ConnectionTimeout = 2 * time.Second
			cfg.ConnectionMonitor.Enabled = true
		}))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()
		t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
		select {
		case <-monitorStart:
		case err := <-done:
			t.Fatalf("Run returned before starting the connection monitor: %v", err)
		case <-time.After(10 * time.Second):
			t.Fatal("the session never started the connection monitor")
		}
		cancel()
		require.ErrorIs(t, <-done, context.Canceled, "the failed monitor start did not end the session")
	})

	t.Run("connection monitor start success and reboot callback", func(t *testing.T) {
		deps := cloneAgentDependencies(deps)
		deps.waitForConnectionLossFn = defaultAgentDependencies().waitForConnectionLossFn
		connected := make(chan struct{}, 1)
		connect := deps.runAPIConnect
		deps.runAPIConnect = func(a *Agent, ctx context.Context) error {
			err := connect(a, ctx)
			if err == nil {
				select {
				case connected <- struct{}{}:
				default:
				}
			}
			return err
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		grpcServer := grpc.NewServer()
		go func() { _ = grpcServer.Serve(lis) }()
		t.Cleanup(func() { grpcServer.Stop(); _ = lis.Close() })

		port := lis.Addr().(*net.TCPAddr).Port
		a := newTestAgent(t, withDependencies(func(d *agentDependencies) {
			d.connectionMonitorStartFn, d.waitForConnectionLossFn, d.runAPIConnect = deps.connectionMonitorStartFn, deps.waitForConnectionLossFn, deps.runAPIConnect
		}), withConfig(func(cfg *config.Config) {
			cfg.API.Host = "127.0.0.1"
			cfg.API.GRPC.Port = port
			cfg.API.GRPC.TLSEnabled = false
			cfg.ConnectionTimeout = 2 * time.Second
			cfg.ConnectionMonitor.Enabled = true
			cfg.ConnectionMonitor.HealthCheckInterval = 10 * time.Millisecond
			cfg.ConnectionMonitor.FailureThreshold = 1
			cfg.ConnectionMonitor.RebootCooldownPeriod = time.Nanosecond
		}))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()
		t.Cleanup(func() { _ = a.Shutdown(context.Background()) })

		// The monitor can close the connection between two polling ticks. Observe
		// successful dial as an event, independent of how quickly shutdown runs.
		select {
		case <-connected:
		case <-time.After(3 * time.Second):
			t.Fatal("API connection was never established")
		}

		// A peer without these RPCs is an external compatibility failure. Keep
		// retrying without restarting the process, even past the monitor gates.
		require.Eventually(t, func() bool {
			return a.commandStreamService.LastDownErr() != nil && a.eventReportingService.LastDownErr() != nil
		}, 3*time.Second, 10*time.Millisecond)
		select {
		case err := <-done:
			t.Fatalf("external rejection restarted the agent: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		cancel()
		select {
		case err := <-done:
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not stop on cancellation")
		}
	})

}

// startLogTail starts the pod-log shipping NewAgent built, once, and nothing
// with logs.enabled off; once the shutdown began it starts nothing.
func TestStartLogTail_paths(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		a := newTestAgent(t, withConfig(func(cfg *config.Config) { cfg.Logs.Enabled = false }))
		require.Nil(t, a.logtailService, "nothing to ship with logs.enabled off")
		a.startLogTail()
		assert.False(t, a.logtailRun.Running())
	})

	logsOn := withConfig(func(cfg *config.Config) {
		cfg.Logs = config.LogsConfig{Enabled: true, PollInterval: time.Hour, MaxBatchBytes: 1 << 20, StartupLookback: time.Minute}
	})
	t.Run("starts once", func(t *testing.T) {
		a := newTestAgent(t, logsOn)
		require.NotNil(t, a.logtailService, "NewAgent builds it")
		a.startLogTail()
		require.True(t, a.logtailRun.Running())
		a.startLogTail() // refused: the runner holds the first run
		require.True(t, a.logtailRun.Running())
		require.NoError(t, a.Shutdown(context.Background()))
		assert.False(t, a.logtailRun.Running())
	})

	t.Run("shutdown wins", func(t *testing.T) {
		a := newTestAgent(t, logsOn)
		require.NoError(t, a.Shutdown(context.Background()))
		a.startLogTail()
		assert.False(t, a.logtailRun.Running())
	})
}
