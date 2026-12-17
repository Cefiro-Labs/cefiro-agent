package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// terminationLog creates the file the kubelet would create and returns its path.
func terminationLog(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "termination-log")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	return path
}

func readTerminationLog(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(data)
}

// stuckComponent ignores its stop context until released.
type stuckComponent struct {
	stops   atomic.Int32
	release chan struct{}
}

func (*stuckComponent) Name() string                { return "stuck" }
func (*stuckComponent) Start(context.Context) error { return nil }
func (c *stuckComponent) Stop(context.Context) error {
	c.stops.Add(1)
	<-c.release
	return nil
}

// Spec: docs/specs/agent-connection.md criterion 20 and
// docs/specs/agent-self-termination.md. When a stop phase does not finish,
// the signal's ordered shutdown runs once, within shutdown_timeout (the pod's
// grace period is shutdown_timeout + 10s), and the process exits 1 naming
// the incomplete shutdown. main used to treat the incomplete stop as a run
// failure and call Shutdown again on its "emergency" path.
func TestSignalShutdownTimeoutRunsShutdownOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entryDeps := defaultMainDependencies()
		stubMainPipeline(t, entryDeps, nil)
		cfg, err := entryDeps.mainLoadConfig()
		require.NoError(t, err)
		cfg.ShutdownTimeout = 30 * time.Second
		cfg.TerminationLogPath = terminationLog(t)
		signalled, sendSignal := context.WithCancel(context.Background())
		entryDeps.mainNotifyContext = func(context.Context, ...os.Signal) (context.Context, context.CancelFunc) {
			return signalled, sendSignal
		}
		stuck := &stuckComponent{release: make(chan struct{})}
		deps := cloneAgentDependencies(defaultAgentDependencies())
		deps.runAPIConnect = func(_ *Agent, ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}
		entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
			orch := lifecycle.NewOrchestrator(testLogger())
			orch.Register(stuck)
			// Fake time: the other component groups Run starts are empty.
			return &Agent{dependencies: deps, config: cfg, logger: testLogger(), errorHandler: testErrorHandler(t),
				cephStack: lifecycle.NewOrchestrator(testLogger()), orchestrator: orch, telemetryProducers: lifecycle.NewOrchestrator(testLogger())}, nil
		}
		entryDeps.mainRunAgent = func(a *Agent, ctx context.Context) error { return a.Run(ctx) }

		var signalAt time.Time
		go func() {
			time.Sleep(time.Second)
			signalAt = time.Now()
			sendSignal()
		}()
		code := runMainWithDependencies(entryDeps)
		elapsed := time.Since(signalAt)
		close(stuck.release)

		assert.Equal(t, exitCodeFailure, code)
		assert.EqualValues(t, 1, stuck.stops.Load(), "the ordered shutdown ran once")
		assert.LessOrEqual(t, elapsed, cfg.ShutdownTimeout, "one shutdown budget, never two")
		assert.True(t, strings.HasPrefix(readTerminationLog(t, cfg.TerminationLogPath), "shutdown_incomplete: after signal: "),
			readTerminationLog(t, cfg.TerminationLogPath))
	})
}

// signalDuringStart is a component whose Start is interrupted by a signal,
// like the kubelet client blocked in its first token request: it sends the
// signal and returns once the run context ends.
type signalDuringStart struct{ signal context.CancelFunc }

func (signalDuringStart) Name() string { return "signal_during_start" }
func (c signalDuringStart) Start(ctx context.Context) error {
	c.signal()
	<-ctx.Done()
	return ctx.Err()
}
func (signalDuringStart) Stop(context.Context) error { return nil }

// Spec: agent-self-termination.md criterion 1; agent-connection.md criterion
// 20. A SIGTERM while the components start ends like any other: the start
// that fails stops nothing itself, and the one ordered shutdown waits for
// every started component to stop. StartAll used to roll back with the
// cancelled run context; each started component's stop returned "still
// stopping: context canceled" at once, the orchestrator kept that result,
// and the ordered shutdown replayed it in microseconds: exit 1 with
// shutdown_incomplete while the stops still ran.
func TestSignalDuringStartJoinsStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entryDeps := defaultMainDependencies()
		stubMainPipeline(t, entryDeps, nil)
		cfg, err := entryDeps.mainLoadConfig()
		require.NoError(t, err)
		cfg.ShutdownTimeout = 30 * time.Second
		cfg.TerminationLogPath = terminationLog(t)
		signalled, sendSignal := context.WithCancel(context.Background())
		entryDeps.mainNotifyContext = func(context.Context, ...os.Signal) (context.Context, context.CancelFunc) {
			return signalled, sendSignal
		}
		var stopped atomic.Bool
		entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
			orch := lifecycle.NewOrchestrator(testLogger())
			orch.Register(lifecycle.NewFuncComponent("slow_stop", func(context.Context) {}, func() {
				time.Sleep(5 * time.Second)
				stopped.Store(true)
			}))
			orch.Register(signalDuringStart{signal: sendSignal})
			// Fake time: the other component groups Run starts are empty.
			return &Agent{dependencies: cloneAgentDependencies(defaultAgentDependencies()), config: cfg, logger: testLogger(),
				errorHandler: testErrorHandler(t), cephStack: lifecycle.NewOrchestrator(testLogger()), orchestrator: orch,
				telemetryProducers: lifecycle.NewOrchestrator(testLogger())}, nil
		}
		entryDeps.mainRunAgent = func(a *Agent, ctx context.Context) error { return a.Run(ctx) }

		code := runMainWithDependencies(entryDeps)
		assert.True(t, stopped.Load(), "the ordered shutdown returned before the started component stopped")
		assert.Equal(t, exitCodeOK, code)
		assert.Equal(t, "signal: ordered shutdown completed", readTerminationLog(t, cfg.TerminationLogPath))
		time.Sleep(time.Minute) // A stop the shutdown failed to wait for ends inside the bubble.
	})
}

// Spec: agent-self-termination.md. A SIGTERM whose ordered shutdown finishes
// exits 0 and says so in the termination message.
func TestSignalExitsZeroWithItsReason(t *testing.T) {
	entryDeps := defaultMainDependencies()
	stubMainPipeline(t, entryDeps, context.Canceled)
	cfg, err := entryDeps.mainLoadConfig()
	require.NoError(t, err)
	cfg.TerminationLogPath = terminationLog(t)
	assert.Equal(t, exitCodeOK, runMainWithDependencies(entryDeps))
	assert.Equal(t, "signal: ordered shutdown completed", readTerminationLog(t, cfg.TerminationLogPath))
}

// Spec: agent-self-termination.md. Ordered restarts the agent decides exit 3
// with their reason, never 0 like a SIGTERM; a failure exit wins over a
// pending restart.
func TestOrderedRestartsExitThreeWithTheirReason(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trigger func(*Agent)
		code    int
		message string
	}{
		{"connection monitor reboot", func(a *Agent) { a.onConnectionMonitorReboot("command stream down 5m") }, exitCodeRestart, "connection_monitor_reboot: command stream down 5m"},
		{"API shutdown notification", func(a *Agent) { a.onAPIShutdownNotification("server shutting down") }, exitCodeRestart, "api_shutdown_notification: server shutting down"},
		{"credentials rejected", func(a *Agent) { a.requestFailureExit(exitCredentialsRejected, "401 invalid_client") }, exitCodeFailure, "credentials_rejected: 401 invalid_client"},
		{"failure after restart", func(a *Agent) {
			a.onAPIShutdownNotification("server shutting down")
			a.requestFailureExit(exitAPITLSFailure, "x509: certificate signed by unknown authority")
		}, exitCodeFailure, "api_tls_failure: x509: certificate signed by unknown authority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entryDeps := defaultMainDependencies()
			stubMainPipeline(t, entryDeps, nil)
			cfg, err := entryDeps.mainLoadConfig()
			require.NoError(t, err)
			cfg.TerminationLogPath = terminationLog(t)
			entryDeps.mainRunAgent = func(a *Agent, ctx context.Context) error {
				tc.trigger(a)
				return runUntilEnded(a, ctx)
			}
			assert.Equal(t, tc.code, runMainWithDependencies(entryDeps))
			assert.Equal(t, tc.message, readTerminationLog(t, cfg.TerminationLogPath))
		})
	}
}

// Spec: agent-self-termination.md, the invariant "every exit after
// configuration logs exactly one exit_reason record". A request is logged
// with requested_exit_reason, a request that loses precedence says so, and
// only the outcome the process exits with carries exit_reason: a log query
// on it never matches a request that did not decide the exit. requestExit
// used to log exit_reason for every request, so a restart that a failure
// then replaced was found under the wrong reason.
func TestExactlyOneExitReasonRecord(t *testing.T) {
	for _, tc := range []struct {
		name      string
		trigger   func(*Agent)
		reason    exitReason
		requested []string
	}{
		{"signal", nil, exitSignal, nil},
		{"ordered restart", func(a *Agent) { a.onAPIShutdownNotification("rolling update") },
			exitAPIShutdownNotification, []string{"api_shutdown_notification"}},
		{"failure after a restart", func(a *Agent) {
			a.onConnectionMonitorReboot("command stream down 5m")
			a.requestFailureExit(exitAPITLSFailure, "x509: certificate signed by unknown authority")
		}, exitAPITLSFailure, []string{"connection_monitor_reboot", "api_tls_failure"}},
		{"restart after a failure", func(a *Agent) {
			a.requestFailureExit(exitCredentialsRejected, "401 invalid_client")
			a.onAPIShutdownNotification("rolling update")
		}, exitCredentialsRejected, []string{"credentials_rejected", "api_shutdown_notification"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entryDeps := defaultMainDependencies()
			stubMainPipeline(t, entryDeps, context.Canceled)
			cfg, err := entryDeps.mainLoadConfig()
			require.NoError(t, err)
			logs := captureMainLogs(t, entryDeps)
			// The agent logs through the logger main built, as NewAgent does.
			entryDeps.mainNewAgent = func(_ *config.Config, sl *slog.Logger, _ auth.TokenManagerInterface, _ *rest.Config, _ kubernetes.Interface) (*Agent, error) {
				return &Agent{config: cfg, logger: sl, errorHandler: testErrorHandler(t), orchestrator: lifecycle.NewOrchestrator(sl)}, nil
			}
			if tc.trigger != nil {
				entryDeps.mainRunAgent = func(a *Agent, ctx context.Context) error {
					tc.trigger(a)
					return runUntilEnded(a, ctx)
				}
			}

			runMainWithDependencies(entryDeps)
			assert.Equal(t, []string{string(tc.reason)}, logs.values(t, "exit_reason"))
			assert.Equal(t, tc.requested, logs.values(t, "requested_exit_reason"))
		})
	}
}

// Spec: agent-self-termination.md. The exit precedence: a requested failure,
// a run failure, an incomplete shutdown, a requested restart, a signal.
func TestExitClassification(t *testing.T) {
	restart := &exitOutcome{code: exitCodeRestart, reason: exitConnectionMonitorReboot, detail: "r"}
	failure := &exitOutcome{code: exitCodeFailure, reason: exitCredentialsRejected, detail: "f"}
	stopErr := errors.New("stop ceph: context deadline exceeded")
	for _, tc := range []struct {
		name     string
		request  *exitOutcome
		runErr   error
		stopErr  error
		code     int
		reason   exitReason
		detailIn string
	}{
		{"signal", nil, context.Canceled, nil, exitCodeOK, exitSignal, "completed"},
		{"signal, incomplete shutdown", nil, context.Canceled, stopErr, exitCodeFailure, exitShutdownIncomplete, "after signal"},
		{"restart", restart, context.Canceled, nil, exitCodeRestart, exitConnectionMonitorReboot, "r"},
		{"restart, incomplete shutdown", restart, context.Canceled, stopErr, exitCodeFailure, exitShutdownIncomplete, "after connection_monitor_reboot"},
		{"failure", failure, context.Canceled, stopErr, exitCodeFailure, exitCredentialsRejected, "f"},
		{"permanent dial", nil, fmt.Errorf("%w: %w", errAPIDialPermanent, errors.New("x509")), nil, exitCodeFailure, exitAPIDialPermanent, "x509"},
		{"run failure", nil, errors.New("panic in agent run loop: boom"), nil, exitCodeFailure, exitRunFailed, "boom"},
		{"run failure wins over restart", restart, errors.New("failed to start components"), nil, exitCodeFailure, exitRunFailed, "components"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyExit(tc.request, tc.runErr, tc.stopErr)
			assert.Equal(t, tc.code, got.code)
			assert.Equal(t, tc.reason, got.reason)
			assert.Contains(t, got.detail, tc.detailIn)
		})
	}
}

// Spec: agent-self-termination.md criterion 4. The termination message is
// written only where the kubelet created the file, replaces what was there,
// and is at most the kubelet's 4 KiB of valid UTF-8, whatever bytes the
// detail quotes (a token endpoint body, a gRPC connection error). An invalid
// byte used to be written as is in a short message, and to cut a long one
// back to the byte before it.
func TestTerminationMessageWritesOnlyAnExistingFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	require.ErrorIs(t, writeTerminationMessage(missing, "x"), os.ErrNotExist)
	_, err := os.Stat(missing)
	require.ErrorIs(t, err, os.ErrNotExist, "never created")
	require.NoError(t, writeTerminationMessage("", "x"), "empty path disables it")

	for _, tc := range []struct {
		name, detail, prefix string
		length               int // the expected length, or 0 for the limit's neighbourhood
	}{
		{"long valid", strings.Repeat("é", 4000), "run_failed: é", 0},
		// An odd prefix puts the limit inside a character: the cut backs up
		// to the last whole one.
		{"long valid, limit inside a character", "x" + strings.Repeat("é", 4000), "run_failed: xé", terminationMessageLimit - 1},
		{"short invalid", "oauth2: \xff\xfe body", "run_failed: oauth2: \uFFFD body", len("run_failed: oauth2: \uFFFD body")},
		{"long, early invalid byte", "oauth2: \xff" + strings.Repeat("a", 5000), "run_failed: oauth2: \uFFFDaaaa", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := terminationLog(t)
			require.NoError(t, os.WriteFile(path, []byte(strings.Repeat("old", 100)), 0o600))
			o := exitOutcome{code: exitCodeFailure, reason: exitRunFailed, detail: tc.detail}
			assert.Equal(t, exitCodeFailure, o.finish(testLogger(), path))
			got := readTerminationLog(t, path)
			assert.True(t, utf8.ValidString(got), "%q", got)
			assert.LessOrEqual(t, len(got), terminationMessageLimit)
			if tc.length > 0 {
				assert.Len(t, got, tc.length)
			} else {
				assert.Greater(t, len(got), terminationMessageLimit-utf8.UTFMax, "cut at the last whole character within the limit")
			}
			assert.True(t, strings.HasPrefix(got, tc.prefix), "%q", got)
			assert.NotContains(t, got, "old")
		})
	}
}

// Spec: agent-self-termination.md (API TLS failure after connect). A
// transport that stays in TransientFailure past the grace period with a
// certificate error requests the failure exit; a refused connection or a
// channel still connecting never does.
func TestPermanentTLSFailureAfterConnectRequestsFailureExit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		state     connectivity.State
		lastError string
		permanent bool
		exits     bool
	}{
		{"certificate failure", connectivity.TransientFailure, "x509: certificate signed by unknown authority", true, true},
		{"refused connection", connectivity.TransientFailure, "connection refused", false, false},
		{"still connecting", connectivity.Connecting, "x509: certificate signed by unknown authority", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				deps := cloneAgentDependencies(defaultAgentDependencies())
				deps.connectionLossGetState = func(*grpc.ClientConn) connectivity.State { return tc.state }
				deps.connectionLossNudgeConnect = func(*grpc.ClientConn) {}
				var probedAt time.Time
				deps.connectionLossLastError = func(context.Context, *grpc.ClientConn) (string, bool) {
					if probedAt.IsZero() {
						probedAt = time.Now()
					}
					return tc.lastError, tc.permanent
				}
				cfg := minimalTestConfig()
				cfg.ConnectionGracePeriod = 90 * time.Second
				a := &Agent{dependencies: deps, config: cfg, logger: testLogger()}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
				defer cancel()

				start := time.Now()
				a.waitForConnectionLoss(ctx, nil)
				synctest.Wait() // the run ends in the background
				req := a.requestedExit()
				if !tc.exits {
					assert.Nil(t, req)
					assert.Equal(t, 10*time.Minute, time.Since(start), "waits for the run context")
					return
				}
				require.NotNil(t, req)
				assert.Equal(t, exitOutcome{code: exitCodeFailure, reason: exitAPITLSFailure, detail: tc.lastError}, *req)
				assert.GreaterOrEqual(t, probedAt.Sub(start), cfg.ConnectionGracePeriod, "never before the grace period")
				assert.Less(t, time.Since(start), cfg.ConnectionGracePeriod+2*deps.connectionLossPollInterval)
				assert.Error(t, a.serviceContext().Err(), "the run was ended")
			})
		})
	}
}
