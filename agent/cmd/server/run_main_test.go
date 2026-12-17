package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func testConfig() *config.Config {
	cfg := minimalTestConfig()
	cfg.LogLevel = "info"
	return cfg
}

func stubMainPipeline(t *testing.T, entryDeps *mainDependencies, runErr error) {
	t.Helper()
	cfg := testConfig()
	entryDeps.mainLoadConfig = func() (*config.Config, error) { return cfg, nil }
	entryDeps.mainGetK8sRestConfig = func(*slog.Logger) (*rest.Config, error) {
		return &rest.Config{Host: "https://127.0.0.1:6443"}, nil
	}
	entryDeps.mainNewK8sClient = func(*rest.Config) (kubernetes.Interface, error) {
		return kubefake.NewSimpleClientset(), nil
	}
	entryDeps.mainNewTokenManager = func(*slog.Logger, config.APIConfig) auth.TokenManagerInterface {
		return &fakeTokenManager{}
	}
	entryDeps.mainRunPreFlight = func(context.Context, *slog.Logger, kubernetes.Interface, auth.TokenManagerInterface, *config.Config) error {
		return nil
	}
	entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
		return &Agent{
			config:       cfg,
			logger:       testLogger(),
			errorHandler: testErrorHandler(t),
			orchestrator: lifecycle.NewOrchestrator(testLogger()),
		}, nil
	}
	entryDeps.mainRunAgent = func(*Agent, context.Context) error { return runErr }
}

// logRecords keeps every line a run logs.
type logRecords struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *logRecords) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}

// values returns the value of attribute key in every record that has it, in
// order. The configuration error is logged as text (the JSON logger needs the
// configuration's level), every other record as JSON.
func (r *logRecords) values(t *testing.T, key string) []string {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var values []string
	for _, line := range strings.Split(strings.TrimSpace(r.buf.String()), "\n") {
		if !strings.HasPrefix(line, "{") {
			for _, field := range strings.Fields(line) {
				if value, ok := strings.CutPrefix(field, key+"="); ok {
					values = append(values, value)
				}
			}
			continue
		}
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record), line)
		if value, ok := record[key]; ok {
			values = append(values, fmt.Sprint(value))
		}
	}
	return values
}

// captureMainLogs sends every log record of runMainWithDependencies, the
// default logger included, to the returned sink for the rest of the test.
func captureMainLogs(t *testing.T, entryDeps *mainDependencies) *logRecords {
	t.Helper()
	records := &logRecords{}
	entryDeps.mainLogOutput = records
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(previous)
		log.SetOutput(output)
		log.SetFlags(flags)
	})
	return records
}

// Spec: agent-self-termination.md criterion 5, the exit table and its
// invariant. Every exit before the run, and a run that fails, ends with its
// code, exactly one exit_reason record naming it, and a termination message
// that starts with it: an invalid configuration at the default path (its own
// is unknown), every other exit at the configured one. These tests used to
// assert only the code, so a swapped reason passed them.
func TestRunMainExitTable(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   func(t *testing.T, entryDeps *mainDependencies, cfg *config.Config)
		code    int
		reason  exitReason
		message string // the termination message's prefix
	}{
		{"configuration invalid", func(_ *testing.T, entryDeps *mainDependencies, _ *config.Config) {
			entryDeps.mainLoadConfig = func() (*config.Config, error) { return nil, errors.New("AGENT_API_HOST: required") }
		}, exitCodeFailure, exitConfigInvalid, "config_invalid: AGENT_API_HOST: required"},
		{"probe listener bind", func(t *testing.T, _ *mainDependencies, cfg *config.Config) {
			taken, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = taken.Close() })
			cfg.DiagnosticAddress = taken.Addr().String()
		}, exitCodeFailure, exitStartupFailed, "startup_failed: Failed to start startup probes: listen tcp "},
		{"Kubernetes REST config", func(_ *testing.T, entryDeps *mainDependencies, _ *config.Config) {
			entryDeps.mainGetK8sRestConfig = func(*slog.Logger) (*rest.Config, error) { return nil, errors.New("no in-cluster config") }
		}, exitCodeFailure, exitStartupFailed, "startup_failed: Failed to get Kubernetes REST config: no in-cluster config"},
		{"Kubernetes client", func(_ *testing.T, entryDeps *mainDependencies, _ *config.Config) {
			entryDeps.mainNewK8sClient = func(*rest.Config) (kubernetes.Interface, error) { return nil, errors.New("client") }
		}, exitCodeFailure, exitStartupFailed, "startup_failed: Failed to create typed Kubernetes client: client"},
		{"pre-flight permanent failure", func(_ *testing.T, entryDeps *mainDependencies, _ *config.Config) {
			entryDeps.mainRunPreFlight = func(context.Context, *slog.Logger, kubernetes.Interface, auth.TokenManagerInterface, *config.Config) error {
				return errors.New("RBAC: cannot list pods")
			}
		}, exitCodeFailure, exitPreflightFailed, "preflight_failed: RBAC: cannot list pods"},
		{"signal during pre-flight", func(_ *testing.T, entryDeps *mainDependencies, _ *config.Config) {
			signalled, sendSignal := context.WithCancel(context.Background())
			entryDeps.mainNotifyContext = func(context.Context, ...os.Signal) (context.Context, context.CancelFunc) {
				return signalled, sendSignal
			}
			entryDeps.mainRunPreFlight = func(ctx context.Context, _ *slog.Logger, _ kubernetes.Interface, _ auth.TokenManagerInterface, _ *config.Config) error {
				sendSignal()
				<-ctx.Done()
				return ctx.Err()
			}
		}, exitCodeOK, exitSignal, "signal: signal during pre-flight"},
		{"agent construction", func(_ *testing.T, entryDeps *mainDependencies, _ *config.Config) {
			entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
				return nil, errors.New("agent init")
			}
		}, exitCodeFailure, exitStartupFailed, "startup_failed: Failed to create agent: agent init"},
		{"run failure", func(_ *testing.T, entryDeps *mainDependencies, _ *config.Config) {
			entryDeps.mainRunAgent = func(*Agent, context.Context) error { return errors.New("failed to start components: boom") }
		}, exitCodeFailure, exitRunFailed, "run_failed: failed to start components: boom"},
		{"API dial permanent failure", func(_ *testing.T, entryDeps *mainDependencies, _ *config.Config) {
			entryDeps.mainRunAgent = func(*Agent, context.Context) error {
				return fmt.Errorf("%w: %w", errAPIDialPermanent, certificateDialFailure())
			}
		}, exitCodeFailure, exitAPIDialPermanent, "api_dial_permanent: non-recoverable API dial failure: failed to connect to gRPC platform: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entryDeps := defaultMainDependencies()
			stubMainPipeline(t, entryDeps, nil)
			cfg, err := entryDeps.mainLoadConfig()
			require.NoError(t, err)
			cfg.TerminationLogPath = terminationLog(t)
			entryDeps.mainDefaultTerminationLogPath = terminationLog(t)
			logs := captureMainLogs(t, entryDeps)
			tc.setup(t, entryDeps, cfg)

			assert.Equal(t, tc.code, runMainWithDependencies(entryDeps))
			assert.Equal(t, []string{string(tc.reason)}, logs.values(t, "exit_reason"))
			written, untouched := cfg.TerminationLogPath, entryDeps.mainDefaultTerminationLogPath
			if tc.reason == exitConfigInvalid {
				written, untouched = untouched, written
			}
			message := readTerminationLog(t, written)
			assert.True(t, strings.HasPrefix(message, tc.message), "%q", message)
			assert.Empty(t, readTerminationLog(t, untouched))
		})
	}
}

// records returns every JSON record of the run that has attribute key.
func (r *logRecords) records(t *testing.T, key string) []map[string]any {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(r.buf.String()), "\n") {
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record), line)
		if _, ok := record[key]; ok {
			records = append(records, record)
		}
	}
	return records
}

// Spec: agent-connection.md criteria 2, 21 and 28. With the insecure waiver
// the agent starts and logs one warning whose insecure attribute lists every
// waived setting: the plaintext token endpoint and gRPC, the unverified API
// and the unverified kubelet. A verified configuration logs none. The cited
// tests used to check only the lists the configuration computes, so deleting
// the warning passed them.
func TestStartupWarningListsEveryWaiver(t *testing.T) {
	for _, tc := range []struct {
		name   string
		waive  bool
		listed []string
	}{
		{"every waiver", true, []string{
			"AGENT_API_HTTP_SCHEME=http", "AGENT_API_GRPC_TLS_ENABLED=false",
			"AGENT_API_TLS_INSECURE_SKIP_VERIFY=true", "AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY=true",
		}},
		{"verified TLS", false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entryDeps := defaultMainDependencies()
			stubMainPipeline(t, entryDeps, nil)
			cfg, err := entryDeps.mainLoadConfig()
			require.NoError(t, err)
			cfg.TerminationLogPath = ""
			cfg.API.HTTP.Scheme, cfg.API.GRPC.TLSEnabled = "https", true
			if tc.waive {
				cfg.API.HTTP.Scheme, cfg.API.GRPC.TLSEnabled = "http", false
				cfg.API.TLS.InsecureSkipVerify, cfg.K8s.KubeletInsecureSkipVerify = true, true
				cfg.AllowInsecureTransport = true
			}
			// The run stops right after the warning.
			entryDeps.mainGetK8sRestConfig = func(*slog.Logger) (*rest.Config, error) { return nil, errors.New("stop here") }
			logs := captureMainLogs(t, entryDeps)

			assert.Equal(t, exitCodeFailure, runMainWithDependencies(entryDeps))
			warnings := logs.records(t, "insecure")
			if tc.listed == nil {
				assert.Empty(t, warnings)
				return
			}
			require.Len(t, warnings, 1)
			assert.Equal(t, "WARN", warnings[0]["level"])
			var listed []string
			for _, setting := range warnings[0]["insecure"].([]any) {
				listed = append(listed, setting.(string))
			}
			assert.Equal(t, tc.listed, listed)
			assert.Equal(t, cfg.InsecureSettings(), listed)
		})
	}
}

func TestMain_invokesRunMain(t *testing.T) {
	entryDeps := defaultMainDependencies()
	stubMainPipeline(t, entryDeps, context.Canceled)
	var exitCode int
	entryDeps.mainExit = func(code int) { exitCode = code }
	mainWithDependencies(entryDeps)
	assert.Equal(t, 0, exitCode)
}

func TestRunMain_RunFailureShutdownErrorPath(t *testing.T) {
	deps := defaultAgentDependencies()

	entryDeps := defaultMainDependencies()

	cfg := testConfig()
	entryDeps.mainNotifyContext = func(parent context.Context, _ ...os.Signal) (context.Context, context.CancelFunc) {
		return context.WithCancel(parent)
	}
	entryDeps.mainLoadConfig = func() (*config.Config, error) { return cfg, nil }
	entryDeps.mainGetK8sRestConfig = func(*slog.Logger) (*rest.Config, error) {
		return &rest.Config{Host: "https://127.0.0.1:6443"}, nil
	}
	entryDeps.mainNewK8sClient = func(*rest.Config) (kubernetes.Interface, error) { return kubefake.NewSimpleClientset(), nil }
	entryDeps.mainNewTokenManager = func(*slog.Logger, config.APIConfig) auth.TokenManagerInterface { return &fakeTokenManager{} }
	entryDeps.mainRunPreFlight = func(context.Context, *slog.Logger, kubernetes.Interface, auth.TokenManagerInterface, *config.Config) error {
		return nil
	}
	entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
		return &Agent{dependencies: deps, config: cfg,
			logger:       testLogger(),
			errorHandler: testErrorHandler(t),
			orchestrator: lifecycle.NewOrchestrator(testLogger()),
			cephStack:    startedGroup(t, failingStop(errors.New("shutdown failed"))),
		}, nil
	}
	entryDeps.mainRunAgent = func(*Agent, context.Context) error { return errors.New("run failed") }
	logs := captureMainLogs(t, entryDeps)

	assert.Equal(t, 1, runMainWithDependencies(entryDeps))
	assert.Equal(t, []string{string(exitRunFailed)}, logs.values(t, "exit_reason"), "a run failure beats the incomplete shutdown")
}

// Spec: docs/specs/agent-connection.md, criterion 15. A failure that is not
// transient ends the pre-flight on its first attempt, without a wait: here a
// reachable API whose public health endpoint asks for authorization.
func TestRunPreFlight_NonTransientFailsOnFirstAttempt(t *testing.T) {
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(apiSrv.Close)
	host, portStr, err := net.SplitHostPort(apiSrv.Listener.Addr().String())
	require.NoError(t, err)
	port, err := net.LookupPort("tcp", portStr)
	require.NoError(t, err)

	cfg := testConfig()
	cfg.ReconnectDelay, cfg.MaxReconnectDelay = time.Second, time.Second // a second attempt would cost >= 750ms
	cfg.API.Host = host
	cfg.API.HTTP = config.HTTPConfig{Port: port, Scheme: "http"}

	start := time.Now()
	err = runPreFlight(context.Background(), slog.New(slog.DiscardHandler), newPreflightKubeClientset(t), &fakeTokenManager{}, cfg)
	require.ErrorContains(t, err, "authentication failed")
	require.False(t, agenterrors.IsTransient(err), "%v", err)
	require.Less(t, time.Since(start), 750*time.Millisecond, "a permanent failure must not wait out the backoff")
}
