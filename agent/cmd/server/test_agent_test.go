package main

import (
	"context"
	"log/slog"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/typed/apiextensions/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
)

// testAgentInputs is what newTestAgent builds an agent from.
type testAgentInputs struct {
	cfg     *config.Config
	logger  *slog.Logger
	tokens  auth.TokenManagerInterface
	restCfg *rest.Config
	typed   kubernetes.Interface
	deps    *agentDependencies
}

// testAgentOption adjusts the inputs of newTestAgent.
type testAgentOption func(*testAgentInputs)

// newTestAgent builds an agent with the agent's own constructor
// (newAgentWithDependencies), so every component a production agent has is
// there, built as production builds it. Its Kubernetes clients are the
// fixtures of newAgentTestInputs and a fake resource manager: no request
// leaves the process. Its API connection is built but not connected; the
// test's cleanup runs the ordered shutdown, which closes it.
func newTestAgent(t *testing.T, opts ...testAgentOption) *Agent {
	t.Helper()
	cfg, logger, restCfg, typed := newAgentTestInputs(t)
	in := &testAgentInputs{cfg: cfg, logger: logger, tokens: &fakeTokenManager{}, restCfg: restCfg, typed: typed,
		deps: cloneAgentDependencies(defaultAgentDependencies())}
	withResourceManager(newFakeResourceManagerForCeph(t))(in)
	for _, opt := range opts {
		opt(in)
	}
	a, err := newAgentWithDependencies(in.cfg, in.logger, in.tokens, in.restCfg, in.typed, in.deps)
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
	return a
}

// withConfig edits the agent's configuration.
func withConfig(edit func(*config.Config)) testAgentOption {
	return func(in *testAgentInputs) { edit(in.cfg) }
}

// withDependencies edits the agent's dependencies.
func withDependencies(edit func(*agentDependencies)) testAgentOption {
	return func(in *testAgentInputs) { edit(in.deps) }
}

// withResourceManager is the agent's Kubernetes resource manager, a
// newFakeResourceManagerForCeph. The agent gets no metadata client, so the
// fixture also serves the metadata-only listings (the full scan's operator
// walk) from its own objects and no request leaves the process.
func withResourceManager(rm kube.CommandResourceManager) testAgentOption {
	return func(in *testAgentInputs) {
		in.deps.agentNewResourceManager = func(dynamic.Interface, kubernetes.Interface, apiextensionsv1.ApiextensionsV1Interface, kube.RESTMappingFunc, *slog.Logger) (*kube.ResourceManager, error) {
			return rm.(*kube.ResourceManager), nil
		}
		in.deps.agentNewMetadataClient = func(*rest.Config) (metadata.Interface, error) { return nil, nil }
	}
}

// withCommandClient is the AgentCommand client the agent's streams and RPCs
// use, instead of one on its API connection.
func withCommandClient(client v1.AgentCommandClient) testAgentOption {
	return func(in *testAgentInputs) {
		in.deps.agentNewCommandClient = func(grpc.ClientConnInterface) v1.AgentCommandClient { return client }
	}
}

// withInMemoryAPI connects the agent, without TLS, to the API that serves
// listener.
func withInMemoryAPI(listener *bufconn.Listener) testAgentOption {
	return func(in *testAgentInputs) {
		in.cfg.API.GRPC.TLSEnabled = false
		in.deps.apiDialOptions = []grpc.DialOption{grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() })}
	}
}

// The start path (Run, the connected session and the callbacks it wires)
// dereferences these fields without a nil check: NewAgent sets every one,
// so a guard on them could only be reached by an agent built some other way.
// With logs.enabled off, logtailService alone stays nil, and startLogTail
// checks it.
func TestNewAgentSetsEveryFieldTheStartPathUses(t *testing.T) {
	for _, logs := range []bool{false, true} {
		a := newTestAgent(t, withConfig(func(cfg *config.Config) {
			cfg.Logs = config.LogsConfig{Enabled: logs, PollInterval: time.Hour, MaxBatchBytes: 1 << 20, StartupLookback: time.Minute}
		}))
		agent := reflect.ValueOf(a).Elem()
		for _, name := range []string{
			"dependencies", "config", "logger", "tokenManager", "resourceManager", "apiClient",
			"eventReportingService", "commandStreamService", "typedClient", "errorHandler", "metricsCollector",
			"orchestrator", "telemetryProducers", "cephStack", "cephConnMgr", "cephAutoCollector",
			"connectionMonitor", "readiness",
		} {
			field := agent.FieldByName(name)
			require.True(t, field.IsValid(), "Agent has no field %s", name)
			require.False(t, field.IsNil(), "NewAgent leaves %s nil", name)
		}
		require.Equal(t, logs, !agent.FieldByName("logtailService").IsNil(), "logtailService with logs.enabled=%t", logs)
	}
}
