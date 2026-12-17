package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type unreachableAPIServer struct{}

func (unreachableAPIServer) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("dial tcp 10.43.0.1:443: connect: no route to host")
}

// Self-termination criterion 9: when the Kubernetes API answers no request for
// k8s.unreachable_exit_after, the agent exits 1 with kubernetes_unreachable
// through the ordered shutdown, which ends both API streams so a replacement
// that reaches Kubernetes can take the identity. Every client built from the
// agent's rest.Config reports to the rule: here the requests go through the
// typed client main builds and hands to the pre-flight and the agent.
func TestSustainedKubernetesLossExitsWithReason(t *testing.T) {
	entryDeps := defaultMainDependencies()
	newK8sClient := entryDeps.mainNewK8sClient
	stubMainPipeline(t, entryDeps, nil)
	entryDeps.mainNewK8sClient = newK8sClient
	cfg, err := entryDeps.mainLoadConfig()
	require.NoError(t, err)
	cfg.K8s.UnreachableExitAfter = 100 * time.Millisecond
	entryDeps.mainGetK8sRestConfig = func(*slog.Logger) (*rest.Config, error) {
		return &rest.Config{Host: "https://10.43.0.1:443", Transport: unreachableAPIServer{}}, nil
	}
	var preflightClient kubernetes.Interface
	entryDeps.mainRunPreFlight = func(_ context.Context, _ *slog.Logger, client kubernetes.Interface, _ auth.TokenManagerInterface, _ *config.Config) error {
		preflightClient = client
		return nil
	}
	var agent *Agent
	var typedClient kubernetes.Interface
	entryDeps.mainNewAgent = func(_ *config.Config, _ *slog.Logger, _ auth.TokenManagerInterface, _ *rest.Config, client kubernetes.Interface) (*Agent, error) {
		typedClient = client
		agent = &Agent{config: cfg, logger: testLogger(), errorHandler: testErrorHandler(t), orchestrator: lifecycle.NewOrchestrator(testLogger())}
		return agent, nil
	}
	entryDeps.mainRunAgent = func(a *Agent, _ context.Context) error {
		require.Same(t, preflightClient, typedClient, "the pre-flight and the agent share one typed client")
		deadline := time.After(10 * time.Second)
		ctx := a.serviceContext()
		for {
			_ = typedClient.Discovery().RESTClient().Get().AbsPath("/version").Do(ctx).Error()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-deadline:
				t.Error("the agent never stepped down")
				return nil
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	assert.Equal(t, exitCodeFailure, runMainWithDependencies(entryDeps))
	got := agent.requestedExit()
	require.NotNil(t, got)
	assert.Equal(t, exitCodeFailure, got.code)
	assert.Equal(t, exitKubernetesUnreachable, got.reason)
	assert.Contains(t, got.detail, "no route to host")
	assert.Contains(t, got.detail, "limit 100ms")
}

// The real tracker satisfies the interface the agent arms.
var _ kubernetesLossWatcher = (*k8s.Reachability)(nil)
