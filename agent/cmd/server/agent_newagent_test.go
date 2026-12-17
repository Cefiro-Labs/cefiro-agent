package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/typed/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	k8stest "k8s.io/client-go/testing"
)

func newAgentTestInputs(t *testing.T) (*config.Config, *slog.Logger, *rest.Config, kubernetes.Interface) {
	t.Helper()
	cfg := minimalTestConfig()
	cfg.DiagnosticAddress = ":0"
	cfg.MetricsAddress = ":0"
	logger := testLogger()
	restCfg := &rest.Config{Host: "https://127.0.0.1:6443"}
	return cfg, logger, restCfg, kubefake.NewSimpleClientset()
}

func TestNewAgent_FactoryErrorPaths(t *testing.T) {
	deps := defaultAgentDependencies()

	cfg, logger, restCfg, typed := newAgentTestInputs(t)
	tm := &fakeTokenManager{}

	t.Run("metrics collector", func(t *testing.T) {
		deps := cloneAgentDependencies(deps)
		t.Parallel()
		deps.agentNewMetricsCollector = func() (*metrics.Collector, error) { return nil, errors.New("metrics fail") }
		_, err := newAgentWithDependencies(cfg, logger, tm, restCfg, typed, deps)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "metrics collector")
	})

	t.Run("dynamic client", func(t *testing.T) {
		deps := cloneAgentDependencies(deps)
		t.Parallel()
		deps.agentNewDynamicClient = func(*rest.Config) (*dynamic.DynamicClient, error) { return nil, errors.New("dyn fail") }
		_, err := newAgentWithDependencies(cfg, logger, tm, restCfg, typed, deps)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "dynamic client")
	})

	t.Run("apiextensions client", func(t *testing.T) {
		deps := cloneAgentDependencies(deps)
		t.Parallel()
		deps.agentNewApiExtClient = func(*rest.Config) (*apiextensionsv1.ApiextensionsV1Client, error) {
			return nil, errors.New("apiext fail")
		}
		_, err := newAgentWithDependencies(cfg, logger, tm, restCfg, typed, deps)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ApiextensionsV1")
	})

	t.Run("mapper", func(t *testing.T) {
		deps := cloneAgentDependencies(deps)
		t.Parallel()
		deps.agentNewMapper = func(*rest.Config, *slog.Logger) (*kube.Mapper, error) { return nil, errors.New("mapper fail") }
		_, err := newAgentWithDependencies(cfg, logger, tm, restCfg, typed, deps)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "REST mapper")
	})

	t.Run("resource manager", func(t *testing.T) {
		deps := cloneAgentDependencies(deps)
		t.Parallel()
		deps.agentNewResourceManager = func(dynamic.Interface, kubernetes.Interface, apiextensionsv1.ApiextensionsV1Interface, kube.RESTMappingFunc, *slog.Logger) (*kube.ResourceManager, error) {
			return nil, errors.New("rm fail")
		}
		_, err := newAgentWithDependencies(cfg, logger, tm, restCfg, typed, deps)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ResourceManager")
	})

	t.Run("metadata client", func(t *testing.T) {
		deps := cloneAgentDependencies(deps)
		t.Parallel()
		deps.agentNewMetadataClient = func(*rest.Config) (metadata.Interface, error) { return nil, errors.New("metadata fail") }
		_, err := newAgentWithDependencies(cfg, logger, tm, restCfg, typed, deps)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "metadata client")
	})
}

// A failed Kubernetes version probe does not fail construction, and the
// command stream reports "" (never a placeholder): agent-connection
// criterion 35.
func TestNewAgent_ServerVersionError(t *testing.T) {
	cfg, _, restCfg, _ := newAgentTestInputs(t)
	cs := kubefake.NewSimpleClientset()
	cs.PrependReactor("get", "version", func(k8stest.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("version down")
	})
	logs := &recordedLogs{}
	agent, err := NewAgent(cfg, logs.logger(), &fakeTokenManager{}, restCfg, cs)
	require.NoError(t, err)
	require.NotNil(t, agent)
	t.Cleanup(func() { _ = agent.Shutdown(context.Background()) })
	assert.Equal(t, []string{""}, logs.attr("Command stream service initialized", "k8s_version"), "the stream reports an unknown version as empty")
	assert.Zero(t, logs.count("Detected Kubernetes version"), "no version was detected")
}

// A construction step that fails leaves no goroutine behind, so NewAgent
// has nothing to roll back: no constructor it calls before its last failure
// starts one. The REST mapper's refresh used to start in NewMapper and was
// stopped by a rollback list; it is now a loop the diagnostics run.
func TestFailedNewAgentLeavesNoGoroutine(t *testing.T) {
	cfg, logger, restCfg, typed := newAgentTestInputs(t)
	cfg.K8s.KubeletAccess = "neither-direct-nor-proxy"
	before := goroutineStacks()
	_, err := NewAgent(cfg, logger, &fakeTokenManager{}, restCfg, typed)
	require.ErrorContains(t, err, "failed to create kubelet access client")

	var left []string
	for deadline := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		left = left[:0]
		for id, stack := range goroutineStacks() {
			if _, existed := before[id]; !existed && strings.Contains(stack, "created by agent/") {
				left = append(left, stack)
			}
		}
		if len(left) == 0 || time.Now().After(deadline) {
			break
		}
	}
	require.Empty(t, left, "goroutines left by a failed NewAgent:\n\n%s", strings.Join(left, "\n\n"))
}
