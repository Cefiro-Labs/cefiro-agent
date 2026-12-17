package main

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
)

func init() {
	metricsRegisterer = func() prometheus.Registerer { return prometheus.NewRegistry() }
}

// testLogger returns a discard logger for unit tests.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// testErrorHandler builds a minimal ErrorHandler for agent tests.
func testErrorHandler(t *testing.T) *errors.ErrorHandler {
	t.Helper()
	eh := errors.NewErrorHandler(testLogger())
	return eh
}

// testMetricsCollector builds a metrics collector for agent tests.
func testMetricsCollector(t *testing.T) *metrics.Collector {
	t.Helper()
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	return mc
}

// minimalTestConfig returns a config tuned for fast-failing unit tests.
func minimalTestConfig() *config.Config {
	return &config.Config{
		ShutdownTimeout:        500 * time.Millisecond,
		ReconnectDelay:         5 * time.Millisecond,
		MaxReconnectDelay:      20 * time.Millisecond,
		RetryBackoffMultiplier: 2.0,
		ConnectionTimeout:      50 * time.Millisecond,
		ConnectionGracePeriod:  100 * time.Millisecond,
		// A loaded configuration has its declared default here, never 0.
		CephCollectInterval: 30 * time.Second,
		HealthChecks: config.HealthCheckConfig{
			Interval: 30 * time.Second,
			Timeout:  5 * time.Second,
		},
		Discovery: config.DiscoveryConfig{ChangeBufferSize: 8},
		// What a loaded configuration holds, so a test that enables the
		// monitor runs it with valid values.
		ConnectionMonitor: config.ConnectionMonitorConfig{
			Enabled:              false,
			HealthCheckInterval:  30 * time.Second,
			FailureThreshold:     3,
			RebootCooldownPeriod: 5 * time.Minute,
		},
		Logs: config.LogsConfig{Enabled: false},
		API: config.APIConfig{
			Host: "127.0.0.1",
			HTTP: config.HTTPConfig{Port: 1, Scheme: "http"},
			GRPC: config.GRPCConfig{Port: 1, TLSEnabled: false},
		},
		DiagnosticAddress: ":0",
		MetricsAddress:    ":0",
	}
}

// fakeTokenManager is the package's one auth.TokenManagerInterface fake: it
// hands out a fixed token, counts token reads and stops, never rejects a
// token and never arms the credential exit.
type fakeTokenManager struct {
	reads atomic.Int32
	stops atomic.Int32
}

func (f *fakeTokenManager) GetToken(context.Context) (string, error) {
	f.reads.Add(1)
	return "test-token", nil
}

func (f *fakeTokenManager) RejectToken(string, error)    {}
func (f *fakeTokenManager) CachedToken() (string, error) { return "test-token", nil }
func (f *fakeTokenManager) CredentialsRejected() bool    { return false }
func (f *fakeTokenManager) OnSustainedCredentialRejection(auth.CredentialRejectionExitPolicy, func(string)) {
}

func (f *fakeTokenManager) StopContext(context.Context) error {
	f.stops.Add(1)
	return nil
}

// fakeCustomListKinds is the list kinds the fake dynamic client must know for
// every kind the full scan lists (eventbased.ScannedKinds) that the client-go
// scheme does not serve, plus the ceph-csi-operator CRs the scan reads through
// its own sources. Derived, so a new scanned kind cannot silently panic the
// lifecycle tests' discovery (TestFakeListKindsServeEveryScannedKind).
func fakeCustomListKinds(t *testing.T) map[schema.GroupVersionResource]string {
	t.Helper()
	kinds := eventbased.ScannedKinds()
	for _, kind := range []string{"CephConnection", "ClientProfile", "Driver", "OperatorConfig"} {
		kinds = append(kinds, schema.GroupVersionKind{Group: "csi.ceph.io", Version: "v1", Kind: kind})
	}
	// The fence classes the scan reads to classify the fences, and does not report.
	kinds = append(kinds, schema.GroupVersionKind{Group: "csiaddons.openshift.io", Version: "v1alpha1", Kind: "NetworkFenceClass"})
	lists := make(map[schema.GroupVersionResource]string)
	for _, gvk := range kinds {
		if scheme.Scheme.Recognizes(gvk) {
			continue
		}
		gvr, _ := meta.UnsafeGuessKindToResource(gvk)
		lists[gvr] = gvk.Kind + "List"
	}
	return lists
}

// newFakeResourceManagerForCeph builds a minimal kube ResourceManager for Ceph
// unit tests; configure may add reactors to its dynamic client.
func newFakeResourceManagerForCeph(t *testing.T, configure ...func(*fake.FakeDynamicClient)) kube.CommandResourceManager {
	t.Helper()
	logger := testLogger()
	// Advertise the CRDs this fixture serves. Discovery must see empty lists,
	// not panic midway through startup because a fake list kind is missing.
	customLists := fakeCustomListKinds(t)
	fakeDynamicClient := fake.NewSimpleDynamicClientWithCustomListKinds(scheme.Scheme,
		customLists)
	for _, c := range configure {
		c(fakeDynamicClient)
	}
	fakeTypedClient := kubefake.NewSimpleClientset()
	fakeApiExtClient := apiextensionsfake.NewSimpleClientset().ApiextensionsV1()
	rm, err := kube.NewResourceManager(
		fakeDynamicClient,
		fakeTypedClient,
		fakeApiExtClient,
		defaultRESTMapper(),
		logger,
	)
	require.NoError(t, err)
	return rm
}

func defaultRESTMapper() kube.RESTMappingFunc {
	return func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		gvr, _ := meta.UnsafeGuessKindToResource(gvk)
		return &meta.RESTMapping{
			Resource:         gvr,
			GroupVersionKind: gvk,
			Scope:            meta.RESTScopeNamespace,
		}, nil
	}
}

func cloneAgentDependencies(original *agentDependencies) *agentDependencies {
	copy := *original
	return &copy
}

// stubComponent is a lifecycle component whose start and stop run the given
// functions (nil: return nil).
type stubComponent struct {
	name  string
	start func(context.Context) error
	stop  func(context.Context) error
}

func (c *stubComponent) Name() string { return c.name }
func (c *stubComponent) Start(ctx context.Context) error {
	if c.start == nil {
		return nil
	}
	return c.start(ctx)
}
func (c *stubComponent) Stop(ctx context.Context) error {
	if c.stop == nil {
		return nil
	}
	return c.stop(ctx)
}

// startedGroup is a component group of components, already started, as Run
// leaves it: the ordered shutdown stops only what started.
func startedGroup(t *testing.T, components ...lifecycle.Component) *lifecycle.Orchestrator {
	t.Helper()
	group := startableGroup(components...)
	require.NoError(t, group.StartAll(context.Background()))
	return group
}

// failingStop is a component whose stop fails with err.
func failingStop(err error) lifecycle.Component {
	return &stubComponent{name: "failing_stop", stop: func(context.Context) error { return err }}
}

// startableGroup is a component group of components, not started yet.
func startableGroup(components ...lifecycle.Component) *lifecycle.Orchestrator {
	group := lifecycle.NewOrchestrator(testLogger())
	for _, c := range components {
		group.Register(c)
	}
	return group
}

// runUntilEnded waits, as Run does once connected, until the run ends: ctx
// ending (a signal) or an exit the agent requests. It returns what Run
// returns then.
func runUntilEnded(a *Agent, ctx context.Context) error {
	defer context.AfterFunc(ctx, a.endRun)()
	<-a.serviceContext().Done()
	return a.serviceContext().Err()
}
