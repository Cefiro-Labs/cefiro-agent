package main

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/grpcutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	v1 "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/typed/apiextensions/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"log/slog"
	"time"
)

// agentDependencies belongs to one composition root. Tests replace only their
// own constructor/clock boundaries; another agent's goroutines keep their own
// dependencies throughout startup and shutdown.
type agentDependencies struct {
	// agentNewMetricsCollector registers the agent's metric families; a test
	// builds them on a private registry, since two collectors cannot share one.
	agentNewMetricsCollector func() (*metrics.Collector, error)
	agentNewDynamicClient    func(*rest.Config) (*dynamic.DynamicClient, error)
	agentNewApiExtClient     func(*rest.Config) (*v1.ApiextensionsV1Client, error)
	agentNewMapper           func(*rest.Config, *slog.Logger) (*kube.Mapper, error)
	agentNewResourceManager  func(dynamic.Interface, kubernetes.Interface, v1.ApiextensionsV1Interface, kube.RESTMappingFunc, *slog.Logger) (*kube.ResourceManager, error)
	agentNewMetadataClient   func(*rest.Config) (metadata.Interface, error)
	// apiDialOptions are extra options of the API connection NewAgent builds
	// (a test dials an in-memory API).
	apiDialOptions []grpc.DialOption
	// agentNewCommandClient builds the one AgentCommand client every stream
	// and RPC of the agent uses, on the API connection.
	agentNewCommandClient func(grpc.ClientConnInterface) pb.AgentCommandClient
	// runAPIConnect is one attempt of connectAPI: wait, within ctx, for the
	// API connection to be Ready.
	runAPIConnect              func(*Agent, context.Context) error
	connectionLossPollInterval time.Duration
	connectionLossGetState     func(*grpc.ClientConn) connectivity.State
	connectionLossNudgeConnect func(*grpc.ClientConn)
	connectionLossLastError    func(context.Context, *grpc.ClientConn) (string, bool)
	connectionMonitorStartFn   func(*Agent, context.Context) error
	waitForConnectionLossFn    func(*Agent, context.Context, *grpc.ClientConn)
	// logScanNamespaces reads what of the last full scan both log scopes are
	// built from (logScopes).
	logScanNamespaces func(*Agent) scanLogScope
}

// metricsRegisterer is where the agent's metric families are registered: the
// default registry, which /metrics serves. A test binary builds many agents in
// one process and two collectors cannot share a registry, so its init gives
// each collector a registry of its own.
var metricsRegisterer = func() prometheus.Registerer { return prometheus.DefaultRegisterer }

func defaultAgentDependencies() *agentDependencies {
	return &agentDependencies{
		agentNewMetricsCollector: func() (*metrics.Collector, error) {
			return metrics.NewCollector(metricsRegisterer())
		},
		agentNewDynamicClient:   dynamic.NewForConfig,
		agentNewApiExtClient:    v1.NewForConfig,
		agentNewMapper:          kube.NewMapper,
		agentNewResourceManager: kube.NewResourceManager,
		agentNewMetadataClient:  metadata.NewForConfig,
		agentNewCommandClient:   pb.NewAgentCommandClient,
		runAPIConnect: func(a *Agent, ctx context.Context) error {
			return a.apiClient.WaitForReady(ctx)
		},
		connectionLossPollInterval: 5 * time.Second,
		connectionLossGetState:     func(c *grpc.ClientConn) connectivity.State { return c.GetState() },
		connectionLossNudgeConnect: func(c *grpc.ClientConn) { c.Connect() },
		connectionLossLastError:    grpcutil.LastConnectionError,
		connectionMonitorStartFn:   func(a *Agent, ctx context.Context) error { return a.connectionMonitor.Start(ctx) },
		waitForConnectionLossFn:    func(a *Agent, ctx context.Context, c *grpc.ClientConn) { a.waitForConnectionLoss(ctx, c) },
		logScanNamespaces:          (*Agent).scanLogNamespaces,
	}
}

// deps returns the agent's dependencies. NewAgent always sets them; an Agent
// built another way (a test literal) must set them too.
func (a *Agent) deps() *agentDependencies { return a.dependencies }
