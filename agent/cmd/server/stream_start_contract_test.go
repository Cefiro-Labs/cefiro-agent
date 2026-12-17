package main

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
	"google.golang.org/grpc/test/bufconn"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Spec: agent-connection.md criterion 54. ReportChanges opens only after the
// command stream's start returned: with a start that reaches the API, as here,
// the API sees CommandStream first, each stream once.
// The tap runs on the server transport's reader, in the order the stream
// headers arrive, so the order it records is the agent's opening order.
func TestReportStreamOpensAfterTheCommandStream(t *testing.T) {
	api := &shutdownAPI{ready: make(chan struct{})}
	var mu sync.Mutex
	var opened []string
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.InTapHandle(func(ctx context.Context, info *tap.Info) (context.Context, error) {
		mu.Lock()
		opened = append(opened, info.FullMethodName)
		mu.Unlock()
		return ctx, nil
	}))
	v1.RegisterAgentCommandServer(server, api)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); listener.Close() })

	entryDeps := defaultMainDependencies()
	stubMainPipeline(t, entryDeps, nil)
	signalCtx, stop := context.WithCancel(context.Background())
	defer stop()
	entryDeps.mainNotifyContext = func(context.Context, ...os.Signal) (context.Context, context.CancelFunc) {
		return signalCtx, stop
	}
	entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
		return newTestAgent(t, withInMemoryAPI(listener), withConfig(func(cfg *config.Config) { cfg.ShutdownTimeout = 5 * time.Second })), nil
	}
	entryDeps.mainRunAgent = func(a *Agent, ctx context.Context) error {
		// As Run: a signal ends the run through endRun.
		defer context.AfterFunc(ctx, a.endRun)()
		ctx = a.serviceContext()
		connect(t, a)
		a.startStreams()
		select {
		case <-api.ready:
		case <-time.After(10 * time.Second):
			t.Error("the report stream never came up")
		}
		stop()
		<-ctx.Done()
		return ctx.Err()
	}

	require.Equal(t, exitCodeOK, runMainWithDependencies(entryDeps))
	mu.Lock()
	defer mu.Unlock()
	streams := slices.DeleteFunc(slices.Clone(opened), func(method string) bool {
		return method != v1.AgentCommand_CommandStream_FullMethodName && method != v1.AgentCommand_ReportChanges_FullMethodName
	})
	require.Equal(t, []string{v1.AgentCommand_CommandStream_FullMethodName, v1.AgentCommand_ReportChanges_FullMethodName}, streams)
}

// Spec: agent-connection.md criterion 53. Each dial attempt waits at most
// connection_timeout for the API; the redial loop paces the next one.
func TestEachDialIsBoundedByConnectionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := cloneAgentDependencies(defaultAgentDependencies())
		cfg := minimalTestConfig()
		cfg.ConnectionTimeout = 7 * time.Second
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var dials atomic.Int32
		deps.runAPIConnect = func(_ *Agent, dialCtx context.Context) error {
			deadline, ok := dialCtx.Deadline()
			require.True(t, ok, "a dial without a deadline")
			require.Equal(t, cfg.ConnectionTimeout, time.Until(deadline))
			if dials.Add(1) == 3 {
				cancel()
			}
			return status.Error(codes.Unavailable, "down")
		}
		a := &Agent{dependencies: deps, config: cfg, logger: testLogger(), errorHandler: testErrorHandler(t)}
		require.NoError(t, a.connectAPI(ctx))
		require.EqualValues(t, 3, dials.Load())
	})
}
