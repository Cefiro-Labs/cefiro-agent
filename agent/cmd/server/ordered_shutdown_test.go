package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/test/bufconn"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// shutdownAPI is the API side of an agent's ordered shutdown: it records how
// each stream ended and when the connection closed. It holds each answer
// briefly, so an agent that does not wait for it is caught.
type shutdownAPI struct {
	v1.UnimplementedAgentCommandServer
	mu     sync.Mutex
	events []string
	// ready is closed once the agent sent its first report: it accepted the
	// capabilities, so its report stream is up.
	ready     chan struct{}
	readyOnce sync.Once
}

func (s *shutdownAPI) record(event string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *shutdownAPI) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

// ended records how a stream's end reached the API and answers it.
func (s *shutdownAPI) ended(stream string, err error) {
	if errors.Is(err, io.EOF) {
		s.record(stream + " half-closed")
	} else {
		s.record(stream + " reset")
	}
	time.Sleep(50 * time.Millisecond)
	s.record(stream + " answered")
}

func (s *shutdownAPI) CommandStream(stream v1.AgentCommand_CommandStreamServer) error {
	s.record("command_stream opened")
	// The agent takes the API's first message as the stream's acceptance.
	if err := stream.Send(&v1.Command{Id: "server-ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}); err != nil {
		return err
	}
	for {
		if _, err := stream.Recv(); err != nil {
			s.ended("command_stream", err)
			return nil
		}
	}
}

func (s *shutdownAPI) ReportChanges(stream v1.AgentCommand_ReportChangesServer) error {
	s.record("report_changes opened")
	// A report-v2 API answers the opening with its capabilities.
	if err := stream.Send(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability}}); err != nil {
		return err
	}
	for {
		changeSet, err := stream.Recv()
		if err != nil {
			s.ended("report_changes", err)
			return nil
		}
		// Each report fits one frame here; its receipt follows.
		if err := stream.Send(&v1.ChangeResponse{Status: "ack", MessageId: changeSet.GetMetadata().GetMessageId()}); err != nil {
			return err
		}
		s.readyOnce.Do(func() { close(s.ready) })
	}
}

func (s *shutdownAPI) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }
func (s *shutdownAPI) HandleRPC(context.Context, stats.RPCStats)                       {}
func (s *shutdownAPI) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (s *shutdownAPI) HandleConn(_ context.Context, event stats.ConnStats) {
	if _, ok := event.(*stats.ConnEnd); ok {
		s.record("connection closed")
	}
}

// Lifecycle step 6 and criterion 12 of agent-connection: however the run ends
// (a signal, an exit the agent requests, a failed run), the ordered shutdown
// half-closes the command stream, waits for the API's answer, does the same
// with the report stream, and only then cancels the run and closes the
// connection. The API gives the identity lease up on that end alone; a reset
// reads to it, and to a gateway, like a lost connection.
func TestOrderedShutdownHalfClosesBothStreamsBeforeTheConnection(t *testing.T) {
	ends := []string{
		"command_stream half-closed", "command_stream answered",
		"report_changes half-closed", "report_changes answered",
	}
	for _, tc := range []struct {
		name string
		code int
		// end ends the run once both streams are up; it returns the error
		// the run returns.
		end  func(stop context.CancelFunc, a *Agent, ctx context.Context) error
		want []string
	}{
		{"signal", exitCodeOK, func(stop context.CancelFunc, _ *Agent, ctx context.Context) error {
			stop()
			<-ctx.Done()
			return ctx.Err()
		}, append(append([]string(nil), ends...), "run cancelled", "connection closed")},
		{"exit request", exitCodeRestart, func(_ context.CancelFunc, a *Agent, ctx context.Context) error {
			a.requestOrderedRestart(exitAPIShutdownNotification, "server shutting down")
			<-ctx.Done()
			return ctx.Err()
		}, append(append([]string(nil), ends...), "run cancelled", "connection closed")},
		{"failed run", exitCodeFailure, func(context.CancelFunc, *Agent, context.Context) error {
			return errors.New("run loop failed")
		}, append(append([]string(nil), ends...), "connection closed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &shutdownAPI{ready: make(chan struct{})}
			listener := bufconn.Listen(1 << 20)
			server := grpc.NewServer(grpc.StatsHandler(api))
			v1.RegisterAgentCommandServer(server, api)
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(func() { server.Stop(); listener.Close() })

			entryDeps := defaultMainDependencies()
			stubMainPipeline(t, entryDeps, nil)
			cfg, err := entryDeps.mainLoadConfig()
			require.NoError(t, err)
			cfg.ShutdownTimeout = 5 * time.Second
			signalCtx, stop := context.WithCancel(context.Background())
			defer stop()
			entryDeps.mainNotifyContext = func(context.Context, ...os.Signal) (context.Context, context.CancelFunc) {
				return signalCtx, stop
			}
			entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
				return newTestAgent(t, withInMemoryAPI(listener), withConfig(func(agentCfg *config.Config) { agentCfg.ShutdownTimeout = cfg.ShutdownTimeout })), nil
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
				err := tc.end(stop, a, ctx)
				if ctx.Err() != nil {
					api.record("run cancelled")
				}
				return err
			}

			require.Equal(t, tc.code, runMainWithDependencies(entryDeps))
			require.Eventually(t, func() bool { return len(api.recorded()) >= len(tc.want)+2 }, 5*time.Second, 10*time.Millisecond)
			got := api.recorded()
			require.ElementsMatch(t, []string{"command_stream opened", "report_changes opened"}, got[:2], "each stream opens once and is never reopened")
			require.Equal(t, tc.want, got[2:])
		})
	}
}
