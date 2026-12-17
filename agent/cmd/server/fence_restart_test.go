package main

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/commandstream"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// memoryCommandAPI is the API end of the command stream, in memory: the test
// sends commands and reads the results the agent sends back.
type memoryCommandAPI struct {
	v1.AgentCommandClient
	commands chan *v1.Command
	mu       sync.Mutex
	results  map[string]*v1.CommandResult
}

func newMemoryCommandAPI() *memoryCommandAPI {
	return &memoryCommandAPI{commands: make(chan *v1.Command), results: map[string]*v1.CommandResult{}}
}

// CommandStream opens a stream the API pings every 30 seconds, as the real
// one does, so the agent's receive watchdog never retires it.
func (api *memoryCommandAPI) CommandStream(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				select {
				case api.commands <- &v1.Command{Id: "server-ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return &memoryCommandStream{ctx: ctx, api: api}, nil
}

// SubmitCommandResult keeps a result the agent delivers outside the stream,
// as it does every result that carries a delivery ID.
func (api *memoryCommandAPI) SubmitCommandResult(_ context.Context, r *v1.CommandResult, _ ...grpc.CallOption) (*v1.CommandResultReceipt, error) {
	api.mu.Lock()
	defer api.mu.Unlock()
	api.results[r.GetCommandId()] = r
	return &v1.CommandResultReceipt{DeliveryId: r.GetResultDeliveryId()}, nil
}

// result waits for the agent's result for id.
func (api *memoryCommandAPI) result(t *testing.T, id string) *v1.CommandResult {
	t.Helper()
	for deadline := time.Now().Add(time.Hour); time.Now().Before(deadline); time.Sleep(time.Second) {
		api.mu.Lock()
		r := api.results[id]
		api.mu.Unlock()
		if r != nil {
			return r
		}
	}
	t.Fatalf("no result for %s", id)
	return nil
}

type memoryCommandStream struct {
	v1.AgentCommand_CommandStreamClient
	ctx context.Context
	api *memoryCommandAPI
}

func (s *memoryCommandStream) Recv() (*v1.Command, error) {
	select {
	case cmd := <-s.api.commands:
		return cmd, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

// Send keeps the last result for each command ID; it never blocks, as the
// agent's send turn must not wait on the test.
func (s *memoryCommandStream) Send(r *v1.CommandResult) error {
	s.api.mu.Lock()
	defer s.api.mu.Unlock()
	s.api.results[r.GetCommandId()] = r
	return nil
}

func (s *memoryCommandStream) CloseSend() error             { return nil }
func (s *memoryCommandStream) Context() context.Context     { return s.ctx }
func (s *memoryCommandStream) Header() (metadata.MD, error) { return metadata.MD{}, nil }
func (s *memoryCommandStream) Trailer() metadata.MD         { return metadata.MD{} }

// wedgedDeletes is a Kubernetes client whose guarded deletes ignore their
// context until released, like a call the client library never times out.
type wedgedDeletes struct {
	kube.CommandResourceManager
	entered chan struct{}
	release chan struct{}
}

func (w *wedgedDeletes) DeleteResourceIfUID(context.Context, schema.GroupVersionKind, string, string, string, string, bool) error {
	w.entered <- struct{}{}
	<-w.release
	return nil
}

// imperativePodDelete is a guarded Pod delete under an imperative policy
// revision, with a result delivery ID and budget as the API stamps them: its
// result is delivered over SubmitCommandResult, which a restart that ends the
// stream does not stop.
func imperativePodDelete(id string, revision int64) *v1.Command {
	return &v1.Command{Id: id, ManagementMode: "imperative", PolicyRevision: revision,
		ResultDeliveryId: "delivery-" + id, ResultRetryBudgetMillis: (5 * time.Minute).Milliseconds(),
		Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource:    &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "apps", Name: "web-0"},
			ExpectedUid: "4f9c2a5e-web-0",
		}}}
}

// Spec: agent-self-termination.md criterion 2 and the exit table;
// agent-mutation-lifecycle.md criterion 29. Each restart the command stream
// asks for reaches the exit with its own reason, through the callbacks the
// agent installs (wireCommandStreamCallbacks) on a real command stream
// service. A leaked handler fence exits 3 with handler_fence_leaked; it used
// to borrow the API shutdown callback and exit as api_shutdown_notification.
// The API's notification carries the API's reason once; it used to read
// "api shutdown notification: <reason>" after the reason that already says so.
func TestLeakedFenceRestartExitsWithOwnReason(t *testing.T) {
	for _, tc := range []struct {
		name string
		// trigger drives the API side until the agent asks for its restart.
		trigger func(t *testing.T, api *memoryCommandAPI, k8s *wedgedDeletes)
		want    exitOutcome
	}{
		{"leaked handler fence", func(t *testing.T, api *memoryCommandAPI, k8s *wedgedDeletes) {
			api.commands <- imperativePodDelete("write-1", 1)
			<-k8s.entered // The delete ignores its context from here on.
			require.True(t, strings.HasPrefix(api.result(t, "write-1").GetErrorResponse().GetError(), "command abandoned by agent after "),
				"the handler is abandoned at its bound")
			time.Sleep(5 * time.Minute)
			api.commands <- imperativePodDelete("write-2", 2)
			require.Contains(t, api.result(t, "write-2").GetErrorResponse().GetError(), "earlier Kubernetes write",
				"the newer revision's write is refused at the fence")
		}, exitOutcome{code: exitCodeRestart, reason: exitReason("handler_fence_leaked"), detail: "abandoned command handlers block a management policy revision"}},
		{"API shutdown notification", func(t *testing.T, api *memoryCommandAPI, _ *wedgedDeletes) {
			// The API's grace period (30 s, as it sends) lets the acknowledgment
			// out before the restart ends the stream.
			api.commands <- &v1.Command{Id: "shutdown", Payload: &v1.Command_ShutdownNotification{ShutdownNotification: &v1.ShutdownNotification{Reason: "server shutting down", GracePeriodSeconds: 30}}}
			require.NotNil(t, api.result(t, "shutdown").GetShutdownAcknowledgment())
		}, exitOutcome{code: exitCodeRestart, reason: exitAPIShutdownNotification, detail: "server shutting down"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := minimalTestConfig()
				cfg.PodNamespace = "cefiro-storage-agent"
				api := newMemoryCommandAPI()
				k8s := &wedgedDeletes{
					CommandResourceManager: newFakeResourceManagerForCeph(t),
					entered:                make(chan struct{}),
					release:                make(chan struct{}),
				}
				// As NewAgent wires it: the shutdown callback is a NewService
				// argument, and the policy gate is on by construction.
				var a *Agent
				svc := commandstream.NewService(testLogger(), api, testErrorHandler(t),
					testMetricsCollector(t), cfg, commandstream.ServiceResources{ResourceManager: k8s},
					func(reason string) { a.onAPIShutdownNotification(reason) })
				a = &Agent{config: cfg, logger: testLogger(), commandStreamService: svc}
				// The restart ends the run: both streams, then the service context.
				restarting := a.serviceContext().Done()
				a.wireCommandStreamCallbacks()

				ctx, cancel := context.WithCancel(context.Background())
				require.NoError(t, svc.Start(ctx))
				defer func() {
					cancel()
					close(k8s.release)
					_ = svc.StopContext(context.Background())
				}()

				tc.trigger(t, api, k8s)
				select {
				case <-restarting:
				case <-time.After(time.Hour):
					t.Fatal("the agent never asked for its restart")
				}
				got := a.requestedExit()
				require.NotNil(t, got)
				require.Equal(t, tc.want, *got)
			})
		})
	}
}
