package main

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// scriptedCommandClient opens scriptedCommandStream, handing it the stream's
// context so Recv ends when the agent closes the stream.
type scriptedCommandClient struct {
	v1.AgentCommandClient
	stream *scriptedCommandStream
}

func (c *scriptedCommandClient) CommandStream(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	c.stream.mu.Lock()
	c.stream.ctx = ctx
	c.stream.mu.Unlock()
	return c.stream, nil
}

// scriptedCommandStream returns the commands the test queues and records
// every result the agent sends.
type scriptedCommandStream struct {
	v1.AgentCommand_CommandStreamClient
	recv       chan *v1.Command
	mu         sync.Mutex
	ctx        context.Context
	sent       []*v1.CommandResult
	halfClosed chan struct{} // closed by CloseSend; nil until then
}

func (s *scriptedCommandStream) Recv() (*v1.Command, error) {
	s.mu.Lock()
	ctx := s.ctx
	if s.halfClosed == nil {
		s.halfClosed = make(chan struct{})
	}
	halfClosed := s.halfClosed
	s.mu.Unlock()
	select {
	case cmd := <-s.recv:
		return cmd, nil
	case <-halfClosed:
		return nil, io.EOF // the API ends the stream the agent half-closed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// CloseSend is the agent's half-close (an exit ends both streams first); the
// API answers by ending the stream.
func (s *scriptedCommandStream) CloseSend() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.halfClosed == nil {
		s.halfClosed = make(chan struct{})
	}
	select {
	case <-s.halfClosed:
	default:
		close(s.halfClosed)
	}
	return nil
}

func (s *scriptedCommandStream) Send(result *v1.CommandResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, result)
	return nil
}

func (s *scriptedCommandStream) result(commandID string) *v1.CommandResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, result := range s.sent {
		if result.GetCommandId() == commandID {
			return result
		}
	}
	return nil
}

// Spec: agent-commands criteria 8 and 9, agent-self-termination criteria 2
// and 10. The agent NewAgent builds needs no further wiring: its command
// stream refuses a Kubernetes write without an effective imperative policy
// before any handler, and an API shutdown notification dispatched on that
// stream ends it through the ordered restart (exit 3,
// api_shutdown_notification, the API's reason as the detail), never a bare
// process exit.
func TestAgentWiresPolicyGateAndShutdownCallback(t *testing.T) {
	stream := &scriptedCommandStream{recv: make(chan *v1.Command, 2)}
	a := newTestAgent(t, withCommandClient(&scriptedCommandClient{stream: stream}))
	ctx := a.serviceContext()
	require.NoError(t, a.commandStreamService.Start(ctx))
	defer func() { _ = a.commandStreamService.StopContext(context.Background()) }()

	stream.recv <- &v1.Command{Id: "unstamped", Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{
		Yaml: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: probe\n  namespace: default\n"}}}
	var refused *v1.CommandResult
	require.Eventually(t, func() bool { refused = stream.result("unstamped"); return refused != nil }, 10*time.Second, 10*time.Millisecond)
	require.Contains(t, refused.GetErrorResponse().GetError(), "GITOPS_EXECUTION_DISABLED")
	require.True(t, refused.MutationNotStarted, "refused before any handler: nothing ran")

	stream.recv <- &v1.Command{Id: "shutdown", Payload: &v1.Command_ShutdownNotification{ShutdownNotification: &v1.ShutdownNotification{Reason: "rolling update"}}}
	require.Eventually(t, func() bool { return ctx.Err() != nil }, 10*time.Second, 10*time.Millisecond, "the notification cancels the run loop")
	exit := a.requestedExit()
	require.NotNil(t, exit)
	require.Equal(t, exitOutcome{code: exitCodeRestart, reason: exitAPIShutdownNotification, detail: "rolling update"}, *exit)
}

// Spec: agent-self-termination.md, "every exit after configuration logs
// exactly one exit_reason record". Only this package ends the process: main's
// mount probe mode, and mainExit, which receives the code once the ordered
// shutdown has logged it. An exit anywhere else would skip the ordered
// shutdown, the exit_reason record and the termination message.
func TestOnlyCmdServerCallsOsExit(t *testing.T) {
	var found []string
	for _, root := range []string{".", "../../internal"} {
		require.NoError(t, filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			imported := map[string]string{}
			for _, spec := range file.Imports {
				importPath, _ := strconv.Unquote(spec.Path.Value)
				if importPath != "os" && importPath != "syscall" {
					continue
				}
				name := importPath
				if spec.Name != nil {
					name = spec.Name.Name
				}
				imported[name] = importPath
			}
			ast.Inspect(file, func(n ast.Node) bool {
				selector, ok := n.(*ast.SelectorExpr)
				if !ok || selector.Sel.Name != "Exit" {
					return true
				}
				if pkg, ok := selector.X.(*ast.Ident); ok && imported[pkg.Name] != "" {
					found = append(found, filepath.ToSlash(path)+": "+imported[pkg.Name]+".Exit")
				}
				return true
			})
			return nil
		}))
	}
	require.ElementsMatch(t, []string{"main.go: os.Exit", "run_main.go: os.Exit"}, found)
}
