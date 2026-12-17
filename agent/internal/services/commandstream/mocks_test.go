package commandstream

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/saas"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// processCommand runs cmd as a command built by the test, not received by the
// stream reader: it has no monotonic local result deadline, so only its
// wall-clock result_deadline_unix_milli counts.
func (cp *CommandProcessor) processCommand(cmd *v1.Command) {
	cp.processReceived(receivedCommand{cmd: cmd})
}

// withoutPolicyGate turns the management-policy gate off on a dispatcher
// built for a handler test that does not exercise the policy. Every
// dispatcher is built with the gate on (NewCommandDispatcher) and production
// never turns it off.
func withoutPolicyGate(d *CommandDispatcher) *CommandDispatcher {
	d.policy.require = false
	return d
}

// speedUpReconnector swaps the reconnector's backoff/cooldown for
// millisecond-scale values so reconnection tests don't sleep for real.
func speedUpReconnector(sm *StreamManager) {
	sm.reconnector.Policy = retry.Policy{Backoff: retry.Backoff{Initial: time.Millisecond, Max: 2 * time.Millisecond, Multiplier: 1.1}, Attempts: 2}
	sm.reconnector.Cooldown = time.Millisecond
}

// testTokens is the token source of the test connections saas.Dial builds:
// it hands out one token and records the rejections it is told of.
type testTokens struct {
	token    string
	rejected atomic.Int32
}

func (s *testTokens) GetToken(context.Context) (string, error) { return s.token, nil }
func (s *testTokens) RejectToken(_ string, err error) {
	if status.Code(err) == codes.Unauthenticated {
		s.rejected.Add(1)
	}
}

// dialBufconn is the agent's API connection (saas.Dial, with its
// interceptors) to a test server on listener, authenticated with tokens.
func dialBufconn(t *testing.T, listener *bufconn.Listener, tokens *testTokens) *grpc.ClientConn {
	t.Helper()
	client, err := saas.Dial("bufnet", false, nil, tokens,
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client.Conn()
}

// switchClient is the client of a StreamManager a test installs its own
// streams on (installStream): a manager keeps the client it was built with,
// so the test switches the client behind it. testStreamManager builds every
// manager on one; its zero value has no client behind it.
type switchClient struct {
	v1.AgentCommandClient // ReportChanges and ShipLogs: never called here
	mu                    sync.Mutex
	current               v1.AgentCommandClient
}

func (c *switchClient) get() v1.AgentCommandClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.current
}

// set puts client behind c and returns the one it replaced.
func (c *switchClient) set(client v1.AgentCommandClient) v1.AgentCommandClient {
	c.mu.Lock()
	defer c.mu.Unlock()
	previous := c.current
	c.current = client
	return previous
}

func (c *switchClient) CommandStream(ctx context.Context, opts ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	return c.get().CommandStream(ctx, opts...)
}

func (c *switchClient) SubmitCommandResult(ctx context.Context, in *v1.CommandResult, opts ...grpc.CallOption) (*v1.CommandResultReceipt, error) {
	return c.get().SubmitCommandResult(ctx, in, opts...)
}

// installStream opens stream on sm through its manager's Open, the one way
// production installs a stream, and returns the stream Open installed. sm,
// built on a switchClient, keeps the client it had behind it.
func installStream(t *testing.T, sm *StreamManager, stream v1.AgentCommand_CommandStreamClient) v1.AgentCommand_CommandStreamClient {
	t.Helper()
	switched, ok := sm.client.(*switchClient)
	if !ok {
		t.Fatalf("installStream needs a manager built on a *switchClient, not %T", sm.client)
	}
	previous := switched.set(&mockAgentCommandClient{stream: stream})
	defer switched.set(previous)
	installed, err := sm.mgr.Open(context.Background())
	if err != nil {
		t.Errorf("open the test stream: %v", err)
	}
	return installed
}

// mockAgentCommandClient returns a configured CommandStream fake.
type mockAgentCommandClient struct {
	v1.AgentCommandClient
	stream      v1.AgentCommand_CommandStreamClient
	streamErr   error
	streamCalls int
}

func (m *mockAgentCommandClient) CommandStream(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	m.streamCalls++
	if m.streamErr != nil {
		return nil, m.streamErr
	}
	// Hand the per-stream context to the fake so Recv unblocks when the stream is
	// closed, like a real grpc-go stream. Without it the fake blocks forever on
	// its channel and Service.Stop can only finish by timing out its drain wait.
	if s, ok := m.stream.(*bidirectionalCommandStream); ok {
		s.setCtx(ctx)
	}
	return m.stream, nil
}

// bidirectionalCommandStream is a minimal CommandStream fake for Send/Recv tests.
type bidirectionalCommandStream struct {
	v1.AgentCommand_CommandStreamClient

	recvCh    chan *v1.Command
	endCh     chan error // optional: the error the API ends the stream with
	recvErr   error
	recvOnce  bool
	sendErr   error
	failsLeft int // -1 = always fail when sendErr is set; N>0 = fail N times then succeed

	sentMu sync.Mutex
	sent   []*v1.CommandResult

	ctxMu sync.Mutex
	ctx   context.Context // per-stream ctx, set when opened through the mock client
}

func (s *bidirectionalCommandStream) setCtx(ctx context.Context) {
	s.ctxMu.Lock()
	s.ctx = ctx
	s.ctxMu.Unlock()
}

// done returns the per-stream cancellation channel, or nil (blocks forever)
// for a stream that was never opened through the mock client.
func (s *bidirectionalCommandStream) done() <-chan struct{} {
	s.ctxMu.Lock()
	defer s.ctxMu.Unlock()
	if s.ctx == nil {
		return nil
	}
	return s.ctx.Done()
}

func (s *bidirectionalCommandStream) Recv() (*v1.Command, error) {
	if s.recvErr != nil {
		if s.recvOnce {
			return nil, s.recvErr
		}
		s.recvOnce = true
		return nil, s.recvErr
	}
	if s.recvCh == nil {
		time.Sleep(50 * time.Millisecond)
		return nil, io.EOF
	}
	select {
	case cmd, ok := <-s.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return cmd, nil
	case err := <-s.endCh:
		return nil, err
	case <-s.done():
		return nil, status.Error(codes.Canceled, "stream closed")
	}
}

func (s *bidirectionalCommandStream) Send(r *v1.CommandResult) error {
	s.sentMu.Lock()
	defer s.sentMu.Unlock()
	if s.sendErr != nil {
		if s.failsLeft < 0 {
			return s.sendErr
		}
		if s.failsLeft > 0 {
			s.failsLeft--
			return s.sendErr
		}
	}
	s.sent = append(s.sent, r)
	return nil
}

func (s *bidirectionalCommandStream) sentResults() []*v1.CommandResult {
	s.sentMu.Lock()
	defer s.sentMu.Unlock()
	out := make([]*v1.CommandResult, len(s.sent))
	copy(out, s.sent)
	return out
}

// mockStreamSender is the heartbeat tests' only sender fake. The first panics
// sends panic, the next failures sends fail with err (io.EOF when nil), and
// every accepted result is kept in sent.
type mockStreamSender struct {
	mu            sync.Mutex
	err           error
	failures      int
	panics        int
	calls         int
	notifications int
	sent          []*v1.CommandResult
}

func (m *mockStreamSender) SendResult(r *v1.CommandResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.panics > 0 {
		m.panics--
		panic("heartbeat send exploded")
	}
	if m.failures > 0 {
		m.failures--
		if m.err != nil {
			return m.err
		}
		return io.EOF
	}
	m.sent = append(m.sent, r)
	return nil
}

func (m *mockStreamSender) CallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

func (m *mockStreamSender) sentResults() []*v1.CommandResult {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*v1.CommandResult(nil), m.sent...)
}

func (m *mockStreamSender) setSendBehavior(err error, failures int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
	m.failures = failures
}

func (m *mockStreamSender) NotifySendFailure(error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.notifications++
}

func (m *mockStreamSender) NotifyCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.notifications
}

// Fixture adapter; production supplies an explicit generation context.
func (sm *StreamManager) receiveCommands() {
	stream, generation := sm.mgr.Snapshot()
	sm.receiveGeneration(sm.run.get(), stream, generation, func() {})
}
