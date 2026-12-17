package commandstream

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReceiveCommands_DeliversCommand(t *testing.T) {
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	mc, _ := metrics.NewCollector(prometheus.NewRegistry())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cmdCh := make(chan receivedCommand, 1)
	sm := NewStreamManager(logger, &switchClient{}, eh, mc, newRunContext(ctx), time.Second, commandQueues{})
	sm.commandChan, sm.lanes.results = cmdCh, make(chan outgoingResult, 1)

	recvCh := make(chan *v1.Command, 1)
	recvCh <- &v1.Command{Id: "cmd-1", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
	close(recvCh)

	installStream(t, sm, &bidirectionalCommandStream{recvCh: recvCh})

	go sm.receiveCommands()

	select {
	case got := <-cmdCh:
		assert.Equal(t, "cmd-1", got.cmd.Id)
	case <-time.After(2 * time.Second):
		t.Fatal("command was not delivered to processor channel")
	}
}

// TestReceiveCommands_NilStreamTriggersReconnect pins the fix for a silent exit:
// with no stream installed the receive loop must exit AND report a disconnect,
// otherwise a race between two reconnect rounds can leave a running service with
// no reader at all, with nothing to restart it.
func TestReceiveCommands_NilStreamTriggersReconnect(t *testing.T) {
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command)}
	sm := NewStreamManager(logger, &mockAgentCommandClient{stream: stream}, eh, nil, newRunContext(ctx), time.Second, commandQueues{})
	speedUpReconnector(sm)

	done := make(chan struct{})
	go func() {
		sm.receiveCommands()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("receiveCommands did not exit on nil stream")
	}
	require.False(t, sm.reconnector.DownSince().IsZero(), "the stream was recorded down for the connection monitor")
}

func TestReceiveCommands_ExpectedDisconnectTriggersReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.Default()
		eh := agenterrors.NewErrorHandler(logger)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sm := NewStreamManager(logger, &switchClient{}, eh, nil, newRunContext(ctx), time.Millisecond, commandQueues{})
		var launches atomic.Int32
		sm.reconnector.Launch = func(func()) bool { launches.Add(1); return false }
		installStream(t, sm, &bidirectionalCommandStream{recvErr: io.EOF, recvOnce: true})

		sm.receiveCommands()
		synctest.Wait()
		require.EqualValues(t, 1, launches.Load(), "an ordinary disconnect did not start recovery")
		require.ErrorIs(t, sm.reconnector.LastDownErr(), io.EOF)
		require.False(t, sm.reconnector.DownSince().IsZero())
	})
}

func TestHandleReceiveError_DuplicateGuard(t *testing.T) {
	logger := slog.Default()
	ctx, cancel := context.WithCancel(context.Background())
	sm := NewStreamManager(logger, nil, nil, nil, newRunContext(ctx), time.Second, commandQueues{})
	sm.wg = &background.Group{}
	defer func() { cancel(); _ = sm.wg.Wait(context.Background()) }()

	// Occupy the reconnector with a blocked recovery loop, then verify a
	// duplicate receive error doesn't spawn a second one.
	blocked := make(chan struct{})
	var launches atomic.Int32
	sm.reconnector.Launch = func(fn func()) bool { launches.Add(1); return goTracked(sm.wg, fn) }
	sm.reconnector.Reestablish = func(ctx context.Context) error { <-blocked; return ctx.Err() }
	require.True(t, sm.reconnector.Trigger(ctx, nil))

	sm.handleReceiveError(context.Background(), true, io.EOF)

	require.EqualValues(t, 1, launches.Load(), "a receive error during a recovery in flight launched a second loop")
	assert.True(t, sm.reconnector.IsReconnecting())
	cancel()
	close(blocked)
}

// The reconnector's initial spread runs on synctest's fake clock.
func TestReconnector_Success(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.Default()
		eh := agenterrors.NewErrorHandler(logger)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command)}
		client := &mockAgentCommandClient{stream: stream}
		sm := NewStreamManager(logger, client, eh, nil, newRunContext(ctx), time.Second, commandQueues{})
		sm.wg = &background.Group{}
		defer func() { cancel(); sm.CloseStream(); _ = sm.wg.Wait(context.Background()) }()
		speedUpReconnector(sm)

		var reconnected atomic.Int32
		sm.streamAccepted = func() { reconnected.Add(1) }

		require.True(t, sm.reconnector.Trigger(ctx, nil))
		stream.recvCh <- &v1.Command{Id: "accepted", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}
		synctest.Wait()
		require.EqualValues(t, 1, reconnected.Load(), "reconnection did not complete")
		// The stream is accepted while the generation guard is still held;
		// once the bubble is idle that activation has finished.
		require.False(t, sm.reconnector.IsReconnecting())
	})
}

func TestReceiveCommands_UnexpectedDisconnectAndCloseError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.Default()
		eh := agenterrors.NewErrorHandler(logger)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sm := NewStreamManager(logger, &switchClient{}, eh, nil, newRunContext(ctx), time.Millisecond, commandQueues{})
		var launches atomic.Int32
		sm.reconnector.Launch = func(func()) bool { launches.Add(1); return false }
		installStream(t, sm, &bidirectionalCommandStream{recvErr: status.Error(codes.Internal, "boom"), recvOnce: true})

		sm.receiveCommands()
		synctest.Wait()
		// An error that is not a disconnect still hands the stream to the
		// reconnector, once, and is kept as the reason it went down.
		require.EqualValues(t, 1, launches.Load(), "an unexpected receive error did not start recovery")
		require.Equal(t, codes.Internal, status.Code(sm.reconnector.LastDownErr()))
	})
}

// A recovered panic on the reader must hand the stream to the reconnector like
// a receive error. Returning quietly left the stream installed and writable with
// nobody reading it: heartbeats kept succeeding, so nothing else noticed, and
// every command timed out until the connection monitor restarted the pod
// (agent-connection criterion 43).
func TestReceiveCommands_PanicWithErrorHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.Default()
		eh := agenterrors.NewErrorHandler(logger)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sm := NewStreamManager(logger, &switchClient{}, eh, nil, newRunContext(ctx), time.Second, commandQueues{})
		sm.reconnector.Reestablish = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		installStream(t, sm, panicRecvStream{})
		done := make(chan struct{})
		go func() { sm.receiveCommands(); close(done) }()
		<-done // The panic is recovered and the reader returns...
		synctest.Wait()
		// ...after handing the unread stream to the reconnector.
		require.True(t, sm.reconnector.IsReconnecting(), "a reader panic must start recovery")
		require.False(t, sm.reconnector.DownSince().IsZero(), "the connection monitor finds the stream down")
		require.False(t, sm.mgr.Connected(), "the unread stream is closed")
		require.ErrorContains(t, sm.reconnector.LastDownErr(), "receive commands panic")
		cancel()
		synctest.Wait()
	})
}

// gatedPanicStream panics in Recv once released.
type gatedPanicStream struct {
	v1.AgentCommand_CommandStreamClient
	entered, release chan struct{}
}

func (s *gatedPanicStream) Recv() (*v1.Command, error) {
	close(s.entered)
	<-s.release
	panic("retired reader bug")
}

// A panic in a reader whose generation was already replaced belongs to the
// retired stream: it must neither close the replacement nor touch the
// reconnector's state (a NoteDown would invalidate a replacement still
// activating).
func TestRetiredReaderPanicKeepsTheReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.Default()
		eh := agenterrors.NewErrorHandler(logger)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sm := NewStreamManager(logger, &switchClient{}, eh, nil, newRunContext(ctx), time.Second, commandQueues{})
		retired := &gatedPanicStream{entered: make(chan struct{}), release: make(chan struct{})}
		installStream(t, sm, retired)
		_, generation := sm.mgr.Snapshot()
		done := make(chan struct{})
		go func() { sm.receiveGeneration(ctx, retired, generation, func() {}); close(done) }()
		<-retired.entered
		replacement := installStream(t, sm, &bidirectionalCommandStream{recvCh: make(chan *v1.Command)})
		close(retired.release)
		<-done
		synctest.Wait()

		require.False(t, sm.reconnector.IsReconnecting(), "a retired reader's panic started recovery")
		require.Zero(t, sm.reconnector.DownSince(), "nor records the replacement down")
		installed, _ := sm.mgr.Snapshot()
		require.Same(t, replacement, installed, "the replacement stays installed")
		require.NoError(t, sm.reconnector.LastDownErr(), "a retired reader's panic is not the replacement's down reason")
	})
}
