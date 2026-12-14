package streamutil

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// turnStream counts the Sends that reach it and the most that ran at once.
// A wedged one blocks each Send until its stream context ends, the way a Send
// blocks on a closed HTTP/2 flow-control window; a panicking one panics on its
// first Send.
type turnStream struct {
	grpc.BidiStreamingClient[int, int]
	ctx                 context.Context
	wedged, panics      bool
	entered             chan struct{}
	enteredOnce         sync.Once
	calls, inside, peak atomic.Int32
}

func (s *turnStream) Send(*int) error {
	n := s.inside.Add(1)
	defer s.inside.Add(-1)
	for p := s.peak.Load(); n > p && !s.peak.CompareAndSwap(p, n); p = s.peak.Load() {
	}
	if s.calls.Add(1) == 1 && s.panics {
		panic("nil message")
	}
	if s.entered != nil {
		s.enteredOnce.Do(func() { close(s.entered) })
	}
	if s.wedged {
		<-s.ctx.Done()
		return s.ctx.Err()
	}
	return nil
}

// turnManager installs the given streams in order, each with the context
// Open gives it.
func turnManager(t *testing.T, sendTimeout time.Duration, streams ...*turnStream) *Manager[int, int] {
	t.Helper()
	next := 0
	return NewManager(func(ctx context.Context) (grpc.BidiStreamingClient[int, int], error) {
		if next == len(streams) {
			t.Fatal("unexpected stream open")
		}
		s := streams[next]
		next++
		s.ctx = ctx
		return s, nil
	}, sendTimeout)
}

// Spec: agent-connection.md criterion 50. Sends on a stream never run
// concurrently (grpc-go forbids it), and no sender waits unboundedly for its
// turn: a sender queued behind a wedged Send gives up within the send
// timeout without sending, the wedged Send keeps the turn until it really
// returns, and closing the stream releases it for the replacement.
func TestQueuedSenderBehindWedgedSendIsFenced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const sendTimeout = 30 * time.Second
		wedged := &turnStream{wedged: true, entered: make(chan struct{})}
		replacement := &turnStream{}
		m := turnManager(t, sendTimeout, wedged, replacement)
		_, err := m.Open(t.Context())
		require.NoError(t, err)
		message := 1

		first := make(chan error, 1)
		go func() { first <- m.Send(t.Context(), &message) }()
		<-wedged.entered
		start := time.Now()
		queued := make(chan error, 1)
		go func() { queued <- m.Send(t.Context(), &message) }()

		err = <-queued
		require.ErrorContains(t, err, "timeout waiting for send turn")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, sendTimeout, time.Since(start), "the wait for the turn is bounded by the send timeout")
		err = <-first
		require.ErrorContains(t, err, "timeout sending message")
		require.True(t, IsStreamError(err), "a wedged send is a stream failure its consumer reconnects")

		// Its caller gave up, but the wedged Send is still in flight: the turn
		// stays taken, so a later sender waits again instead of sending
		// concurrently on the same stream.
		require.ErrorContains(t, m.Send(t.Context(), &message), "timeout waiting for send turn")
		require.EqualValues(t, 1, wedged.calls.Load(), "only the wedged Send reached the stream")
		require.EqualValues(t, 1, wedged.peak.Load(), "two Sends ran at once on one stream")

		// Closing the stream cancels its context; the wedged Send returns and
		// gives the turn back, so the replacement sends at once.
		m.Close()
		synctest.Wait()
		_, err = m.Open(t.Context())
		require.NoError(t, err)
		start = time.Now()
		require.NoError(t, m.Send(t.Context(), &message))
		require.Zero(t, time.Since(start), "the closed stream kept the send turn")
		require.EqualValues(t, 1, replacement.calls.Load())
		require.EqualValues(t, 1, wedged.calls.Load())
	})
}

// Spec: agent-connection.md criteria 42 and 50. A panic in stream.Send is
// that Send's error ("panic in stream send"), not a crash of the process, and
// the turn comes back: the next Send proceeds at once. The error is neither
// superseded nor classified, so the consumer still forces a reconnect of the
// installed stream (commandstream's
// TestUnclassifiedSendFailureOnInstalledStreamForcesReconnect).
func TestPanickingSendReturnsErrorAndReleasesTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &turnStream{panics: true}
		m := turnManager(t, time.Second, stream)
		_, err := m.Open(t.Context())
		require.NoError(t, err)
		message := 1

		err = m.Send(t.Context(), &message)
		require.ErrorContains(t, err, "panic in stream send: nil message")
		require.False(t, IsSuperseded(err), "the failure belongs to the installed stream")
		require.False(t, IsStreamError(err))

		start := time.Now()
		require.NoError(t, m.Send(t.Context(), &message), "the panicking Send kept the send turn")
		require.Zero(t, time.Since(start))
		require.EqualValues(t, 2, stream.calls.Load())
		require.EqualValues(t, 1, stream.peak.Load())
	})
}
