// Package streamutil owns the mechanics shared by the agent's two long-lived
// bidirectional gRPC streams (CommandStream and ReportChanges): open,
// serialized timeout-bounded send, close-by-cancel, the shutdown's
// half-close (End), disconnect classification, and the guarded reconnect
// loop. commandstream and reporting used to carry private copies of all of
// this and they drifted apart — fixes landed on one copy and not the other
// (the wedged-send timeout existed only in reporting; cross-reconnect resend
// only in commandstream). Domain logic (heartbeats, command dispatch, change
// queues) stays in the owning packages.
package streamutil

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrNoStream is returned by Send when no stream is currently installed. This
// is a normal transient state during the window between a disconnect and the
// reconnect completing, so it classifies as an expected disconnect.
var ErrNoStream = errors.New("stream is not available")

// ErrSuperseded identifies an operation belonging to a retired stream. Its
// failure must not tear down a replacement that is already installed. This
// package owns that invariant: it is not a stream error (IsStreamError), and the
// Reconnector's NoteDown and RecordOpenFailure ignore it, so a consumer that
// reports it changes neither the down reason nor an activation in flight.
var ErrSuperseded = errors.New("stream generation superseded")

// IsSuperseded reports whether err belongs to a retired stream generation
// (ErrSuperseded). A consumer deciding whether a failure may touch the
// installed stream asks this, rather than whether the failure is classified:
// an unclassified failure on the installed stream is still that stream's.
func IsSuperseded(err error) bool {
	return errors.Is(err, ErrSuperseded)
}

// IsExpectedDisconnect reports whether err is an ordinary stream teardown
// (server restart, rolling deploy, idle LB cutoff) rather than a genuine fault.
// Both streams multiplex over one persistent ClientConn, so a single conn blip
// surfaces as code = Unavailable ("error reading from server: EOF") on every
// reconnect — these must not be logged as ERROR or routed through the
// high-severity (stack-trace) error handler.
func IsExpectedDisconnect(err error) bool {
	if err == nil {
		return false
	}
	if agentwire.IsRenewalRequired(err) {
		return true
	}
	if errors.Is(err, ErrNoStream) || errors.Is(err, ErrSuperseded) || errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
		return true
	}
	switch status.Code(err) {
	case codes.Canceled, codes.Unavailable:
		return true
	}
	return false
}

// IsIdentityConflict reports whether the server rejected the connection
// because another live agent instance holds this identity (a cloned
// credentials secret, accidental replicas>1, or a zombie pod). Deterministic
// until the owning instance disappears, so callers retry slowly instead of
// hammering.
func IsIdentityConflict(err error) bool {
	return status.Code(err) == codes.AlreadyExists
}

// IsStreamError reports whether a send/receive failure is stream-level — the
// stream is unusable and must be reconnected — as opposed to a payload-level
// error. Classifies by error identity and gRPC status codes, never substring
// matching: the old string checks missed the wedged-send timeout
// (context.DeadlineExceeded), leaving a dead stream dropping messages silently.
// A retired stream's failure (ErrSuperseded) is not one: that stream is already
// gone, and reconnecting would tear down its replacement.
func IsStreamError(err error) bool {
	if err == nil || IsSuperseded(err) {
		return false
	}
	if IsExpectedDisconnect(err) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Internal, codes.Unauthenticated:
		return true
	}
	return false
}

// Manager owns one live bidirectional stream: open, serialized
// timeout-bounded send, and safe close. Req/Res are the protobuf message types
// (e.g. Manager[v1.CommandResult, v1.Command] for CommandStream). The agent's
// connection authenticates every stream it opens (saas.Dial: a bearer token
// of the stream's own, and an Unauthenticated answer rejects exactly that
// token) and sets the instance identity; the manager attaches neither.
type Manager[Req any, Res any] struct {
	open        func(ctx context.Context) (grpc.BidiStreamingClient[Req, Res], error)
	sendTimeout time.Duration

	stream grpc.BidiStreamingClient[Req, Res]
	// streamCancel cancels the per-stream context created in Open. Close cancels
	// instead of calling CloseSend(): grpc-go forbids CloseSend concurrently with
	// an in-flight Send (the wedged-send timeout path leaves exactly that), while
	// cancelling the stream context is always safe and also unblocks a wedged
	// Send, releasing the send turn.
	streamCancel context.CancelFunc
	streamMu     sync.RWMutex
	generation   uint64
	openEpoch    uint64
	// sendSem serializes Send() across all producer goroutines. A capacity-1
	// channel rather than a Mutex so that WAITING for the turn is selectable:
	// with a mutex, sendTimeout bounded only the sender whose Send was in flight
	// while everyone queued behind it (result drainer, heartbeats) blocked
	// unboundedly and uninterruptibly — not even SIGTERM freed them.
	sendSem chan struct{}
	// ending is set when End starts and closed when it has finished; no stream
	// opens from then on. Guarded by streamMu.
	ending chan struct{}
}

// NewManager builds a Manager. open performs the raw stream call (e.g.
// client.CommandStream). sendTimeout bounds each Send; 0 disables the bound.
func NewManager[Req any, Res any](
	open func(ctx context.Context) (grpc.BidiStreamingClient[Req, Res], error),
	sendTimeout time.Duration,
) *Manager[Req, Res] {
	return &Manager[Req, Res]{
		open:        open,
		sendTimeout: sendTimeout,
		sendSem:     make(chan struct{}, 1),
	}
}

// Open establishes a new stream and installs it as current,
// tearing down any prior stream that was never closed. The returned stream is
// for Recv loops; sends go through Send so they stay serialized.
func (m *Manager[Req, Res]) Open(ctx context.Context) (grpc.BidiStreamingClient[Req, Res], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.streamMu.Lock()
	if m.ending != nil {
		m.streamMu.Unlock()
		return nil, ErrSuperseded
	}
	m.openEpoch++
	opening := m.openEpoch
	m.streamMu.Unlock()

	// A long-lived per-stream context (no deadline) that Close cancels to tear
	// the stream down safely. The bearer token and the instance identity,
	// which lets the API refuse a second process with the same credentials
	// (ALREADY_EXISTS) instead of evicting us, are set by the connection's
	// interceptors (saas.Dial).
	streamCtx, cancel := context.WithCancel(ctx)

	stream, err := m.open(streamCtx)
	if err != nil {
		cancel()
		return nil, err
	}
	stream = &ownedStream[Req, Res]{BidiStreamingClient: stream, ctx: streamCtx, ended: make(chan struct{})}

	m.streamMu.Lock()
	if opening != m.openEpoch || ctx.Err() != nil {
		m.streamMu.Unlock()
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, ErrSuperseded
	}
	m.generation++
	if m.streamCancel != nil {
		// Defensive: kill any prior stream that was never closed.
		m.streamCancel()
	}
	m.stream = stream
	m.streamCancel = cancel
	m.streamMu.Unlock()

	return stream, nil
}

// ownedStream is an installed stream as End needs it: its own context, and
// whether its reader has seen the end.
type ownedStream[Req any, Res any] struct {
	grpc.BidiStreamingClient[Req, Res]
	// ctx is the stream's own context, cancelled by Close.
	ctx context.Context
	// ended is closed once a Recv returned an error: the stream is over.
	ended     chan struct{}
	endedOnce sync.Once
}

func (s *ownedStream[Req, Res]) Recv() (*Res, error) {
	message, err := s.BidiStreamingClient.Recv()
	if err != nil {
		s.endedOnce.Do(func() { close(s.ended) })
	}
	return message, err
}

// Close tears down the current stream by cancelling its context (safe even
// with a Send in flight — see the streamCancel field doc). Idempotent.
func (m *Manager[Req, Res]) Close() {
	m.streamMu.Lock()
	defer m.streamMu.Unlock()
	m.openEpoch++
	m.generation++

	if m.streamCancel != nil {
		m.streamCancel()
		m.streamCancel = nil
	}
	m.stream = nil
}

// End ends the stream for good from this side, the one way the API takes as
// the agent leaving (it then gives the identity lease up; agent-connection
// criterion 12): a reset, which Close does, reads to the API, and to any
// gateway in front of it, like a lost connection. End takes the send turn, so
// no Send is in flight, and keeps it, so nothing is sent afterwards; it
// half-closes the stream, waits until the API has ended it (the stream's
// reader sees the end) or ctx is done, and closes it. No stream opens
// afterwards. Readers check Ending to treat that end as the shutdown's, not as
// a disconnect. A later call waits for the first.
func (m *Manager[Req, Res]) End(ctx context.Context) {
	m.streamMu.Lock()
	if ending := m.ending; ending != nil {
		m.streamMu.Unlock()
		select {
		case <-ending:
		case <-ctx.Done():
		}
		return
	}
	ending := make(chan struct{})
	m.ending = ending
	m.openEpoch++ // an Open in flight does not install its stream
	stream, _ := m.stream.(*ownedStream[Req, Res])
	m.streamMu.Unlock()
	defer close(ending)
	defer m.Close()
	if stream == nil {
		return
	}
	select {
	case m.sendSem <- struct{}{}:
	case <-stream.ctx.Done():
		return
	case <-ctx.Done():
		return
	}
	if stream.CloseSend() != nil {
		return
	}
	select {
	case <-stream.ended:
	case <-stream.ctx.Done():
	case <-ctx.Done():
	}
}

// Ending reports whether End has started.
func (m *Manager[Req, Res]) Ending() bool {
	m.streamMu.RLock()
	defer m.streamMu.RUnlock()
	return m.ending != nil
}

// Snapshot identifies the installed stream so a retired reader cannot follow
// a replacement or clear its ownership.
func (m *Manager[Req, Res]) Snapshot() (grpc.BidiStreamingClient[Req, Res], uint64) {
	m.streamMu.RLock()
	defer m.streamMu.RUnlock()
	return m.stream, m.generation
}
func (m *Manager[Req, Res]) IsCurrentGeneration(generation uint64) bool {
	m.streamMu.RLock()
	defer m.streamMu.RUnlock()
	return m.generation == generation
}

// Send sends one message on the current stream, serialized against every other
// sender. Returns ErrNoStream when no stream is installed. sendTimeout (and the
// caller's ctx) bounds the WHOLE call — waiting for the turn included — so a
// wedged send in front of you can no longer block you forever.
func (m *Manager[Req, Res]) Send(ctx context.Context, msg *Req) error {
	sendCtx := ctx
	if m.sendTimeout > 0 {
		var cancel context.CancelFunc
		sendCtx, cancel = context.WithTimeout(ctx, m.sendTimeout)
		defer cancel()
	}

	if err := sendCtx.Err(); err != nil {
		return err
	}

	// Take the send turn, but never uninterruptibly: the whole point of the
	// timeout is that no sender is stuck behind a wedged connection.
	select {
	case m.sendSem <- struct{}{}:
	case <-sendCtx.Done():
		return fmt.Errorf("timeout waiting for send turn: %w", sendCtx.Err())
	}

	if err := sendCtx.Err(); err != nil {
		<-m.sendSem
		return err
	}
	stream, generation := m.Snapshot()

	if stream == nil {
		<-m.sendSem
		return ErrNoStream
	}

	// Run the actual Send in a goroutine so the caller can return on timeout.
	// CRITICAL: the send turn is released by the goroutine only after
	// stream.Send has actually returned — NOT when this function returns. gRPC
	// forbids concurrent Send on a single stream, so releasing it on the timeout
	// path while Send was still in flight would let the next Send run
	// concurrently and corrupt/panic the stream. Holding it until Send completes
	// makes the next sender wait (bounded) until it is safe; on a genuinely
	// wedged connection the blocked Send unblocks when the stream is closed by
	// the reconnect path (or by gRPC keepalive).
	errCh := make(chan error, 1)
	go func() {
		defer func() { <-m.sendSem }()
		// The old synchronous path let the caller's recover catch a panicking
		// Send; in a goroutine that protection is gone and a panic would kill
		// the process. Convert it to an error instead.
		defer func() {
			if r := recover(); r != nil {
				metrics.CountPanic("streamutil", "send")
				errCh <- fmt.Errorf("panic in stream send: %v", r)
			}
		}()
		errCh <- stream.Send(msg) // buffered chan: never blocks
	}()

	select {
	case err := <-errCh:
		if !m.IsCurrentGeneration(generation) {
			return ErrSuperseded
		}
		if err != nil {
			return fmt.Errorf("stream send failed: %w", err)
		}
		return nil
	case <-sendCtx.Done():
		if !m.IsCurrentGeneration(generation) {
			return ErrSuperseded
		}
		return fmt.Errorf("timeout sending message: %w", sendCtx.Err())
	}
}

// Connected reports whether a live stream generation is installed.
func (m *Manager[Req, Res]) Connected() bool {
	m.streamMu.RLock()
	defer m.streamMu.RUnlock()
	return m.stream != nil
}
