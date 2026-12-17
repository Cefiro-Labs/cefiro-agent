package commandstream

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// outageAPI refuses CommandStream opens with Unavailable while it is down and
// records every stream it opened.
type outageAPI struct {
	v1.AgentCommandClient
	mu      sync.Mutex
	down    bool
	streams []*bidirectionalCommandStream
}

func (a *outageAPI) setDown(down bool) {
	a.mu.Lock()
	a.down = down
	a.mu.Unlock()
}

func (a *outageAPI) CommandStream(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.down {
		return nil, status.Error(codes.Unavailable, "API unavailable")
	}
	stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command, 1)}
	stream.setCtx(ctx)
	a.streams = append(a.streams, stream)
	return stream, nil
}

func (a *outageAPI) opened() []*bidirectionalCommandStream {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]*bidirectionalCommandStream(nil), a.streams...)
}

// outageFixture is the production StreamManager and HeartbeatManager with the
// default 30s heartbeat and the production reconnect pacing, with the waits of
// a round taken at their full step so the schedule is deterministic. The
// outages below end inside the first round, so no cooldown is waited.
type outageFixture struct {
	api   *outageAPI
	sm    *StreamManager
	hm    *HeartbeatManager
	downs atomic.Int32
}

const outageHeartbeatInterval = 30 * time.Second

func newOutageFixture(t *testing.T) *outageFixture {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	eh := agenterrors.NewErrorHandler(logger)
	ctx, cancel := context.WithCancel(context.Background())
	f := &outageFixture{api: &outageAPI{}}
	f.sm = NewStreamManager(logger, f.api, eh, nil, newRunContext(ctx), outageHeartbeatInterval, commandQueues{})
	f.hm = NewHeartbeatManager(logger, eh, nil, newRunContext(ctx), outageHeartbeatInterval)
	f.hm.SetStreamManager(f.sm)
	group := &background.Group{}
	f.sm.wg, f.hm.wg = group, group
	t.Cleanup(func() { cancel(); f.hm.Stop(); f.sm.CloseStream(); _ = group.Wait(context.Background()) })
	f.sm.reconnector.Policy.Jitter = func(d time.Duration) time.Duration { return d }
	f.sm.reconnector.InitialSpread = -1
	// Each recovery loop the reconnector launches tears the stream down once.
	launch := f.sm.reconnector.Launch
	f.sm.reconnector.Launch = func(fn func()) bool { f.downs.Add(1); return launch(fn) }
	return f
}

// start opens the first stream and its reader as Service.Start does, and
// starts the periodic heartbeat.
func (f *outageFixture) start(t *testing.T) {
	t.Helper()
	require.NoError(t, f.sm.createStream(f.sm.run.get()))
	f.sm.StartReceiving()
	f.hm.Start()
}

// awaitRecovered waits (fake time, at most ten minutes) until a stream is
// installed and no recovery loop is in flight.
func (f *outageFixture) awaitRecovered(t *testing.T) {
	t.Helper()
	for range 600 {
		if f.sm.mgr.Connected() && !f.sm.reconnector.IsReconnecting() {
			synctest.Wait()
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatal("the command stream did not recover")
}

// During an outage no stream is installed, so every heartbeat fails with
// ErrNoStream and every second failure reaches NotifySendFailure. The reconnect
// loop already owns recovery: a trigger there used to bump the reconnector's
// revision and invalidate the loop's next successful open, so the first healthy
// replacement was closed, the round counted as failed, and the agent reopened
// after a cooldown (agent-connection criterion 42).
func TestOutageGivesExactlyOneReconnectOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newOutageFixture(t)
		f.start(t)

		// The API goes away for three minutes: the reader sees EOF and the reconnect
		// loop takes over while heartbeats at 30s, 60s ... 180s find no stream.
		f.api.setDown(true)
		close(f.api.opened()[0].recvCh)
		time.Sleep(3*time.Minute + 5*time.Second)
		f.api.setDown(false)
		f.awaitRecovered(t)

		streams := f.api.opened()
		require.Len(t, streams, 2, "one outage must give exactly one CommandStream open when the API returns")
		assert.Equal(t, int32(1), f.downs.Load(), "the outage is one disconnection, not one per discarded replacement")
		select {
		case <-streams[1].done():
			t.Fatal("the healthy replacement was closed")
		default:
		}
		_, generation := f.sm.mgr.Snapshot()
		f.sm.receiverMu.Lock()
		reading := f.sm.receiverActive && f.sm.receiverGeneration == generation
		f.sm.receiverMu.Unlock()
		assert.True(t, reading, "the replacement has its reader")
	})
}

// The guard above must not remove the heartbeat's safety net: when no recovery
// loop runs and no stream is installed (the loop panicked), two failed
// heartbeats are the only path back, and they still start recovery.
func TestNoStreamWithoutLoopStillTriggersRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newOutageFixture(t)
		reestablish := f.sm.reconnector.Reestablish
		var panicked atomic.Bool
		f.sm.reconnector.Reestablish = func(ctx context.Context) error {
			if panicked.CompareAndSwap(false, true) {
				panic("reconnect loop bug")
			}
			return reestablish(ctx)
		}
		f.start(t)

		close(f.api.opened()[0].recvCh) // A routine disconnect; the loop panics.
		synctest.Wait()
		require.True(t, panicked.Load())
		require.False(t, f.sm.reconnector.IsReconnecting(), "the panicked loop released its guard")
		require.False(t, f.sm.mgr.Connected(), "the dead stream was closed")

		time.Sleep(MaxConsecutiveHeartbeatFailures * outageHeartbeatInterval)
		f.awaitRecovered(t)
		require.Len(t, f.api.opened(), 2, "two failed heartbeats with no stream and no loop reopen the stream")
	})
}

// A send that found no stream is stale once a replacement is installed: it
// must not tear that replacement down.
func TestStaleNoStreamFailureKeepsTheInstalledStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sm := NewStreamManager(slog.Default(), &switchClient{}, nil, nil, newRunContext(ctx), time.Second, commandQueues{})
	installStream(t, sm, &bidirectionalCommandStream{recvCh: make(chan *v1.Command)})

	sm.NotifySendFailure(fmt.Errorf("failed to send result: %w", streamutil.ErrNoStream))

	require.False(t, sm.reconnector.IsReconnecting(), "a stale no-stream failure started recovery")
	require.True(t, sm.mgr.Connected())
}

// The guards above leave the heartbeat's purpose intact: a send wedged on an
// installed stream, with no recovery loop running, still forces a reconnect.
func TestWedgedSendOnInstalledStreamForcesReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sm := NewStreamManager(slog.Default(), &switchClient{}, nil, nil, newRunContext(ctx), time.Second, commandQueues{})
	installStream(t, sm, &bidirectionalCommandStream{recvCh: make(chan *v1.Command)})
	launched := false
	sm.reconnector.Launch = func(func()) bool { launched = true; return false }

	sm.NotifySendFailure(fmt.Errorf("failed to send result: timeout waiting for send turn: %w", context.DeadlineExceeded))

	require.True(t, launched, "a wedged send must hand the stream to the reconnector")
}

// A send failure streamutil does not classify as a stream error is still a
// send-side failure on an installed stream, and still forces a reconnect:
// Manager.Send turns a panic in stream.Send into one, and a stream whose sends
// keep failing that way would otherwise stay installed and mute, its liveness
// kept fresh by the server's pings. Only a superseded send is filtered
// (agent-connection criterion 42).
func TestUnclassifiedSendFailureOnInstalledStreamForcesReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sm := NewStreamManager(slog.Default(), &switchClient{}, nil, nil, newRunContext(ctx), time.Second, commandQueues{})
	installStream(t, sm, &bidirectionalCommandStream{recvCh: make(chan *v1.Command)})
	launched := false
	sm.reconnector.Launch = func(func()) bool { launched = true; return false }
	unclassified := fmt.Errorf("failed to send result: %w", fmt.Errorf("panic in stream send: %v", "nil message"))
	require.False(t, streamutil.IsStreamError(unclassified), "the case under test is an unclassified error")

	sm.NotifySendFailure(unclassified)

	require.True(t, launched, "an unclassified send failure on an installed stream must hand it to the reconnector")
}
