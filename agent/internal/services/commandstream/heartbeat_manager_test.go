package commandstream

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testHeartbeatManager(t *testing.T, interval time.Duration) *HeartbeatManager {
	t.Helper()
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	return NewHeartbeatManager(logger, eh, nil, newRunContext(context.Background()), interval)
}

func TestHeartbeatManager_StartStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hm := testHeartbeatManager(t, 20*time.Millisecond)
		sender := &mockStreamSender{}
		hm.SetStreamManager(sender)

		hm.Start()
		time.Sleep(20 * time.Millisecond) // One interval: the first tick fires.
		synctest.Wait()
		require.Positive(t, sender.CallCount(), "a heartbeat is sent every interval")

		hm.Stop()
		synctest.Wait() // The sender goroutine has observed the cancellation and exited.
		before := sender.CallCount()
		time.Sleep(10 * 20 * time.Millisecond) // Ten more intervals.
		synctest.Wait()
		assert.Equal(t, before, sender.CallCount(), "heartbeats should stop after Stop()")
	})
}

// A second Start warns and returns: one ticker, one heartbeat per interval.
func TestHeartbeatManager_DoubleStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 20 * time.Millisecond
		hm := testHeartbeatManager(t, interval)
		sender := &mockStreamSender{}
		hm.SetStreamManager(sender)
		hm.Start()
		hm.Start()
		defer hm.Stop()
		time.Sleep(3 * interval)
		synctest.Wait()
		require.Equal(t, 3, sender.CallCount(), "a second Start spawned a second heartbeat loop")
	})
}

// The heartbeat loop runs under the run context current at Start, read through
// the holder it shares with the service: cancelling that context ends it.
func TestHeartbeatManager_RunsUnderTheRunContextAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 20 * time.Millisecond
		hm := testHeartbeatManager(t, interval)
		sender := &mockStreamSender{}
		hm.SetStreamManager(sender)
		ctx, cancel := context.WithCancel(context.Background())
		hm.run.set(ctx)
		hm.Start()
		defer hm.Stop()
		time.Sleep(interval)
		synctest.Wait()
		require.Equal(t, 1, sender.CallCount())

		cancel()
		synctest.Wait()
		time.Sleep(3 * interval)
		synctest.Wait()
		require.Equal(t, 1, sender.CallCount(), "the loop outlived its run context")
	})
}

func TestHeartbeatManager_SendResultPayload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hm := testHeartbeatManager(t, 15*time.Millisecond)
		sender := &mockStreamSender{}
		hm.SetStreamManager(sender)
		hm.Start()
		time.Sleep(15 * time.Millisecond)
		synctest.Wait()
		sent := sender.sentResults()
		require.Len(t, sent, 1)
		require.Equal(t, CommandIDHeartbeat, sent[0].CommandId, "the first tick sends a heartbeat result")
		require.NotNil(t, sent[0].GetHeartbeat())
		hm.Stop()
	})
}

// The send side of the stream has no other way to reach the reconnector: stream
// liveness is refreshed by Recv only, so a wedged Send (API stopped reading,
// HTTP/2 window closed) leaves the agent permanently mute while the server's
// periodic ping keeps it looking healthy. Exactly MaxConsecutiveHeartbeatFailures
// failures must hand off exactly once — the reconnector's guard makes repeats
// no-ops, but a per-tick trigger would be noise.
func TestHeartbeatManager_ConsecutiveFailuresTriggerOneReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 5 * time.Millisecond
		hm := testHeartbeatManager(t, interval)
		sender := &mockStreamSender{err: io.EOF, failures: MaxConsecutiveHeartbeatFailures}
		hm.SetStreamManager(sender)

		hm.Start()
		defer hm.Stop()

		time.Sleep(MaxConsecutiveHeartbeatFailures * interval) // Exactly the failing ticks.
		synctest.Wait()
		require.Equal(t, MaxConsecutiveHeartbeatFailures, sender.CallCount())
		require.Equal(t, 1, sender.NotifyCount(), "consecutive heartbeat failures must hand off to the reconnector")

		// Sends succeed again from here: the counter resets, so no further handoff.
		time.Sleep((MaxConsecutiveHeartbeatFailures + 5) * interval)
		synctest.Wait()
		require.GreaterOrEqual(t, sender.CallCount(), MaxConsecutiveHeartbeatFailures+5)
		assert.Equal(t, 1, sender.NotifyCount(), "successful heartbeats must not re-trigger reconnection")
	})
}

func TestHeartbeatManager_ConsecutiveFailuresAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Millisecond
		hm := testHeartbeatManager(t, interval)
		sender := &mockStreamSender{err: io.EOF, failures: 5}
		hm.SetStreamManager(sender)
		hm.Start()
		time.Sleep((MaxConsecutiveHeartbeatFailures + 1) * interval)
		synctest.Wait()
		require.GreaterOrEqual(t, sender.CallCount(), MaxConsecutiveHeartbeatFailures+1)

		sender.setSendBehavior(nil, 0)
		time.Sleep(interval)
		synctest.Wait()
		require.GreaterOrEqual(t, sender.CallCount(), MaxConsecutiveHeartbeatFailures+2)
		hm.Stop()
	})
}

// A sent heartbeat and a failed one are each counted in their own series.
func TestHeartbeatManager_RecordsMetrics(t *testing.T) {
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	mc, g := metricstest.New(t)
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Millisecond
		hm := NewHeartbeatManager(logger, eh, mc, newRunContext(context.Background()), interval)
		sender := &mockStreamSender{err: io.EOF, failures: 1}
		hm.SetStreamManager(sender)
		hm.Start()
		defer hm.Stop()
		time.Sleep(2 * interval) // Two ticks: the first fails, the second is sent.
		synctest.Wait()
		require.Equal(t, 2, sender.CallCount())

		require.EqualValues(t, 1, g.Counter("cefiro_storage_agent_connection_heartbeats_total"), "sent heartbeats")
		require.EqualValues(t, 1, g.Counter("cefiro_storage_agent_connection_heartbeat_failures_total"), "failed heartbeats")
	})
}
