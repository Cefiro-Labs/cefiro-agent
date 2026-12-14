package connection

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Without a callback a reboot decision is only logged; with one, the callback
// gets the detail. It returns nothing: it only records the restart request.
func TestTriggerOrderedReboot_NoCallbackThenCallback(t *testing.T) {
	monitor := createTestConnectionMonitor()
	monitor.triggerOrderedReboot(context.Background(), commandStreamDown, "no callback")

	var reasons []string
	monitor.SetRebootCallback(func(reason string) { reasons = append(reasons, reason) })
	monitor.triggerOrderedReboot(context.Background(), commandStreamDown, "ok reboot")
	assert.Equal(t, []string{"ok reboot"}, reasons)
}

// A panic in one health check is recorded and the watchdog keeps ticking.
// The recover used to wrap the whole loop: the first panic ended it while
// the monitor still reported running, so no later failure could restart the
// agent.
func TestMonitorLoopSurvivesHealthCheckPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		monitor := createTestConnectionMonitor()
		monitor.checkInterval = time.Second
		var calls atomic.Int32
		monitor.SetServices(probe{healthy: true, onProbe: func() {
			if calls.Add(1) == 1 {
				panic("health check panic")
			}
		}}, nil)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); monitor.monitorLoop(ctx) }()

		time.Sleep(time.Second + time.Millisecond)
		synctest.Wait()
		require.EqualValues(t, 1, calls.Load(), "the first check panicked")
		select {
		case <-done:
			t.Fatal("a health-check panic ended the monitor loop")
		default:
		}

		time.Sleep(time.Second)
		synctest.Wait()
		assert.EqualValues(t, 2, calls.Load(), "the next tick ran")
		assert.True(t, monitor.commandStream.snapshot().connected, "the next tick observed the healthy stream")

		cancel()
		<-done
	})
}

// The monitor is single-use (agent-connection criterion 39): a Start after
// Stop is refused and runs no more checks; a repeated Stop joins the same
// drain. A restart goes through process exit.
func TestConnectionMonitorStartAfterStopFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		monitor := createTestConnectionMonitor()
		monitor.checkInterval = time.Second
		var probes atomic.Int32
		monitor.SetServices(probe{healthy: true, onProbe: func() { probes.Add(1) }}, nil)

		require.NoError(t, monitor.Start(context.Background()))
		require.NoError(t, monitor.Start(context.Background()), "a repeated Start while running is a no-op")
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 1, probes.Load())

		require.NoError(t, monitor.StopContext(context.Background()))
		require.ErrorIs(t, monitor.Start(context.Background()), errMonitorStopped)
		require.NoError(t, monitor.StopContext(context.Background()), "a repeated Stop joins the same drain")
		time.Sleep(10 * time.Second)
		synctest.Wait()
		assert.EqualValues(t, 1, probes.Load(), "a refused Start runs no check")
	})
}

// A Stop before Start refuses a later Start too: Shutdown can run before the
// connected session started the monitor.
func TestConnectionMonitorStopBeforeStartRefusesStart(t *testing.T) {
	monitor := createTestConnectionMonitor()
	require.NoError(t, monitor.StopContext(context.Background()))
	require.ErrorIs(t, monitor.Start(context.Background()), errMonitorStopped)
}
