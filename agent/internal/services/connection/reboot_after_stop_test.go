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

// forceRebootConditions drives both tracked connections past the failure
// threshold and the reboot cooldown, so decides says yes.
func forceRebootConditions(t *testing.T, cm *ConnectionMonitor) {
	t.Helper()
	past := time.Now().Add(-time.Hour)
	for _, cs := range []*ConnectionState{cm.commandStream, cm.reportChanges} {
		cs.mu.Lock()
		cs.Connected = false
		cs.FailureCount = cm.failureThreshold + 1
		cs.LastFailure = past
		cs.mu.Unlock()
	}
}

// inFlightCheck starts cm on the fake clock with both streams past the reboot
// conditions and its first health check parked in the command stream's
// health read until the returned release is called.
func inFlightCheck(t *testing.T, cm *ConnectionMonitor) (release func()) {
	t.Helper()
	cm.checkInterval = time.Second
	forceRebootConditions(t, cm)
	parked, unpark := make(chan struct{}), make(chan struct{})
	var reads atomic.Int32
	cm.SetServices(probe{onProbe: func() {
		if reads.Add(1) == 1 {
			close(parked)
			<-unpark
		}
	}}, nil)
	require.NoError(t, cm.Start(context.Background()))
	time.Sleep(cm.checkInterval)
	<-parked
	return func() { close(unpark) }
}

// Spec: agent-connection.md criterion 59. Shutdown stops this monitor. A
// health check already in flight when the stop lands must not still restart
// the pod: a restart requested during Shutdown outranks the signal
// (classifyExit), so it would turn a SIGTERM exit 0 into exit 3, and the
// reboot callback takes no context, so nothing downstream would notice the
// cancellation on its own. The check reads the loop's context, which the stop
// cancels.
func TestPerformHealthCheck_NoRebootAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cm := createTestConnectionMonitor()
		var rebooted atomic.Bool
		cm.SetRebootCallback(func(string) { rebooted.Store(true) })
		release := inFlightCheck(t, cm)

		stopped := make(chan error, 1)
		go func() { stopped <- cm.StopContext(context.Background()) }()
		synctest.Wait() // the stop cancelled the loop and waits for the check
		release()
		require.NoError(t, <-stopped)

		assert.False(t, rebooted.Load(), "a stopped monitor must not still restart the pod")
	})
}

// The same in-flight check on a RUNNING monitor must still reboot —
// otherwise the guard above would have silently disabled the feature.
func TestPerformHealthCheck_RebootsWhileRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cm := createTestConnectionMonitor()
		var rebooted atomic.Bool
		cm.SetRebootCallback(func(string) { rebooted.Store(true) })
		release := inFlightCheck(t, cm)

		release()
		synctest.Wait()
		assert.True(t, rebooted.Load(), "a running monitor must still trigger the ordered reboot")
		require.NoError(t, cm.StopContext(context.Background()))
	})
}
