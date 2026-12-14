package connection

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStopContextFencesMonitorUntilHealthProbeDrains(t *testing.T) {
	cm := createTestConnectionMonitor()
	cm.checkInterval = time.Millisecond
	// The probe parks every health check until release is closed and counts
	// them. entered is signalled without blocking so a probe can never wedge
	// the monitor loop on a full channel (that would look like a drain timeout).
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var calls atomic.Int32
	cm.SetServices(probe{onProbe: func() {
		calls.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}}, nil)
	require.NoError(t, cm.Start(context.Background()))
	<-entered
	// The probe is parked, so the monitor cannot drain before this deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, cm.StopContext(ctx), context.DeadlineExceeded)
	require.ErrorIs(t, cm.Start(context.Background()), errMonitorStopped, "no Start while the stopped loop drains")
	close(release)
	// Generous bound: draining needs only the released probe to return.
	doneCtx, doneCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer doneCancel()
	require.NoError(t, cm.StopContext(doneCtx))
	// Ticks queued while the probe was parked must not start checks after Stop.
	require.Equal(t, int32(1), calls.Load())
}
