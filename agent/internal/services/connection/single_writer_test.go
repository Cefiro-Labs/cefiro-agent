package connection

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/require"
)

// tickingMonitor is a monitor with the chart's defaults unless overridden,
// started in the caller's synctest bubble. reboots returns the fake time of
// every reboot it requested, as offsets from its start.
func tickingMonitor(t *testing.T, threshold int, cooldown time.Duration, command CommandStreamHealth, report ReportStreamHealth) (cm *ConnectionMonitor, start time.Time, reboots func() []time.Duration) {
	t.Helper()
	cm = NewConnectionMonitor(slog.New(slog.NewTextHandler(io.Discard, nil)), config.ConnectionMonitorConfig{
		Enabled: true, HealthCheckInterval: 30 * time.Second, FailureThreshold: threshold, RebootCooldownPeriod: cooldown,
	}, nil, nil)
	cm.SetServices(command, report)
	var mu sync.Mutex
	var at []time.Duration
	start = time.Now()
	cm.SetRebootCallback(func(string) {
		mu.Lock()
		defer mu.Unlock()
		at = append(at, time.Since(start))
	})
	require.NoError(t, cm.Start(context.Background()))
	t.Cleanup(func() { _ = cm.StopContext(context.Background()) })
	return cm, start, func() []time.Duration {
		mu.Lock()
		defer mu.Unlock()
		return append([]time.Duration(nil), at...)
	}
}

// at sleeps the bubble until offset from start, just past the check due then.
func at(start time.Time, offset time.Duration) {
	time.Sleep(time.Until(start.Add(offset)) + time.Millisecond)
	synctest.Wait()
}

// Spec: agent-connection.md criterion 17. The monitor counts a stream as up
// only when its service reports it healthy and its reconnector has had it up
// for 30 s (DownSince is zero), the rule the reconnector paces its reopens
// by. A stream that reopens and drops within seconds is down at every check,
// even one that catches it just reopened: the failure count is the number of
// consecutive checks since it first dropped, and the reboot cooldown runs
// from that first drop. The monitor used to count such a stream up at every
// check that caught it healthy (and on every push from its reopen), which
// reset the count and the failure time, so an agent stuck in that loop was
// never restarted.
func TestFlappingStreamCountsAsDownUntilStable(t *testing.T) {
	internal := errors.New("reconnection panic: boom")
	for _, stream := range []string{"command_stream", "report_changes"} {
		// monitored builds the monitor with flapping as this stream's service
		// and the other stream healthy, and returns this stream's state.
		monitored := func(t *testing.T, flapping probe) (func() streamSnapshot, time.Time, func() []time.Duration) {
			command, report := flapping, probe{healthy: true}
			if stream == "report_changes" {
				command, report = probe{healthy: true}, flapping
			}
			cm, start, reboots := tickingMonitor(t, 3, 5*time.Minute, command, report)
			state := cm.commandStream
			if stream == "report_changes" {
				state = cm.reportChanges
			}
			return state.snapshot, start, reboots
		}

		t.Run(stream+": never stable restarts once the cooldown since its first drop passed", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var checks atomic.Int32
				dropped := time.Now()
				snapshot, start, reboots := monitored(t, probe{err: internal, down: dropped, healthyFn: func() bool { return checks.Add(1)%2 == 0 }})

				at(start, 4*30*time.Second) // the first check observes it, three more count it down
				state := snapshot()
				require.False(t, state.connected, "a check caught the stream just reopened")
				require.Equal(t, 3, state.failures, "consecutive checks that found it down")
				require.Equal(t, dropped, state.lastFailure, "the down period starts at the first drop")
				require.Empty(t, reboots())

				at(start, 9*30*time.Second)
				require.Empty(t, reboots(), "inside the cooldown since the first drop")
				at(start, 10*30*time.Second)
				require.Equal(t, []time.Duration{5 * time.Minute}, reboots(), "the first check past the cooldown restarts the agent")
			})
		})

		t.Run(stream+": a stream up for 30 s is up again", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dropped := time.Now()
				var stable atomic.Bool
				snapshot, start, reboots := monitored(t, probe{err: internal,
					healthyFn: func() bool { return time.Since(dropped) >= 2*time.Minute },
					downFn: func() time.Time {
						if stable.Load() {
							return time.Time{}
						}
						return dropped
					}})

				at(start, 4*30*time.Second) // healthy at this check, but reopened less than 30 s ago
				state := snapshot()
				require.False(t, state.connected, "healthy but not stable yet")
				require.Equal(t, 3, state.failures)

				stable.Store(true) // its reconnector has had it up 30 s
				at(start, 5*30*time.Second)
				state = snapshot()
				require.True(t, state.connected)
				require.Zero(t, state.failures)
				require.Empty(t, reboots())
			})
		})
	}
}

// Spec: agent-connection.md criterion 17 and the Configuration surface
// (failure_threshold). The health check is the only writer of a stream's
// state, so the failure count is exactly the number of consecutive checks
// that found it down: a restart fires at the check that reaches the
// threshold, once the cooldown since the stream went down (its reconnector's
// DownSince) has passed, never at an earlier check and never later than the
// first check past both. A push from the stream's reconnect path used to
// count as a failure of its own, so the restart could fire a check early.
func TestRestartFiresWithinOneIntervalOfThreshold(t *testing.T) {
	const drop = 75 * time.Second // between the checks at 60 s and 90 s
	internal := errors.New("receive commands panic: boom")
	for _, tc := range []struct {
		name     string
		cooldown time.Duration
		restart  time.Duration
	}{
		// Checks at 90, 120 and 150 s find it down; the cooldown passed at 76 s.
		{"the threshold decides", time.Second, 150 * time.Second},
		// The cooldown runs from the drop, not from the first check that found
		// it: it passes at 75 s + 5m10s = 385 s, and the next check is at
		// 390 s (from the check at 90 s it would pass at 400 s).
		{"the cooldown decides", 5*time.Minute + 10*time.Second, 390 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				begin := time.Now()
				command := probe{err: internal,
					healthyFn: func() bool { return time.Since(begin) < drop },
					downFn: func() time.Time {
						if time.Since(begin) < drop {
							return time.Time{}
						}
						return begin.Add(drop)
					}}
				_, start, reboots := tickingMonitor(t, 3, tc.cooldown, command, probe{healthy: true})

				at(start, tc.restart-30*time.Second)
				require.Empty(t, reboots(), "restarted a check early")
				at(start, tc.restart)
				got := reboots()
				require.NotEmpty(t, got, "no restart at the first check past the threshold and the cooldown")
				require.Equal(t, tc.restart, got[0])
			})
		})
	}
}
