package connection

import (
	"context"
	"testing"
	"time"
)

// storageFaulted is a report stream whose storage fails (IsHealthy is false,
// as reporting.Service says for a stalled receipt) while its transport is
// whatever the probe says.
type storageFaulted struct{ probe }

func (storageFaulted) IsHealthy() bool { return false }

func TestMonitorReportingUsesTransportHealthWithoutRebootingStorageFault(t *testing.T) {
	cm := createTestConnectionMonitor()
	cm.SetServices(nil, storageFaulted{probe{healthy: false}})
	cm.observeReportChanges(context.Background(), true, time.Time{})
	cm.performHealthCheck(context.Background())
	if cm.reportChanges.snapshot().connected {
		t.Fatal("missing receiver was considered connected")
	}
	cm.SetServices(nil, storageFaulted{probe{healthy: true}})
	cm.performHealthCheck(context.Background())
	if !cm.reportChanges.snapshot().connected {
		t.Fatal("storage degradation masked recovered transport")
	}
}

// The reboot-trigger label is one of three values, whatever the failure
// counts, and always names the streams that decided the reboot.
func TestRebootMetricReasonCardinalityIsIndependentOfFailureCount(t *testing.T) {
	cm := createTestConnectionMonitor()
	old := time.Now().Add(-time.Hour)
	labels := map[string]bool{}
	for i := cm.failureThreshold; i <= 1000; i++ {
		for _, state := range [][2]bool{{false, false}, {false, true}, {true, false}} {
			reason, reboot := cm.rebootDecision(
				streamSnapshot{connected: state[0], failures: i, lastFailure: old},
				streamSnapshot{connected: state[1], failures: i * 2, lastFailure: old})
			if !reboot {
				t.Fatalf("no reboot for %v after %d failures", state, i)
			}
			want := map[[2]bool]string{{false, false}: "both_streams_down", {false, true}: "command_stream_down", {true, false}: "report_changes_down"}[state]
			if reason.Label() != want {
				t.Fatalf("%v: label %q, want %q", state, reason.Label(), want)
			}
			labels[reason.Label()] = true
		}
	}
	if len(labels) != 3 {
		t.Fatalf("unbounded reason labels: %d", len(labels))
	}
}
