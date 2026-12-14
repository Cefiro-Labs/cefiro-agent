package connection

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-connection.md, "connected". With exactly one stream
// up, the restart decision depends only on the stream that is down: its own
// failure count and last failure. The healthy stream's history never decides.
func TestMixedStreamStatesGateOnTheFailingStream(t *testing.T) {
	old := time.Now().Add(-time.Hour)
	recent := time.Now()
	for _, tc := range []struct {
		name                     string
		cmdUp, reportUp          bool
		cmdFailures, repFailures int
		cmdLast, repLast         time.Time
		reboot                   bool
	}{
		{name: "command down past threshold", cmdUp: false, reportUp: true, cmdFailures: 5, cmdLast: old, repLast: recent, reboot: true},
		{name: "command down below threshold", cmdUp: false, reportUp: true, cmdFailures: 1, cmdLast: old, repFailures: 9, repLast: old, reboot: false},
		{name: "command down within cooldown", cmdUp: false, reportUp: true, cmdFailures: 5, cmdLast: recent, repFailures: 9, repLast: old, reboot: false},
		{name: "report down past threshold", cmdUp: true, reportUp: false, repFailures: 5, repLast: old, cmdLast: recent, reboot: true},
		{name: "report down below threshold", cmdUp: true, reportUp: false, repFailures: 1, repLast: old, cmdFailures: 9, cmdLast: old, reboot: false},
		{name: "report down within cooldown", cmdUp: true, reportUp: false, repFailures: 5, repLast: recent, cmdFailures: 9, cmdLast: old, reboot: false},
		{name: "both up never restarts", cmdUp: true, reportUp: true, cmdFailures: 9, repFailures: 9, cmdLast: old, repLast: old, reboot: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm := createTestConnectionMonitor()
			// "recent" must stay inside the cooldown however long the
			// subtests before this one took; the helper's 200ms did not
			// on a loaded host.
			cm.rebootDelay = time.Minute
			got := cm.decides(tc.cmdUp, tc.cmdFailures, tc.cmdLast, tc.reportUp, tc.repFailures, tc.repLast)
			require.Equal(t, tc.reboot, got)
		})
	}
}
