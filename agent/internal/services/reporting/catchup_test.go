package reporting

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeTimers struct {
	now   time.Time
	delay []time.Duration
	fire  []func()
}

func (f *fakeTimers) catchUp() *policyCatchUp {
	c := newPolicyCatchUp()
	c.now = func() time.Time { return f.now }
	c.schedule = func(d time.Duration, fn func()) { f.delay = append(f.delay, d); f.fire = append(f.fire, fn) }
	return c
}

// Spec: agent-kinds-and-outbox criterion 68. A burst of refusals schedules one
// catch-up; a refusal after a catch-up schedules the next, later one, and an
// episode runs at most three.
func TestPolicyCatchUpIsCoalescedAndBounded(t *testing.T) {
	f := &fakeTimers{now: time.Unix(1000, 0)}
	c := f.catchUp()
	runs := 0
	run := func() { runs++ }
	for i := 0; i < 28; i++ {
		c.refused(run)
	}
	require.Equal(t, []time.Duration{15 * time.Second}, f.delay)
	for i := 0; i < 4; i++ {
		if i < len(f.fire) {
			f.fire[i]()
		}
		f.now = f.now.Add(time.Minute)
		c.refused(run) // the catch-up's own reports are refused again
	}
	require.Equal(t, 3, runs)
	require.Equal(t, []time.Duration{15 * time.Second, 45 * time.Second, 2 * time.Minute}, f.delay)
}

// Spec: agent-kinds-and-outbox criterion 68. After 15 quiet minutes a refusal
// opens a new episode with the short first delay.
func TestPolicyCatchUpNewEpisodeAfterQuiet(t *testing.T) {
	f := &fakeTimers{now: time.Unix(1000, 0)}
	c := f.catchUp()
	for i := 0; i < 3; i++ {
		c.refused(func() {})
		f.fire[i]()
	}
	c.refused(func() {})
	require.Len(t, f.delay, 3)
	f.now = f.now.Add(policyCatchUpQuiet + time.Second)
	c.refused(func() {})
	require.Len(t, f.delay, 4)
	require.Equal(t, 15*time.Second, f.delay[3])
}

// Spec: agent-kinds-and-outbox criterion 68. The catch-up asks for a RADOS
// resync (with the full scan) only while the service runs.
func TestCatchUpRequestsRadosResyncOnlyWhileRunning(t *testing.T) {
	svc := testReportingService(t)
	f := &fakeTimers{now: time.Unix(1000, 0)}
	svc.catchUp = f.catchUp()
	resyncs := 0
	svc.radosResync = func() { resyncs++ }
	svc.catchUpAfterPolicyRejection()
	require.Len(t, f.fire, 1)
	f.fire[0]()
	require.Equal(t, 0, resyncs)
	svc.running = true
	defer func() { svc.running = false }()
	f.now = f.now.Add(time.Minute)
	svc.catchUpAfterPolicyRejection()
	require.Len(t, f.fire, 2)
	f.fire[1]()
	require.Equal(t, 1, resyncs)
}

// Spec: agent-kinds-and-outbox criterion 68. Only a policy_rejected receipt
// calls for a catch-up.
func TestOnlyPolicyRejectedCallsForCatchUp(t *testing.T) {
	svc := testReportingService(t)
	f := &fakeTimers{now: time.Unix(1000, 0)}
	svc.catchUp = f.catchUp()
	svc.responseHandler.onResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: "a"})
	svc.responseHandler.onResponse(&v1.ChangeResponse{Status: agentwire.StatusRejected, MessageId: "b"})
	require.Empty(t, f.fire)
	svc.responseHandler.onResponse(&v1.ChangeResponse{Status: agentwire.StatusPolicyRejected, MessageId: "c"})
	require.Len(t, f.fire, 1)
}
