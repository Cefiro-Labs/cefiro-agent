package failover

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func promoteIndex(r Run) int {
	for i, st := range r.Steps {
		if st.Name == stepPromote {
			return i
		}
	}
	return -1
}

// Criterion 29: a failover whose promote answer was lost and that finishes by
// reconciliation still records when the promote was dispatched, so the failback
// plan names a window for every resync. The dispatch time is a conservative
// bound: the window it gives is never shorter than the real one.
func TestLostPromoteAnswerStillGivesTheDiscardWindow(t *testing.T) {
	fo := protectedFacts()
	fo.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	p, g := planOf(fo, GroupFailover)
	r, err := NewRun(p, fo, g, runIDOfFence, "a", approveFor(p, GuardFence), t0)
	require.NoError(t, err)
	i := promoteIndex(r)
	require.GreaterOrEqual(t, i, 0)
	sentAt := t0.Add(time.Minute)
	r = Sent(r, i, "cmd-p", sentAt)
	shown := failedOverFacts()
	shown.Now = sentAt.Add(time.Minute)
	s := Settle(r, shown)
	require.Equal(t, StepSucceeded, s.Steps[i].Status)
	require.NotNil(t, s.PromotedAt, "a settled promote records its time")
	assert.Equal(t, sentAt, *s.PromotedAt)
}

// A run stored before the fix has no PromotedAt: the failback plan falls back to
// the promote step's own start.
func TestFailbackWindowFromAStoredRunWithoutPromotedAt(t *testing.T) {
	f := failedOverFacts()
	f.Home.Cluster.ObservedAt = ptr(t0)
	f.reportedAfterTheRun()
	started := t0.Add(-2 * time.Hour)
	f.LastRun.PromotedAt = nil
	f.LastRun.Steps = []Step{{Name: stepPromote, Status: StepSucceeded, StartedAt: &started}}
	p, _ := planOf(f, GroupFailback)
	require.NotEmpty(t, p.LossWindows)
	for _, w := range p.LossWindows {
		require.NotNil(t, w.Seconds)
		assert.GreaterOrEqual(t, *w.Seconds, int64(7200))
	}
}

// A PVC name is a DNS subdomain (253 characters), not a label (63): the input
// check that precedes every send accepts what Kubernetes accepts.
func TestClaimNamesTakeTheLengthKubernetesAllows(t *testing.T) {
	of := func(n int) Input {
		return Input{Protocol: Protocol, Claims: []ClaimInput{{Name: strings.Repeat("a", n)}}}
	}
	for _, n := range []int{63, 64, 253} {
		assert.NoError(t, ValidateInput(ActionImageState, of(n)), "a claim of %d characters", n)
	}
	assert.Error(t, ValidateInput(ActionImageState, of(254)))
}
