package nodemaintenance

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// stepToDraining starts and runs the cordon step.
func stepToDraining(h *harness) *nodemaint.Status {
	st := h.startOp()
	st = h.step(st)
	require.Equal(h.t, nodemaint.PhaseDraining, st.Phase)
	return st
}

// Criterion 14.
func TestEvictionsCarryTheUIDAndNothingIsEverDeleted(t *testing.T) {
	h := newHarness(t)
	h.toReady()
	require.Len(t, h.evict, 4)
	for _, e := range h.evict {
		require.Equal(t, e.ns+"-"+e.name+"-uid", string(e.uid), "the precondition is the pod's UID")
	}
	require.Zero(t, h.deletes)
	for _, a := range h.k.Actions() {
		require.NotEqual(t, "delete", a.GetVerb())
		require.NotEqual(t, "delete-collection", a.GetVerb())
	}
}

func TestADisruptionBudgetDefersThePodAndTheStepEvictsTheNextOne(t *testing.T) {
	h := newHarness(t)
	h.workload("apps", "web-1")
	h.pdb("apps", "web-budget", map[string]string{"app": "web"}, 1)
	h.evictHook = func(e evictionRecord) error {
		if e.name == "web-0" {
			return apierrors.NewTooManyRequests("disruption budget", 1)
		}
		return nil
	}
	st := stepToDraining(h)
	st = h.step(st)
	require.Empty(t, st.Blockers)
	require.Equal(t, []string{"apps/web-0", "apps/web-1"}, h.evictedNames())
	require.True(t, h.podExists("apps", "web-0"))
	require.False(t, h.podExists("apps", "web-1"))
	require.Equal(t, []nodemaint.Deferral{{Pod: "apps/web-0", Budget: "web-budget"}}, st.Drain.Deferred)
	require.Equal(t, 1, st.Drain.Evicted, "a deferred pod is not recorded as evicted")
	require.NotContains(t, h.journalOf().Evicted, h.pod0UID("apps", "web-0"))

	// Once the budget allows it, the pod goes and the deferral is gone.
	h.evictHook = nil
	st = h.step(st)
	require.Empty(t, st.Drain.Deferred)
	require.False(t, h.podExists("apps", "web-0"))
}

// Ten pods held by budgets do not keep the eleventh from being tried: the next step puts the deferred ones last.
func TestPodsDeferredByBudgetsDoNotStarveTheNextAdmissiblePod(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < nodemaint.MaxEvictionsPerStep; i++ {
		h.workload("apps", fmt.Sprintf("b-%02d", i))
	}
	h.workload("apps", "z-ok")
	h.evictHook = func(e evictionRecord) error {
		if e.name != "z-ok" {
			return apierrors.NewTooManyRequests("budget", 1)
		}
		return nil
	}
	st := stepToDraining(h)
	st = h.step(st)
	require.True(t, h.podExists("apps", "z-ok"), "the first step only reached the first ten pods")
	h.step(st)
	require.False(t, h.podExists("apps", "z-ok"), "the second step tries the pod the first one never reached")
}

// Audit 2026-11-19 A03: more pods held by budgets than one step tries do not alternate in two blocks of ten while an
// admissible pod behind them waits: the deferrals of the whole round are kept, so every candidate gets a turn.
func TestAudit1119A03TwentyDeferredStarveTheTwentyFirst(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < 2*nodemaint.MaxEvictionsPerStep; i++ {
		h.workload("apps", fmt.Sprintf("b-%02d", i))
	}
	h.workload("apps", "z-ok")
	h.evictHook = func(e evictionRecord) error {
		if e.name != "z-ok" {
			return apierrors.NewTooManyRequests("budget", 1)
		}
		return nil
	}
	st := stepToDraining(h)
	for i := 0; i < 3; i++ {
		st = h.step(st)
	}
	require.False(t, h.podExists("apps", "z-ok"), "the twenty-first pod is tried within three steps")
}

// A pod a budget deferred is evaluated again when its turn comes round, so a budget that opens releases it.
func TestAudit1119A03ADeferredPodIsEvaluatedAgainWhenItsBudgetChanges(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < 2*nodemaint.MaxEvictionsPerStep; i++ {
		h.workload("apps", fmt.Sprintf("b-%02d", i))
	}
	open := false
	h.evictHook = func(e evictionRecord) error {
		if open && e.name == "b-15" {
			return nil
		}
		return apierrors.NewTooManyRequests("budget", 1)
	}
	st := stepToDraining(h)
	st = h.step(st)
	st = h.step(st)
	require.True(t, h.podExists("apps", "b-15"))
	open = true
	for i := 0; i < 3 && h.podExists("apps", "b-15"); i++ {
		st = h.step(st)
	}
	require.False(t, h.podExists("apps", "b-15"), "its budget opened and the pod went")
	for _, d := range st.Drain.Deferred {
		require.NotEqual(t, "apps/b-15", d.Pod)
	}
}

func (h *harness) pod0UID(ns, name string) (uid types.UID) {
	return types.UID(ns + "-" + name + "-uid")
}

func TestEvictionAnswers404And409And403And5xx(t *testing.T) {
	t.Run("404 records the pod as gone", func(t *testing.T) {
		h := newHarness(t)
		h.evictHook = func(evictionRecord) error {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "web-0")
		}
		st := h.step(stepToDraining(h))
		require.Empty(t, st.Blockers)
		require.Equal(t, 1, st.Drain.Evicted)
		require.Contains(t, h.journalOf().Evicted, h.pod0UID("apps", "web-0"))
	})
	t.Run("409 is re-observed by the next step", func(t *testing.T) {
		h := newHarness(t)
		h.evictHook = func(e evictionRecord) error {
			if e.name == "web-0" {
				return apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, "web-0", nil)
			}
			return nil
		}
		st := h.step(stepToDraining(h))
		require.Empty(t, st.Blockers)
		require.Zero(t, st.Drain.Evicted)
		require.Empty(t, st.Drain.Deferred)
		require.True(t, h.podExists("apps", "web-0"))
	})
	long := strings.Repeat("x", 400)
	for name, answer := range map[string]error{
		"403": apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "web-0", fmt.Errorf("%s", long)),
		"500": apierrors.NewInternalError(fmt.Errorf("%s", long)),
		"503": apierrors.NewServiceUnavailable(long),
	} {
		t.Run(name+" blocks with the server's message, at most 256 characters", func(t *testing.T) {
			h := newHarness(t)
			h.evictHook = func(evictionRecord) error { return answer }
			st := h.step(stepToDraining(h))
			require.Len(t, st.Blockers, 1)
			require.Contains(t, st.Blockers[0], "apps/web-0")
			require.Contains(t, st.Blockers[0], strings.Repeat("x", 100))
			require.NotContains(t, st.Blockers[0], strings.Repeat("x", 257))
			require.Contains(t, st.Blockers[0], "no forced deletion")
			require.Len(t, h.evict, 1, "the step stops at the failure")
			// A blocked step is not replayed.
			before := len(h.evict)
			h.step(st)
			require.Len(t, h.evict, before)
		})
	}
}

// Criterion 15.
func TestDrainNeverEvictsALaterGroupWhileAnEarlierPodRemains(t *testing.T) {
	h := newHarness(t)
	h.lingering = true
	st := stepToDraining(h)
	for i := 0; i < 6; i++ {
		st = h.step(st)
	}
	// web-0 is terminating: nothing of a later group went.
	require.Equal(t, []string{"apps/web-0"}, h.evictedNames())
	require.Equal(t, 1, st.Drain.Terminating)
	h.release()
	st = h.step(st)
	require.Equal(t, []string{"apps/web-0", "rook/rook-ceph-mgr-a-x"}, h.evictedNames())
	st = h.step(st) // the manager is terminating: the OSD waits
	require.Len(t, h.evict, 2)
	h.release()
	h.step(st)
	require.Equal(t, "rook/rook-ceph-osd-0-x", h.evictedNames()[2])
	for _, e := range h.evict {
		require.False(t, e.earlierGroupLeft, "%s/%s", e.ns, e.name)
	}
}

func TestDrainEvictsAtMostTenPodsPerStepInNamespaceAndNameOrder(t *testing.T) {
	h := newHarness(t)
	for i := 0; i < 25; i++ {
		h.workload("apps", fmt.Sprintf("job-%02d", i))
	}
	h.workload("aaa", "first")
	st := stepToDraining(h)
	var perStep []int
	for len(h.evict) < 27 {
		before := len(h.evict)
		st = h.step(st)
		perStep = append(perStep, len(h.evict)-before)
		require.LessOrEqual(t, len(h.evict)-before, nodemaint.MaxEvictionsPerStep)
		require.Less(t, len(perStep), 10)
	}
	require.Equal(t, []int{10, 10, 7}, perStep)
	names := h.evictedNames()[:27]
	require.Equal(t, "aaa/first", names[0])
	require.Equal(t, "apps/job-00", names[1])
	require.IsNonDecreasing(t, names)
	// The first twenty-six are the workloads; web-0 sorts last of them.
	require.Equal(t, "apps/web-0", names[26])
}

func TestTheAgentsOwnPodIsEvictedLastOfItsGroupInAStepOfItsOwn(t *testing.T) {
	h := newHarness(t)
	h.agentPod() // agent/agent-0 sorts before apps/web-0
	h.workload("apps", "web-1")
	st := stepToDraining(h)
	st = h.step(st)
	require.Equal(t, []string{"apps/web-0", "apps/web-1"}, h.evictedNames(), "the agent's pod is not with the others")
	require.True(t, h.podExists(agentNS, agentPod))
	st = h.step(st)
	require.Equal(t, []string{"apps/web-0", "apps/web-1", "agent/agent-0"}, h.evictedNames())
	require.Equal(t, 3, len(h.evict))
	// The next group starts only after the agent's pod is gone, and a
	// replacement controller continues from the journal.
	h.restart()
	h.step(st)
	require.Equal(t, "rook/rook-ceph-mgr-a-x", h.evictedNames()[3])
}

// Criterion 16.
func TestAPodThatArrivedOnTheCordonedNodeIsNeverEvictedAndBlocks(t *testing.T) {
	h := newHarness(t)
	h.lingering = true
	st := h.step(stepToDraining(h)) // the drain began: web-0 is recorded and evicted
	h.workload("apps", "late-0", owner("StatefulSet", "late"))
	st = h.step(st)
	require.Len(t, st.Blockers, 1)
	require.Contains(t, st.Blockers[0], "apps/late-0")
	require.Contains(t, st.Blockers[0], "StatefulSet late")
	require.NotContains(t, h.evictedNames(), "apps/late-0")
	h.release()
	// It stays a blocker after a resume: it is never evicted.
	st, err := h.resume(st)
	require.NoError(t, err)
	st = h.step(st)
	require.NotEmpty(t, st.Blockers)
	for _, name := range h.evictedNames() {
		require.NotEqual(t, "apps/late-0", name)
	}
	require.True(t, h.podExists("apps", "late-0"))
	// A DaemonSet pod or a finished one that appears does not block.
	h.rebuild()
}

// Criterion 17.
func TestFifteenMinutesWithoutProgressStopsBeforeAnyEffectAndResumeRestartsTheClock(t *testing.T) {
	t.Run("draining names the held pods and their budget or termination", func(t *testing.T) {
		h := newHarness(t)
		h.workload("apps", "web-1")
		h.workload("apps", "stuck-0")
		h.pdb("apps", "web-budget", map[string]string{"app": "web"}, 1)
		h.evictHook = func(e evictionRecord) error {
			if e.name == "web-1" {
				return apierrors.NewTooManyRequests("budget", 1)
			}
			return nil
		}
		h.lingering = true
		st := stepToDraining(h)
		st = h.step(st)
		require.Empty(t, st.Blockers)
		h.now = h.now.Add(16 * 60e9)
		before := len(h.evict)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
		require.Contains(t, st.Blockers[0], "apps/web-1 (held by budget web-budget)")
		require.Contains(t, st.Blockers[0], "apps/stuck-0 (stuck terminating)")
		require.Equal(t, before, len(h.evict), "no effect once the limit passed")

		// Resume restarts the clock: the step runs again, and 14 minutes later still does.
		st, err := h.resume(st)
		require.NoError(t, err)
		h.now = h.now.Add(14 * 60e9)
		st = h.step(st)
		require.Empty(t, st.Blockers)
		require.Greater(t, len(h.evict), before)
	})
	t.Run("cordoning", func(t *testing.T) {
		h := newHarness(t)
		st := h.startOp()
		h.now = h.now.Add(16 * 60e9)
		h.k.ClearActions()
		st = h.step(st)
		require.NotEmpty(t, st.Blockers)
		require.Empty(t, h.nodePatches())
	})
	t.Run("progress made restarts the clock", func(t *testing.T) {
		h := newHarness(t)
		h.workload("apps", "web-1")
		st := stepToDraining(h)
		h.now = h.now.Add(14 * 60e9)
		st = h.step(st) // evicts both: progress
		h.now = h.now.Add(14 * 60e9)
		st = h.step(st)
		require.Empty(t, st.Blockers)
	})
}

var _ = metav1.Now
var _ corev1.Pod

func TestFirstDrainUsesTheApprovedUIDsAfterRestart(t *testing.T) {
	h := newHarness(t)
	st := h.startOp()
	h.workload("apps", "unreviewed", noController())
	h.restart()
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseDraining, st.Phase)
	st = h.step(st)
	require.True(t, hasBlocker(st, "apps/unreviewed"))
	require.Empty(t, h.evict)
	require.True(t, h.podExists("apps", "unreviewed"))
}

func TestOlderDrainJournalRequiresANewReviewAndCanStillCancel(t *testing.T) {
	h := newHarness(t)
	st := stepToDraining(h)
	cm, err := h.k.Tracker().Get(cmGVR, agentNS, nodemaint.JournalConfigMap)
	require.NoError(t, err)
	saved := cm.(*corev1.ConfigMap).DeepCopy()
	j := h.journalOf()
	j.Reviewed = false
	raw, err := json.Marshal(j)
	require.NoError(t, err)
	saved.Data[nodemaint.JournalKey] = string(raw)
	require.NoError(t, h.k.Tracker().Update(cmGVR, saved, agentNS))
	h.restart()
	st = h.step(st)
	require.True(t, hasBlocker(st, "cancel and review"))
	require.Empty(t, h.evict)
	st, err = h.cancel(st.ResourceVersion)
	require.NoError(t, err)
	st = h.until(st, nodemaint.PhaseCancelled, 5)
	require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
}

// Criterion 17, for the gap the lab trial of 2026-12-10 left: a budget that
// never frees. Steps every 3 seconds keep deferring its pod and evict nothing
// past it; 15 minutes after the last progress the step stops before any
// eviction with a blocker naming the pod and the budget, and a step sent while
// blocked changes nothing. Resume waits another 15 minutes, never forever, and
// Cancel restores the node without forcing the pod.
func TestABudgetThatNeverFreesStopsTheDrainAfterFifteenMinutesAndCancelRestoresTheNode(t *testing.T) {
	h := newHarness(t)
	h.pdb("apps", "web-budget", map[string]string{"app": "web"}, 1)
	h.evictHook = func(e evictionRecord) error {
		if e.name == "web-0" {
			return apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 10)
		}
		return nil
	}
	st := stepToDraining(h)
	waitOut := func(st *nodemaint.Status) *nodemaint.Status {
		start := h.now
		for h.now.Sub(start) <= nodemaint.ProgressLimit {
			st = h.step(st)
			require.Empty(t, st.Blockers, "%s after the last progress", h.now.Sub(start))
			require.Equal(t, nodemaint.PhaseDraining, st.Phase)
			require.Equal(t, []nodemaint.Deferral{{Pod: "apps/web-0", Budget: "web-budget"}}, st.Drain.Deferred)
			h.now = h.now.Add(3 * time.Second)
		}
		before := len(h.evict)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
		require.Contains(t, st.Blockers[0], "no progress in 15 minutes")
		require.Contains(t, st.Blockers[0], "apps/web-0 (held by budget web-budget)")
		require.Equal(t, before, len(h.evict), "no eviction once the limit passed")
		again := h.step(st)
		require.Equal(t, st.ResourceVersion, again.ResourceVersion, "a blocked step changes nothing")
		require.Equal(t, before, len(h.evict))
		return st
	}
	st = waitOut(st)
	st, err := h.resume(st)
	require.NoError(t, err)
	waitOut(st)
	for _, name := range h.evictedNames() {
		require.Equal(t, "apps/web-0", name, "no later group is evicted past the held pod")
	}

	st, err = h.cancel("")
	require.NoError(t, err)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
	require.False(t, h.node(nodeName).Spec.Unschedulable)
	require.True(t, h.podExists("apps", "web-0"), "the held pod is never forced")
	require.Zero(t, h.deletes)
}
