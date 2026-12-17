package nodemaintenance

import (
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func stepToSettling(h *harness) *nodemaint.Status {
	st := h.startOp()
	st = h.until(st, nodemaint.PhaseSettling, 40)
	require.Equal(h.t, nodemaint.PhaseSettling, st.Phase, "%v", st.Blockers)
	return st
}

// Criterion 18.
func TestSettlingStopsAtThe40thObservationAndNeverReportsReadyWithAnInactivePG(t *testing.T) {
	t.Run("an OSD still up", func(t *testing.T) {
		h := newHarness(t)
		h.onEvicted = func(p *corev1.Pod) {
			if p.Labels["ceph-osd-id"] != "" {
				h.insp.setOSD(0, true, true) // it keeps running
			}
		}
		st := stepToSettling(h)
		for i := 1; i < nodemaint.SettleObservations; i++ {
			st = h.step(st)
			require.Empty(t, st.Blockers, "observation %d", i)
			require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		}
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
		require.Contains(t, st.Blockers[0], "osd.0")
		require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		// Finish is only for a node that is ready.
		_, err := h.finish(st)
		require.Error(t, err)
		// Cancel brings the node back.
		st, err = h.cancel("")
		require.NoError(t, err)
		require.Equal(t, nodemaint.PhaseCancelling, st.Phase)
	})
	t.Run("a placement group inactive", func(t *testing.T) {
		h := newHarness(t)
		h.insp.facts.Inactive, h.insp.facts.InactivePGs = 0, nil
		st := stepToSettling(h)
		h.insp.facts.Inactive, h.insp.facts.InactivePGs = 2, []string{"1.a", "1.b"}
		for i := 0; i < nodemaint.SettleObservations; i++ {
			require.NotEqual(t, nodemaint.PhaseReady, st.Phase, "never ready while a PG is inactive")
			st = h.step(st)
		}
		require.Len(t, st.Blockers, 1)
		require.Contains(t, st.Blockers[0], "1.a, 1.b")
		require.NotEqual(t, nodemaint.PhaseReady, st.Phase)
	})
	t.Run("settles when the OSDs are down and the PGs active", func(t *testing.T) {
		h := newHarness(t)
		st := stepToSettling(h)
		h.insp.facts.Inactive, h.insp.facts.InactivePGs = 1, []string{"1.a"}
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		h.insp.facts.Inactive, h.insp.facts.InactivePGs = 0, nil
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseReady, st.Phase)
	})
	t.Run("an unreadable Ceph is a step blocker, never a panic", func(t *testing.T) {
		h := newHarness(t)
		st := stepToSettling(h)
		h.insp.raw = `{not json`
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
		h.insp.raw, h.insp.err = "", errLost
		st, err := h.resume(st)
		require.NoError(t, err)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
	})
}

func TestSettlingRequiresEveryPlannedOSDInTheMap(t *testing.T) {
	h := newHarness(t)
	st := stepToSettling(h)
	// The other node's OSD is reported, but the OSD from our journal is absent.
	h.insp.facts.OSDs = []nodemaint.OSDState{{ID: 1, Up: true, In: true}}
	for i := 1; i <= nodemaint.SettleObservations; i++ {
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		require.Empty(t, st.ReadyAt)
	}
	require.Len(t, st.Blockers, 1)
	require.Contains(t, st.Blockers[0], "osd.0")
	require.Contains(t, st.Blockers[0], "OSD map")

	h.insp.facts.OSDs = append(h.insp.facts.OSDs, nodemaint.OSDState{ID: 0, Up: false, In: true})
	st, err := h.resume(st)
	require.NoError(t, err)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseReady, st.Phase)
}

// Criterion 19.
func TestReadyReportsTheNodeItsBootIDAndRooksHold(t *testing.T) {
	h := newHarness(t)
	h.insp.facts.HoldBuckets = []string{nodeName}
	h.now = baseTime
	h.toReady()
	h.now = baseTime.Add(10 * time.Minute)
	st := h.plan()
	require.Equal(t, nodemaint.PhaseReady, st.Phase)
	require.True(t, st.Node.Ready)
	require.Equal(t, "boot-1", st.Node.BootID)
	require.False(t, st.Node.Rebooted)
	require.Equal(t, baseTime.Format(time.RFC3339), st.ReadyAt)
	require.True(t, st.Hold.Present)
	require.Equal(t, nodeName, st.Hold.FailureDomain)
	require.Equal(t, baseTime.Add(30*time.Minute).Format(time.RFC3339), st.Hold.ReleasesAt, "the first OSD stopped now, plus the timeout")

	h.insp.facts.HoldBuckets = []string{"rack-2", "zone-b"}
	st = h.plan()
	require.True(t, st.Hold.Present)
	require.Equal(t, "rack-2, zone-b", st.Hold.FailureDomain)

	// The node restarted in the window.
	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.NodeInfo.BootID = "boot-2" })
	st = h.plan()
	require.True(t, st.Node.Rebooted)
	require.Equal(t, "boot-2", st.Node.BootID)

	// Rook's hold is gone while placement groups are degraded: the operator is
	// told, naming the failure domain, that Ceph will mark the OSDs out.
	h.insp.facts.HoldBuckets = nil
	st = h.plan()
	require.False(t, st.Hold.Present)
	require.Contains(t, st.Notes[len(st.Notes)-1], "Rook holds no noout on node-a")
	require.Contains(t, st.Notes[len(st.Notes)-1], "down/out interval")
	// Without the hold and with every placement group healthy, the note says
	// so instead: there is nothing for Ceph to copy.
	h.insp.facts.Unhealthy = 0
	st = h.plan()
	require.Contains(t, st.Notes[len(st.Notes)-1], "Rook holds no noout on node-a: every placement group is healthy")
	require.NotContains(t, joined(st.Notes), "down/out interval")
	h.insp.facts.Unhealthy = 15

	// Nothing is written while the window is open.
	h.k.ClearActions()
	h.plan()
	require.Empty(t, h.mutations())

	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse })
	require.False(t, h.plan().Node.Ready)
}

// Criterion 43 (D7): settling hands the node over only once Rook's hold is on a
// CRUSH ancestor of its OSDs. The lab trial of 2026-12-10 reported ready 14 s
// before Rook set noout on the host.
func TestSettlingWaitsForRooksHoldBeforeReady(t *testing.T) {
	for name, buckets := range map[string][]string{"on the host": {nodeName}, "on a rack above it": {"rack-2"}} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.rookHolds = false
			st := stepToSettling(h)
			// Every OSD of the node is down and no placement group is inactive,
			// but they are degraded and Rook has not held the host yet. Fifty
			// observations, more than criterion 18's forty, raise no blocker.
			for i := 0; i < 50; i++ {
				st = h.step(st)
				require.Empty(t, st.Blockers, "observation %d", i)
				require.Equal(t, nodemaint.PhaseSettling, st.Phase)
				require.Empty(t, st.ReadyAt)
				require.Contains(t, st.Message, "Waiting for Rook to hold noout on node-a")
				require.False(t, st.Hold.Present)
				h.now = h.now.Add(3 * time.Second)
			}
			require.Zero(t, h.journalOf().Waits, "the hold wait is timed, not counted")

			h.insp.facts.HoldBuckets = buckets
			st = h.step(st)
			require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)
			require.True(t, st.Hold.Present)
			require.Equal(t, buckets[0], st.Hold.FailureDomain)
			require.Equal(t, baseTime.Add(30*time.Minute).Format(time.RFC3339), st.Hold.ReleasesAt, "Rook's timer runs from the OSD's stop")
		})
	}
}

// Criterion 43: at the bound, placement groups that still need the node's
// OSDs stop the step with a blocker; nothing is forced and no flag is set.
func TestTheHoldWaitStopsAtItsBoundWhenPlacementGroupsNeedTheNode(t *testing.T) {
	h := newHarness(t)
	h.rookHolds = false
	st := stepToSettling(h)
	st = h.step(st)
	h.now = h.now.Add(nodemaint.HoldWait - time.Second)
	st = h.step(st)
	require.Empty(t, st.Blockers)
	require.Contains(t, st.Message, "(179 of 180 s)")

	h.now = h.now.Add(time.Second)
	h.k.ClearActions()
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseSettling, st.Phase)
	require.Len(t, st.Blockers, 1)
	for _, want := range []string{"no noout from Rook on node-a 3 minutes", "15 placement group(s) are not healthy", "mark osd.0 out", "down/out interval", "Rook operator"} {
		require.Contains(t, st.Blockers[0], want)
	}
	for _, a := range h.mutations() {
		require.Equal(t, "configmaps", a.GetResource().Resource, "only the journal is written: %s %s", a.GetVerb(), a.GetResource().Resource)
	}
	_, err := h.finish(st)
	require.Error(t, err, "finish is only for a node that is ready")

	st, err = h.cancel("")
	require.NoError(t, err)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
	require.False(t, h.node(nodeName).Spec.Unschedulable)
}

// Criterion 43: Resume restarts the wait for the hold; an agent restart keeps it.
func TestResumeRestartsTheHoldWait(t *testing.T) {
	t.Run("resume", func(t *testing.T) {
		h := newHarness(t)
		h.rookHolds = false
		st := stepToSettling(h)
		st = h.step(st)
		h.now = h.now.Add(nodemaint.HoldWait)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)

		st, err := h.resume(st)
		require.NoError(t, err)
		st = h.step(st)
		for i := 0; i < 59; i++ {
			h.now = h.now.Add(3 * time.Second)
			st = h.step(st)
			require.Empty(t, st.Blockers, "%d s after the resume", 3*(i+1))
			require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		}
		h.insp.facts.HoldBuckets = []string{nodeName}
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseReady, st.Phase)
	})
	t.Run("an agent restart keeps the clock", func(t *testing.T) {
		h := newHarness(t)
		h.rookHolds = false
		st := stepToSettling(h)
		st = h.step(st)
		h.now = h.now.Add(2 * time.Minute)
		h.restart()
		st = h.step(st)
		require.Empty(t, st.Blockers)
		require.Contains(t, st.Message, "(120 of 180 s)")
		h.now = h.now.Add(time.Minute)
		st = h.step(st)
		require.Len(t, st.Blockers, 1, "the bound counts from the journal's start, not the restart")
	})
}

// Criterion 43: Rook holds nothing while every placement group is clean, so at
// the bound such a cluster is ready without a hold, and says why.
func TestHealthyPlacementGroupsMakeTheNodeReadyAtTheBoundWithoutAHold(t *testing.T) {
	h := newHarness(t)
	h.rookHolds = false
	st := stepToSettling(h)
	h.insp.facts.Unhealthy = 0
	st = h.step(st)
	h.now = h.now.Add(nodemaint.HoldWait - time.Second)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseSettling, st.Phase, "healthy placement groups still wait for the bound")

	h.now = h.now.Add(time.Second)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)
	require.False(t, st.Hold.Present)
	require.Equal(t, "The node is ready for maintenance", st.Message, "the note carries the reason once")
	st = h.plan()
	require.Contains(t, joined(st.Notes), "Rook holds no noout on node-a: every placement group is healthy")
}

// Criteria 19 and 43: a node without OSDs has no hold to wait for or to note.
func TestANodeWithoutOSDsIsReadyWithoutAHold(t *testing.T) {
	h := newBareHarness(t)
	h.addNode(nodeName, "node-uid", "boot-1")
	h.workload("apps", "web-0")
	h.rookPod("rook-ceph-mon", "rook-ceph-mon-a-x", map[string]string{"mon": "a"})
	h.rookPod("rook-ceph-mgr", "rook-ceph-mgr-a-x", map[string]string{"mgr": "a"})
	h.insp.facts.Unhealthy = 15
	st := stepToSettling(h)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v %s", st.Blockers, st.Message)
	require.False(t, st.Hold.Present)
	st = h.plan()
	require.NotContains(t, joined(st.Notes), "noout")
}

// Criterion 43: a CephCluster that stopped letting Rook manage budgets will
// never get the hold, so the step stops at once; with the hold present it is
// ready anyway, and a CephCluster that cannot be read is no blocker before the
// bound.
func TestSettlingStopsWhenRookNoLongerManagesBudgets(t *testing.T) {
	h := newHarness(t)
	h.rookHolds = false
	st := stepToSettling(h)
	h.setCluster([]string{"spec", "disruptionManagement", "managePodBudgets"}, false)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseSettling, st.Phase)
	require.Len(t, st.Blockers, 1)
	require.Contains(t, st.Blockers[0], "Manage PodDisruptionBudgets")
	require.Contains(t, st.Blockers[0], "node-a")

	h.insp.facts.HoldBuckets = []string{nodeName}
	st, err := h.resume(st)
	require.NoError(t, err)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)

	t.Run("a CephCluster that cannot be read", func(t *testing.T) {
		h := newHarness(t)
		h.rookHolds = false
		st := stepToSettling(h)
		h.setCluster([]string{"metadata", "uid"}, "another-uid")
		st = h.step(st)
		require.Empty(t, st.Blockers)
		h.now = h.now.Add(nodemaint.HoldWait - time.Second)
		st = h.step(st)
		require.Empty(t, st.Blockers)
		h.now = h.now.Add(time.Second)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
		require.Contains(t, st.Blockers[0], "no noout from Rook")
	})
}
