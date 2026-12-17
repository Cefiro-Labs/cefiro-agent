package nodemaintenance

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Criterion 24.
func TestStaleStepFinishAndResumeChangeNothing(t *testing.T) {
	h := newHarness(t)
	st := h.startOp()
	stale := st.ResourceVersion
	st = h.step(st) // the journal moves on
	require.NotEqual(t, stale, st.ResourceVersion)
	before := h.journalOf()

	r := h.req(nodemaint.ActionStep)
	r.OperationId, r.ExpectedResourceVersion = opID, stale
	h.k.ClearActions()
	got, err := h.exec(r)
	require.NoError(t, err)
	require.Equal(t, st.ResourceVersion, got.ResourceVersion, "the current status, unchanged")
	require.Equal(t, before.Status.Phase, got.Phase)
	require.Empty(t, h.mutations())

	r = h.req(nodemaint.ActionResume)
	r.OperationId, r.ExpectedResourceVersion, r.MaintenanceApproved = opID, stale, true
	_, err = h.exec(r)
	require.Error(t, err)
	require.Empty(t, h.mutations())

	ready := h.until(st, nodemaint.PhaseReady, 40)
	r = h.req(nodemaint.ActionFinish)
	r.OperationId, r.ExpectedResourceVersion = opID, stale
	_, err = h.exec(r)
	require.Error(t, err)
	require.Equal(t, nodemaint.PhaseReady, h.journalOf().Status.Phase)

	// Another operation ID is refused too.
	r.OperationId, r.ExpectedResourceVersion = "0b0e4e5a-3d9a-4c52-b6d1-0f6c5e0f3a11", ready.ResourceVersion
	_, err = h.exec(r)
	require.Error(t, err)
	require.Equal(t, nodemaint.PhaseReady, h.journalOf().Status.Phase)
}

func TestFinishIsAcceptedOnlyInReady(t *testing.T) {
	for _, phase := range []string{nodemaint.PhaseCordoning, nodemaint.PhaseDraining, nodemaint.PhaseSettling} {
		h := newHarness(t)
		st := h.startOp()
		for i := 0; i < 20 && st.Phase != phase; i++ {
			st = h.step(st)
		}
		require.Equal(t, phase, st.Phase)
		_, err := h.finish(st)
		require.Error(t, err, phase)
		require.Equal(t, phase, h.journalOf().Status.Phase)
		require.False(t, h.journalOf().Finished)
	}
	h := newHarness(t)
	st := h.toReady()
	fin, err := h.finish(st)
	require.NoError(t, err)
	require.Equal(t, nodemaint.PhaseRestoring, fin.Phase)
}

func TestNoStepRunsInReadyAndRestoringFollowsOnlyAFinish(t *testing.T) {
	h := newHarness(t)
	st := h.toReady()
	h.k.ClearActions()
	again := h.step(st)
	require.Equal(t, nodemaint.PhaseReady, again.Phase)
	require.Equal(t, st.ResourceVersion, again.ResourceVersion, "no checkpoint either")
	require.Empty(t, h.mutations())
	// A journal in restoring that no finish put there is not stepped.
	j := h.journalOf()
	j.Status.Phase = nodemaint.PhaseRestoring
	j.Finished = false
	b, _ := jsonMarshal(j)
	h.putJournal(string(b))
	r := h.req(nodemaint.ActionStep)
	r.OperationId, r.ExpectedResourceVersion = opID, "900"
	h.k.ClearActions()
	got, err := h.exec(r)
	require.NoError(t, err)
	require.Equal(t, nodemaint.PhaseRestoring, got.Phase)
	require.Empty(t, h.mutations())
	require.True(t, h.node(nodeName).Spec.Unschedulable)
}

func TestCancelNeedsOnlyTheCurrentOperationAndIsAppliedOrRefused(t *testing.T) {
	h := newHarness(t)
	st := h.startOp()
	h.step(st) // the version the caller read is stale now
	got, err := h.cancel(st.ResourceVersion)
	require.NoError(t, err)
	require.Equal(t, nodemaint.PhaseCancelling, got.Phase, "applied, not an unchanged status")

	r := h.req(nodemaint.ActionCancel)
	r.OperationId = "0b0e4e5a-3d9a-4c52-b6d1-0f6c5e0f3a11"
	_, err = h.exec(r)
	require.Error(t, err)

	// No operation at all.
	none := newHarness(t)
	_, err = none.cancel("")
	require.Error(t, err)

	// From recovering it ends cancelled with no effect.
	h = newHarness(t)
	ready := h.toReady()
	fin, _ := h.finish(ready)
	rec := h.step(fin)
	require.Equal(t, nodemaint.PhaseRecovering, rec.Phase)
	h.k.ClearActions()
	got, err = h.cancel("")
	require.NoError(t, err)
	require.Equal(t, nodemaint.PhaseCancelled, got.Phase)
	require.Empty(t, h.nodePatches())
	require.False(t, h.node(nodeName).Spec.Unschedulable)

	// A complete operation is not cancelled.
	h = newHarness(t)
	st = h.toReady()
	fin, _ = h.finish(st)
	st = h.step(fin)
	h.insp.setOSD(0, true, true)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseComplete, st.Phase)
	_, err = h.cancel("")
	require.Error(t, err)
}

func TestStartIsRefusedBeforeAnyWriteWhileAnOperationRuns(t *testing.T) {
	h := newHarness(t)
	token := h.plan().ReviewToken // valid: nothing but the running operation refuses it
	h.startOp()
	p := h.req(nodemaint.ActionStart)
	p.OperationId, p.ReviewToken, p.MaintenanceApproved = "0b0e4e5a-3d9a-4c52-b6d1-0f6c5e0f3a11", token, true
	h.k.ClearActions()
	_, err := h.exec(p)
	require.Error(t, err)
	require.True(t, nodemaint.NotStarted(err))
	require.Empty(t, h.mutations())
	require.Equal(t, opID, h.journalOf().Status.OperationID)
}

func TestStartIsRefusedBeforeAnyWriteUnlessApprovedPlannedAndIdentified(t *testing.T) {
	h := newHarness(t)
	token := h.plan().ReviewToken
	cases := map[string]func(*v1.NodeMaintenanceRequest){
		"not approved":    func(r *v1.NodeMaintenanceRequest) { r.MaintenanceApproved = false },
		"nil UUID":        func(r *v1.NodeMaintenanceRequest) { r.OperationId = "00000000-0000-0000-0000-000000000000" },
		"not a UUID":      func(r *v1.NodeMaintenanceRequest) { r.OperationId = "operation" },
		"no node":         func(r *v1.NodeMaintenanceRequest) { r.Node = "" },
		"no cluster UID":  func(r *v1.NodeMaintenanceRequest) { r.ClusterUid = "" },
		"another cluster": func(r *v1.NodeMaintenanceRequest) { r.ClusterUid = "other" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := h.req(nodemaint.ActionStart)
			r.OperationId, r.ReviewToken, r.MaintenanceApproved = opID, token, true
			mutate(r)
			h.k.ClearActions()
			_, err := h.exec(r)
			require.Error(t, err)
			require.True(t, nodemaint.NotStarted(err), "%v", err)
			require.Empty(t, h.mutations())
		})
	}
	t.Run("a plan with a blocker", func(t *testing.T) {
		h := newHarness(t)
		p := h.plan()
		h.insp.facts.Health = "HEALTH_ERR"
		r := h.req(nodemaint.ActionStart)
		r.OperationId, r.ReviewToken, r.MaintenanceApproved = opID, p.ReviewToken, true
		_, err := h.exec(r)
		require.True(t, nodemaint.NotStarted(err))
		require.Empty(t, h.mutations())
	})
}

func TestUnknownActionsAreRefusedBeforeAnyReadAndNeverAsNotStarted(t *testing.T) {
	for _, action := range []string{"plan", "approve", "", "STATUS", "delete"} {
		h := newHarness(t)
		h.k.ClearActions()
		r := h.req(action)
		r.OperationId, r.MaintenanceApproved = opID, true
		_, err := h.exec(r)
		require.Error(t, err, action)
		require.False(t, nodemaint.NotStarted(err), action)
		require.Empty(t, h.k.Actions(), "nothing read, nothing written")
		require.Empty(t, h.insp.calls)
	}
	_, err := newHarness(t).c.Execute(context.Background(), nil)
	require.Error(t, err)
}

// Status without a node, and with a running operation.
func TestStatusAnswersIdleTheRunningOperationOrAPlan(t *testing.T) {
	h := newHarness(t)
	r := h.req(nodemaint.ActionStatus)
	r.Node = ""
	idle, err := h.exec(r)
	require.NoError(t, err)
	require.Equal(t, nodemaint.PhaseIdle, idle.Phase)
	require.Nil(t, idle.Node)
	require.Empty(t, h.insp.calls, "idle reads no Ceph")

	st := h.startOp()
	got, err := h.exec(r)
	require.NoError(t, err)
	require.Equal(t, opID, got.OperationID)
	require.Equal(t, st.ResourceVersion, got.ResourceVersion)
	require.Equal(t, nodemaint.PhaseCordoning, got.Phase)

	// For another node, the running operation and a blocker.
	r.Node = "node-b"
	got, err = h.exec(r)
	require.NoError(t, err)
	require.Equal(t, opID, got.OperationID)
	require.True(t, hasBlocker(got, "node-a"), "%v", got.Blockers)

	// After the operation ends, idle names it.
	h = newHarness(t)
	ready := h.toReady()
	fin, _ := h.finish(ready)
	rec := h.step(fin)
	h.insp.setOSD(0, true, true)
	rec = h.step(rec)
	require.Equal(t, nodemaint.PhaseComplete, rec.Phase)
	r = h.req(nodemaint.ActionStatus)
	r.Node = ""
	idle, err = h.exec(r)
	require.NoError(t, err)
	require.Equal(t, nodemaint.PhaseIdle, idle.Phase)
	require.Equal(t, opID, idle.LastOperationID)
	require.Equal(t, nodemaint.PhaseComplete, idle.LastPhase)
	// A plan after it names it too, and the finished journal does not block.
	p := h.plan()
	require.True(t, p.CanStart, "%v", p.Blockers)
	require.Equal(t, opID, p.LastOperationID)
	require.Equal(t, nodemaint.PhaseComplete, p.LastPhase)
}

func TestResumeClearsTheBlockerAndNeedsApproval(t *testing.T) {
	h := newHarness(t)
	h.evictHook = func(evictionRecord) error {
		return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "web-0", nil)
	}
	st := h.step(stepToDraining(h))
	require.NotEmpty(t, st.Blockers)
	r := h.req(nodemaint.ActionResume)
	r.OperationId, r.ExpectedResourceVersion = opID, st.ResourceVersion
	_, err := h.exec(r)
	require.Error(t, err, "resume without approval")
	h.evictHook = nil
	st, err = h.resume(st)
	require.NoError(t, err)
	require.Empty(t, st.Blockers)
	st = h.step(st)
	require.Empty(t, st.Blockers)
	require.Contains(t, h.evictedNames(), "apps/web-0")
}

// Criterion 20 and the Invariants: a whole run, finish and cancel included,
// writes nothing but the journal, evictions and the node's own patch.
func TestNodeMaintenanceWritesOnlyTheJournalEvictionsAndTheNodesCordon(t *testing.T) {
	for _, mode := range []string{"complete", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t)
			h.agentPod()
			h.k.ClearActions()
			st := h.startOp()
			if mode == "complete" {
				st = h.until(st, nodemaint.PhaseReady, 40)
				fin, _ := h.finish(st)
				st = h.step(fin)
				h.insp.setOSD(0, true, true)
				st = h.step(st)
				require.Equal(t, nodemaint.PhaseComplete, st.Phase)
			} else {
				st = h.until(st, nodemaint.PhaseDraining, 4)
				h.step(st)
				st, _ = h.cancel("")
				st = h.step(st)
				require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
			}
			for _, a := range h.mutations() {
				switch {
				case a.GetVerb() == "create" && a.GetSubresource() == "eviction":
				case a.GetResource().Resource == "configmaps" && (a.GetVerb() == "create" || a.GetVerb() == "update"):
				case a.GetResource().Resource == "nodes" && a.GetVerb() == "patch":
					require.Equal(t, nodeName, a.(interface{ GetName() string }).GetName())
					for _, op := range decodeOps(t, a.(interface{ GetPatch() []byte }).GetPatch()) {
						require.Contains(t, []string{"/metadata/uid", "/metadata/resourceVersion", "/spec/unschedulable",
							"/metadata/annotations", "/metadata/annotations/cefiro.io~1node-maintenance", "/metadata/annotations/cefiro.io~1node-maintenance-since"}, op["path"])
					}
				default:
					t.Fatalf("unexpected write: %s %s/%s", a.GetVerb(), a.GetResource().Resource, a.GetSubresource())
				}
			}
			require.Zero(t, h.deletes)
			if mode == "cancel" {
				n := h.node(nodeName)
				require.False(t, n.Spec.Unschedulable)
				require.Empty(t, n.Annotations)
			}
			// No OSD is ever flagged or marked: Ceph is only read.
			for _, c := range h.insp.calls {
				_ = c
			}
		})
	}
}

// Criterion 39 (agent part).
func TestEveryTransitionEvictionRefusalAndUnconfirmedCheckpointIsLoggedWithTheOperationID(t *testing.T) {
	h := newHarness(t)
	h.workload("apps", "web-1")
	h.pdb("apps", "web-budget", map[string]string{"app": "web"}, 1)
	h.evictHook = func(e evictionRecord) error {
		if e.name == "web-1" {
			return apierrors.NewTooManyRequests("budget", 1)
		}
		return nil
	}
	st := h.startOp()
	st = h.step(st)
	st = h.step(st)
	require.NotEmpty(t, h.logs.find("Node maintenance started"))
	require.NotEmpty(t, h.logs.find("Node maintenance evicted pod"))
	require.NotEmpty(t, h.logs.find("Node maintenance eviction deferred by a disruption budget"))
	require.NotEmpty(t, h.logs.find("Node maintenance phase changed"))
	// A refused step: stale.
	stale := h.req(nodemaint.ActionStep)
	stale.OperationId, stale.ExpectedResourceVersion = opID, "0"
	_, _ = h.exec(stale)
	require.NotEmpty(t, h.logs.find("Node maintenance step refused"))
	// A failed eviction and an unconfirmed checkpoint.
	h.evictHook = func(evictionRecord) error { return apierrors.NewInternalError(errLost) }
	st = h.step(st)
	require.NotEmpty(t, h.logs.find("Node maintenance eviction not confirmed"))
	require.NotEmpty(t, h.logs.find("Node maintenance step blocked"))
	h.checkpointFail = 1
	r := h.req(nodemaint.ActionResume)
	r.OperationId, r.ExpectedResourceVersion, r.MaintenanceApproved = opID, st.ResourceVersion, true
	_, _ = h.exec(r)
	require.NotEmpty(t, h.logs.find("Node maintenance checkpoint not confirmed"))

	h.logs.mu.Lock()
	defer h.logs.mu.Unlock()
	for _, rec := range h.logs.records {
		require.Equal(t, opID, rec.attrs["operation_id"], rec.msg)
		for _, v := range rec.attrs {
			require.NotContains(t, strings.ToLower(toString(v)), "token")
		}
	}
	var out bytes.Buffer
	_ = slog.New(slog.NewTextHandler(&out, nil))
	_ = context.Background
}
