package nodemaintenance

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func (h *harness) putJournal(data string) {
	h.t.Helper()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: agentNS, Name: nodemaint.JournalConfigMap, ResourceVersion: "900"}, Data: map[string]string{nodemaint.JournalKey: data}}
	_, err := h.k.Tracker().Get(cmGVR, agentNS, nodemaint.JournalConfigMap)
	if err == nil {
		require.NoError(h.t, h.k.Tracker().Update(cmGVR, cm, agentNS))
	} else {
		require.NoError(h.t, h.k.Tracker().Add(cm))
	}
}

// Criterion 22: one journal per agent, in its namespace, bound to its identity
// and the CephCluster, bounded, and continued by a restarted agent.
func TestJournalIsOneBoundBoundedConfigMapAndARestartedAgentContinues(t *testing.T) {
	h := newHarness(t)
	st := h.startOp()
	cm, err := h.k.CoreV1().ConfigMaps(agentNS).Get(context.Background(), "cefiro-node-maintenance", metav1.GetOptions{})
	require.NoError(t, err)
	raw := cm.Data["state.json"]
	require.LessOrEqual(t, len(raw), 256<<10)
	j := h.journalOf()
	require.Equal(t, "identity", j.Identity)
	require.Equal(t, clusterUID, j.Status.ClusterUID)
	require.Equal(t, nodemaint.Protocol, j.Status.Protocol, "the journal records its protocol")
	require.Equal(t, opID, j.Status.OperationID)

	st = h.step(st) // cordoned
	h.restart()
	st = h.until(st, nodemaint.PhaseReady, 30)
	require.Equal(t, nodemaint.PhaseReady, st.Phase, "a restarted agent continues the same operation")
	require.Equal(t, opID, st.OperationID)
}

func TestAJournalThatIsUnreadableIncompleteOrBoundElsewhereIsNeverAdopted(t *testing.T) {
	good := func(mutate func(map[string]any)) string {
		h := newHarness(t)
		h.startOp()
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(h.k.Actions()[0].(ktesting.CreateAction).GetObject().(*corev1.ConfigMap).Data["state.json"]), &m))
		mutate(m)
		b, _ := json.Marshal(m)
		return string(b)
	}
	_ = good
	snapshot := func() map[string]any {
		h := newHarness(t)
		h.startOp()
		cm, _ := h.k.CoreV1().ConfigMaps(agentNS).Get(context.Background(), nodemaint.JournalConfigMap, metav1.GetOptions{})
		var m map[string]any
		require.NoError(t, json.Unmarshal([]byte(cm.Data["state.json"]), &m))
		return m
	}
	encode := func(m map[string]any) string { b, _ := json.Marshal(m); return string(b) }
	status := func(m map[string]any) map[string]any { return m["status"].(map[string]any) }

	for name, data := range map[string]string{
		"unreadable":     "{not json",
		"empty":          "",
		"no operation":   encode(func() map[string]any { m := snapshot(); status(m)["operation_id"] = ""; return m }()),
		"no node":        encode(func() map[string]any { m := snapshot(); delete(status(m), "node"); return m }()),
		"unknown phase":  encode(func() map[string]any { m := snapshot(); status(m)["phase"] = "idle"; return m }()),
		"no protocol":    encode(func() map[string]any { m := snapshot(); status(m)["protocol"] = 0; return m }()),
		"over the bound": encode(snapshot()) + strings.Repeat(" ", 256<<10),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.putJournal(data)
			h.k.ClearActions()
			_, err := h.exec(h.req(nodemaint.ActionStatus))
			require.Error(t, err)
			require.Contains(t, err.Error(), "incomplete")
			p := h.req(nodemaint.ActionStart)
			p.OperationId, p.MaintenanceApproved, p.ReviewToken = opID, true, "x"
			_, err = h.exec(p)
			require.True(t, nodemaint.NotStarted(err), "%v", err)
			s := h.req(nodemaint.ActionStep)
			s.OperationId = opID
			_, err = h.exec(s)
			require.Error(t, err)
			require.Empty(t, h.mutations(), "an unusable journal is never overwritten or acted on")
		})
	}

	t.Run("bound to another agent identity", func(t *testing.T) {
		h := newHarness(t)
		m := snapshot()
		m["identity"] = "other-agent"
		status(m)["phase"] = "complete"
		h.putJournal(encode(m))
		// Its operation is not run from here.
		for _, action := range []string{nodemaint.ActionStep, nodemaint.ActionFinish, nodemaint.ActionResume, nodemaint.ActionCancel} {
			r := h.req(action)
			r.OperationId = status(m)["operation_id"].(string)
			r.ExpectedResourceVersion = "900"
			r.MaintenanceApproved = true
			_, err := h.exec(r)
			require.Error(t, err, action)
		}
		require.Empty(t, h.mutations())
		// A finished foreign journal holds nothing: the live plan is answered,
		// and an approved start replaces it.
		p := h.plan()
		require.True(t, p.CanStart, "%v", p.Blockers)
		require.Equal(t, opID, p.LastOperationID)
		require.Equal(t, nodemaint.PhaseComplete, p.LastPhase)
		st := h.startOp()
		require.Equal(t, "identity", h.journalOf().Identity)
		require.Equal(t, nodemaint.PhaseCordoning, st.Phase)
	})
	t.Run("bound to another CephCluster", func(t *testing.T) {
		h := newHarness(t)
		m := snapshot()
		status(m)["cluster_uid"] = "another-cluster"
		h.putJournal(encode(m))
		r := h.req(nodemaint.ActionStep)
		r.OperationId, r.ExpectedResourceVersion = status(m)["operation_id"].(string), "900"
		_, err := h.exec(r)
		require.ErrorContains(t, err, "another CephCluster")
		require.Empty(t, h.mutations())
	})
	t.Run("a running foreign operation that holds a node blocks the plan", func(t *testing.T) {
		h := newHarness(t)
		m := snapshot()
		m["identity"] = "other-agent"
		h.putJournal(encode(m))
		h.updateNode(nodeName, func(n *corev1.Node) { n.Annotations = map[string]string{nodemaint.MarkerAnnotation: opID} })
		p := h.plan()
		require.False(t, p.CanStart)
		r := h.req(nodemaint.ActionStart)
		r.OperationId, r.ReviewToken, r.MaintenanceApproved = "0b0e4e5a-3d9a-4c52-b6d1-0f6c5e0f3a11", p.ReviewToken, true
		h.k.ClearActions()
		_, err := h.exec(r)
		require.True(t, nodemaint.NotStarted(err))
		require.Empty(t, h.mutations())
	})
}

func TestTheJournalIsWrittenWithAResourceVersionGuard(t *testing.T) {
	h := newHarness(t)
	st := h.startOp()
	// Another writer changes the journal between this step's read and write.
	h.k.PrependReactor("update", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(cmGVR.GroupResource(), nodemaint.JournalConfigMap, nil)
	})
	r := h.req(nodemaint.ActionStep)
	r.OperationId, r.ExpectedResourceVersion = opID, st.ResourceVersion
	_, err := h.exec(r)
	require.Error(t, err)
	require.False(t, nodemaint.NotStarted(err))
	// The update carried the version it was read at.
	for _, a := range h.k.Actions() {
		if u, ok := a.(ktesting.UpdateAction); ok && u.GetVerb() == "update" && u.GetResource().Resource == "configmaps" {
			require.Equal(t, st.ResourceVersion, u.GetObject().(*corev1.ConfigMap).ResourceVersion)
		}
	}
}

// Criterion 23.
func TestACheckpointThatFailsAfterAnEffectIsUncertainAndTheNextStepConverges(t *testing.T) {
	t.Run("a cordon already applied is recognised by its marker", func(t *testing.T) {
		h := newHarness(t)
		st := h.startOp()
		h.checkpointFail = 1
		r := h.req(nodemaint.ActionStep)
		r.OperationId, r.ExpectedResourceVersion = opID, st.ResourceVersion
		_, err := h.exec(r)
		require.Error(t, err)
		require.False(t, nodemaint.NotStarted(err))
		require.True(t, h.node(nodeName).Spec.Unschedulable, "the effect happened")
		h.k.ClearActions()
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseDraining, st.Phase)
		require.Empty(t, h.nodePatches(), "no second patch")
	})
	t.Run("a terminating pod is not evicted again", func(t *testing.T) {
		h := newHarness(t)
		h.lingering = true
		st := stepToDraining(h)
		h.checkpointFail = 1
		r := h.req(nodemaint.ActionStep)
		r.OperationId, r.ExpectedResourceVersion = opID, st.ResourceVersion
		_, err := h.exec(r)
		require.Error(t, err)
		require.Equal(t, []string{"apps/web-0"}, h.evictedNames())
		st = h.step(st)
		st = h.step(st)
		require.Equal(t, []string{"apps/web-0"}, h.evictedNames(), "web-0 is terminating")
		require.Empty(t, st.Blockers)
	})
	t.Run("a pod that is gone is not evicted again", func(t *testing.T) {
		h := newHarness(t)
		st := stepToDraining(h)
		h.checkpointFail = 1
		r := h.req(nodemaint.ActionStep)
		r.OperationId, r.ExpectedResourceVersion = opID, st.ResourceVersion
		_, err := h.exec(r)
		require.Error(t, err)
		st = h.step(st)
		require.Equal(t, []string{"apps/web-0", "rook/rook-ceph-mgr-a-x"}, h.evictedNames())
		require.Empty(t, st.Blockers)
	})
	t.Run("a failed start checkpoint is uncertain, not a refusal", func(t *testing.T) {
		h := newHarness(t)
		p := h.plan()
		h.checkpointFail = 1
		r := h.req(nodemaint.ActionStart)
		r.OperationId, r.ReviewToken, r.MaintenanceApproved = opID, p.ReviewToken, true
		_, err := h.exec(r)
		require.Error(t, err)
		require.False(t, nodemaint.NotStarted(err), "the write may have happened")
	})
}

func TestEveryStepPerformsAtMostOneGuardedEffectGroup(t *testing.T) {
	h := newHarness(t)
	h.workload("apps", "web-1")
	st := h.startOp()
	for i := 0; i < 40 && st.Phase != nodemaint.PhaseReady; i++ {
		h.k.ClearActions()
		st = h.step(st)
		patches, evictions := len(h.nodePatches()), 0
		for _, a := range h.k.Actions() {
			if a.GetVerb() == "create" && a.GetSubresource() == "eviction" {
				evictions++
			}
		}
		require.LessOrEqual(t, patches, 1)
		require.LessOrEqual(t, evictions, nodemaint.MaxEvictionsPerStep)
		require.False(t, patches > 0 && evictions > 0, "a patch and evictions in one step")
	}
	require.Equal(t, nodemaint.PhaseReady, st.Phase)
}
