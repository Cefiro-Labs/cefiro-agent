package nodemaintenance

import (
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
)

// The whole operation: plan, cordon, drain by group, settle, ready, finish,
// recover, complete, with the node as it was.
func TestOperationRunsFromPlanToComplete(t *testing.T) {
	h := newHarness(t)
	h.mutationsBaseline()
	st := h.toReady()
	require.True(t, h.node(nodeName).Spec.Unschedulable)
	require.Equal(t, opID, h.node(nodeName).Annotations[nodemaint.MarkerAnnotation])
	require.NotEmpty(t, h.node(nodeName).Annotations[nodemaint.SinceAnnotation])
	require.Equal(t, []string{"apps/web-0", "rook/rook-ceph-mgr-a-x", "rook/rook-ceph-osd-0-x", "rook/rook-ceph-mon-a-x"}, h.evictedNames())

	fin, err := h.finish(st)
	require.NoError(t, err)
	require.Equal(t, nodemaint.PhaseRestoring, fin.Phase)
	st = h.step(fin)
	require.Equal(t, nodemaint.PhaseRecovering, st.Phase)
	require.False(t, h.node(nodeName).Spec.Unschedulable)
	require.Empty(t, h.node(nodeName).Annotations[nodemaint.MarkerAnnotation])
	// The OSD comes back up.
	h.insp.setOSD(0, true, true)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseComplete, st.Phase, "missing %v blockers %v", st.Missing, st.Blockers)
}

func (h *harness) mutationsBaseline() { h.k.ClearActions() }
