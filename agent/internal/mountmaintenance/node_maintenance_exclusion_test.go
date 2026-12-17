package mountmaintenance

import (
	"context"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Node maintenance, criterion 7 and D5 (its half of the exclusion): a node that
// carries the node-maintenance marker blocks the plan and every step of a mount
// maintenance, naming the node and the operation, before any node is cordoned
// or drained; the start of such a plan is refused before any write.
func TestPlanBlocksNodeUnderNodeMaintenance(t *testing.T) {
	ctx := context.Background()
	const operation = "6c1d6f0e-2b7a-4c55-9a7e-0d9f2e1b3c4d"
	blockerOf := func(t *testing.T, blockers []string, node string) string {
		t.Helper()
		for _, b := range blockers {
			if strings.Contains(b, "Node "+node+" ") && strings.Contains(b, operation) && strings.Contains(b, nodemaint.MarkerAnnotation) {
				return b
			}
		}
		require.Failf(t, "no node-maintenance blocker", "node %s, blockers %v", node, blockers)
		return ""
	}
	t.Run("a new plan", func(t *testing.T) {
		c, k, req := fixture(t)
		template, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
		require.NoError(t, err)
		held := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n-held", UID: "n-uid", Annotations: map[string]string{nodemaint.MarkerAnnotation: operation}}, Spec: corev1.NodeSpec{Unschedulable: true}, Status: template.Status}
		_, err = k.CoreV1().Nodes().Create(ctx, held, metav1.CreateOptions{})
		require.NoError(t, err)
		plan, err := c.Execute(ctx, req)
		require.NoError(t, err)
		require.False(t, plan.CanStart)
		require.Contains(t, blockerOf(t, plan.Blockers, "n-held"), "node maintenance")

		r := freshRequest(req, "start")
		r.MaintenanceApproved = true
		r.ReviewToken = plan.ReviewToken
		r.OperationId = nextOperation
		k.ClearActions()
		_, err = c.Execute(ctx, r)
		require.True(t, cephx.MaintenanceNotStarted(err), "%v", err)
		require.Zero(t, configMapCreates(k))
		noEffects(t, k)
	})
	t.Run("a running operation", func(t *testing.T) {
		c, k, req := fixture(t)
		s := start(t, c, req)
		node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
		require.NoError(t, err)
		node.Annotations = map[string]string{nodemaint.MarkerAnnotation: operation}
		_, err = k.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
		require.NoError(t, err)
		k.ClearActions()
		s = advance(t, c, req, s)
		blockerOf(t, s.Blockers, "node")
		require.Equal(t, "preflight", s.Phase)
		noEffects(t, k)
	})
}
