package mountmaintenance

import (
	"context"
	"errors"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func TestBoundedInventoryRejectsPartialCycles(t *testing.T) {
	for _, mode := range []string{"success", "repeated", "overflow", "failure", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			testBoundedInventoryRejectsPartialCyclesCase(t, mode)
		})
	}
}

func TestMaintenanceInventoryFailuresDoNotPublishStartablePlans(t *testing.T) {
	for _, resource := range []string{"nodes", "persistentvolumes", "pods", "poddisruptionbudgets"} {
		t.Run(resource, func(t *testing.T) {
			c, k, req := fixture(t)
			k.PrependReactor("list", resource, func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("unavailable") })
			plan, err := c.inventory(context.Background(), req, true, "")
			if resource == "poddisruptionbudgets" {
				require.NoError(t, err)
				require.False(t, plan.status.CanStart)
				require.NotEmpty(t, plan.status.Blockers)
			} else {
				require.Error(t, err)
				require.Nil(t, plan)
			}
		})
	}
	c, _, req := fixture(t)
	c.config.Enabled = false
	plan, err := c.inventory(context.Background(), req, true, "")
	require.NoError(t, err)
	require.False(t, plan.status.CanStart)
	require.Contains(t, plan.status.Blockers[0], "Enable mountMaintenance")
	c.config.Enabled = true
	c.inspector = nil
	_, err = c.inventory(context.Background(), req, true, "")
	require.ErrorContains(t, err, "ceph health verification unavailable")
}

func TestUnsafeVolumeConfigurationsBlockMaintenance(t *testing.T) {
	for _, mode := range []string{"legacy", "foreign cluster", "static", "unbound", "stale binding", "no staging secret", "missing secret", "wrong user", "empty key", "cephfs"} {
		t.Run(mode, func(t *testing.T) {
			testUnsafeVolumeConfigurationsBlockMaintenanceCase(t, mode)
		})
	}
}

func TestNodeAndWorkloadReadinessAreMaintenancePrerequisites(t *testing.T) {
	for _, mode := range []string{"node not ready", "kernel", "boot", "deleting", "not ready", "unscheduled", "unsupported owner", "mirror"} {
		t.Run(mode, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
			require.NoError(t, err)
			pod, err := k.CoreV1().Pods("apps").Get(ctx, "app-0", metav1.GetOptions{})
			require.NoError(t, err)
			switch mode {
			case "node not ready":
				node.Status.Conditions = nil
			case "kernel":
				node.Status.NodeInfo.KernelVersion = "6.1.0"
			case "boot":
				node.Status.NodeInfo.BootID = ""
			case "deleting":
				now := metav1.Now()
				pod.DeletionTimestamp = &now
			case "not ready":
				pod.Status.Conditions = nil
			case "unscheduled":
				pod.Spec.NodeName = ""
			case "unsupported owner":
				pod.OwnerReferences = nil
			case "mirror":
				pod.Annotations = map[string]string{"kubernetes.io/config.mirror": "static"}
			}
			_, err = k.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
			require.NoError(t, err)
			_, err = k.CoreV1().Pods("apps").Update(ctx, pod, metav1.UpdateOptions{})
			require.NoError(t, err)
			plan, err := c.inventory(ctx, req, true, "")
			require.NoError(t, err)
			require.False(t, plan.status.CanStart)
			require.NotEmpty(t, plan.status.Blockers)
		})
	}
}

func TestPlanRespectsDisruptionBudgetsBeforeEviction(t *testing.T) {
	for _, mode := range []string{"blocked", "stale", "invalid selector", "allowed", "other namespace"} {
		t.Run(mode, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			budget := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: "budget", Namespace: "apps", Generation: 2}, Spec: policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{}}, Status: policyv1.PodDisruptionBudgetStatus{ObservedGeneration: 2, DisruptionsAllowed: 1}}
			switch mode {
			case "blocked":
				budget.Status.DisruptionsAllowed = 0
			case "stale":
				budget.Status.ObservedGeneration = 1
			case "invalid selector":
				budget.Spec.Selector.MatchExpressions = []metav1.LabelSelectorRequirement{{Key: "app", Operator: "invalid"}}
			case "other namespace":
				budget.Namespace = "other"
				budget.Status.DisruptionsAllowed = 0
			}
			_, err := k.PolicyV1().PodDisruptionBudgets(budget.Namespace).Create(ctx, budget, metav1.CreateOptions{})
			require.NoError(t, err)
			plan, err := c.inventory(ctx, req, true, "")
			require.NoError(t, err)
			require.Equal(t, mode == "allowed" || mode == "other namespace", plan.status.CanStart)
		})
	}
}

// recordingInspector answers every inspection with reply and err, and records
// the namespaces it was asked for.
type recordingInspector struct {
	reply      string
	err        error
	namespaces []string
}

func (r *recordingInspector) InspectCephx(_ context.Context, namespace string) (string, error) {
	r.namespaces = append(r.namespaces, namespace)
	return r.reply, r.err
}

// Criterion 13: the key inventory is read through the inspector for the
// request's namespace. A reply that cannot be decoded is a blocker of the
// plan, not a failed inventory; an inspection that fails is one.
func TestInspectCephxDecodeFailureBlocks(t *testing.T) {
	c, _, req := fixture(t)
	inspector := &recordingInspector{reply: "not json"}
	c.inspector = inspector
	plan, err := c.inventory(context.Background(), req, true, "")
	require.NoError(t, err, "an undecodable reply blocks the plan instead of failing the inventory")
	require.False(t, plan.status.CanStart)
	require.Contains(t, plan.status.Blockers, "Ceph health status is unavailable; upgrade the connected agent")
	require.Equal(t, []string{req.Namespace}, inspector.namespaces)

	inspector.err = errors.New("disconnected")
	_, err = c.inventory(context.Background(), req, true, "")
	require.ErrorContains(t, err, "ceph health and key verification unavailable")
}

func TestCephHealthAndCurrentKeyIdentityMustBeComplete(t *testing.T) {
	for _, raw := range []string{"invalid", `{"health_status":"HEALTH_ERR"}`, `{"health_status":"HEALTH_WARN","health_checks":["OSD_DOWN"]}`, `{"health_status":"HEALTH_OK","entities":[]}`} {
		i := &inventory{}
		inspectCSIKeys(raw, 2, i)
		require.NotEmpty(t, i.status.Blockers)
	}
	require.False(t, currentCSIIdentities(cephx.Inventory{}, 2))
}

func testBoundedInventoryRejectsPartialCyclesCase(t *testing.T, mode string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if mode == "cancelled" {
		cancel()
	}
	calls := 0
	items, err := boundedList(ctx, 3, func(o metav1.ListOptions) ([]int, string, error) {
		calls++
		require.Equal(t, int64(inventoryPageSize), o.Limit)
		if calls == 1 {
			require.Empty(t, o.Continue)
		} else {
			require.Equal(t, "next", o.Continue)
		}
		if mode == "failure" {
			return nil, "", errors.New("transport")
		}
		if mode == "overflow" {
			return []int{1, 2, 3, 4}, "", nil
		}
		if calls == 1 || mode == "repeated" {
			return []int{1}, "next", nil
		}
		return []int{2}, "", nil
	})
	if mode == "success" {
		require.NoError(t, err)
		require.Equal(t, []int{1, 2}, items)
	} else {
		require.Error(t, err)
		require.Nil(t, items)
	}
	if mode == "cancelled" {
		require.Zero(t, calls)
	}
}

func testUnsafeVolumeConfigurationsBlockMaintenanceCase(t *testing.T, mode string) {
	t.Helper()
	c, k, req := fixture(t)
	ctx := context.Background()
	pv, err := k.CoreV1().PersistentVolumes().Get(ctx, "pv", metav1.GetOptions{})
	require.NoError(t, err)
	switch mode {
	case "legacy":
		pv.Spec.CephFS = &corev1.CephFSPersistentVolumeSource{}
	case "foreign cluster":
		pv.Spec.CSI.VolumeAttributes["clusterID"] = "other"
	case "static":
		pv.Spec.CSI.VolumeAttributes["staticVolume"] = "true"
	case "unbound":
		pv.Spec.ClaimRef = nil
	case "stale binding":
		pv.Spec.ClaimRef.UID = "old"
	case "no staging secret":
		pv.Spec.CSI.NodeStageSecretRef = nil
	case "missing secret":
		pv.Spec.CSI.NodeStageSecretRef.Name = "missing"
	case "cephfs":
		pv.Spec.CSI.Driver = "rook.cephfs.csi.ceph.com"
	}
	if mode == "wrong user" || mode == "empty key" || mode == "cephfs" {
		secret, err := k.CoreV1().Secrets("rook").Get(ctx, "node-key", metav1.GetOptions{})
		require.NoError(t, err)
		switch mode {
		case "wrong user":
			secret.Data["userID"] = []byte("csi-rbd-node.1")
		case "empty key":
			delete(secret.Data, "userKey")
		case "cephfs":
			secret.Data["userID"] = []byte("csi-cephfs-node.2")
		}
		_, err = k.CoreV1().Secrets("rook").Update(ctx, secret, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	_, err = k.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
	require.NoError(t, err)
	plan, err := c.inventory(ctx, req, true, "")
	require.NoError(t, err)
	if mode == "cephfs" {
		require.True(t, plan.status.CanStart)
		require.Equal(t, 1, plan.status.VolumeCount)
	} else {
		require.False(t, plan.status.CanStart)
		require.NotEmpty(t, plan.status.Blockers)
	}
}
