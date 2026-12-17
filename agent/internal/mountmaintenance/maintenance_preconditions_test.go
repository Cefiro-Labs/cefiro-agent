package mountmaintenance

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"context"
	"errors"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
	"testing"
)

func TestMaintenanceAdvanceRequiresCurrentOperationAndVersion(t *testing.T) {
	for _, scenario := range []string{"foreign operation", "unsupported action", "stale step", "resume"} {
		t.Run(scenario, func(t *testing.T) {
			c, _, req := fixture(t)
			ctx := context.Background()
			start(t, c, req)
			cm, j, err := c.loadJournal(ctx, req)
			require.NoError(t, err)
			live, err := c.inventory(ctx, req, false, j.Status.OperationID)
			require.NoError(t, err)
			cm.ResourceVersion = "current"
			req.ExpectedResourceVersion = "current"
			req.Action = "step"
			switch scenario {
			case "foreign operation":
				req.OperationId = "foreign"
			case "unsupported action":
				req.Action = "unsupported"
			case "stale step":
				req.ExpectedResourceVersion = "stale"
			case "resume":
				req.Action = "resume"
				req.MaintenanceApproved = true
				j.Failure = "previous transient failure"
			}
			state, err := c.advanceMaintenance(ctx, req, cm, j, live)
			if scenario == "foreign operation" || scenario == "unsupported action" {
				require.Error(t, err)
				require.Nil(t, state)
			} else {
				require.NoError(t, err)
				require.Equal(t, "preflight", state.Phase)
			}
			if scenario == "resume" {
				require.Empty(t, j.Failure)
			}
		})
	}
}

// Mount maintenance spec criterion 23: complete evidence stops counting while
// an approved workload is not recovered; status then answers a fresh plan,
// which itself waits for Ready consumers. Until a start replaces the journal,
// the evidence counts again once the workload recovers.
func TestCompletedMaintenanceLosesVerificationWhenRecoveryChanges(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	s := start(t, c, req)
	completeJournal(t, c, req)
	setPodReady(t, k, "app-0", false)
	status, err := c.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	require.False(t, status.Verified)
	require.False(t, status.ProvesRenewal(req.ClusterUid, req.Generation))
	require.Empty(t, status.OperationID)
	require.False(t, status.CanStart, "a fresh plan needs every consumer Ready")
	setPodReady(t, k, "app-0", true)
	status, err = c.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	require.Equal(t, s.OperationID, status.OperationID)
	require.True(t, status.ProvesRenewal(req.ClusterUid, req.Generation), "%v", status.Blockers)

	j := &journal{Status: cephx.MountMaintenance{Phase: "preflight"}, Failure: "eviction uncertain"}
	refreshMaintenanceStatus(j)
	require.Contains(t, j.Status.Blockers, "eviction uncertain")
}
func TestCancelledMaintenanceIsIdempotentAndUnapprovedStartsCannotWrite(t *testing.T) {
	c, _, req := fixture(t)
	j := &journal{Status: cephx.MountMaintenance{OperationID: "operation", Phase: "cancelled"}}
	req.OperationId = "operation"
	result, err := c.requestCancellation(context.Background(), req, nil, j)
	require.NoError(t, err)
	require.Equal(t, "cancelled", result.Phase)
	req.Action = "start"
	req.MaintenanceApproved = false
	wrote := false
	_, err = c.startMaintenance(context.Background(), req, nil, &inventory{}, &wrote)
	require.ErrorContains(t, err, "approve")
	require.False(t, wrote)

	// Through Execute: the unapproved start is refused as not started, and
	// nothing was written.
	c, k, req := fixture(t)
	req.Action = "start"
	req.MaintenanceApproved = false
	k.ClearActions()
	_, err = c.Execute(context.Background(), req)
	require.Error(t, err)
	require.True(t, cephx.MaintenanceNotStarted(err), "%v", err)
	for _, action := range k.Actions() {
		require.Containsf(t, []string{"get", "list", "watch"}, action.GetVerb(), "unexpected write to %s", action.GetResource().Resource)
	}
}
func TestEvictionDoesNotForceDeleteUncertainOrReplacedWorkloads(t *testing.T) {
	for _, scenario := range []string{"terminating", "ownership changed", "unavailable"} {
		t.Run(scenario, func(t *testing.T) {
			testEvictionDoesNotForceDeleteUncertainOrReplacedWorkloadsCase(t, scenario)
		})
	}
	require.False(t, evictedWorkloadsTerminated([]nodeState{{Evicted: []types.UID{"old"}}}, podRecords([]corev1.Pod{{ObjectMeta: metav1.ObjectMeta{UID: "old"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}})))
}
func TestRecoveryWaitsForReadyWorkloadsAndCompleteProbe(t *testing.T) {
	c, _, _ := fixture(t)
	node := &cephx.MountNode{Phase: "recovering"}
	// The fixture's StatefulSet still wants its replica, and none is Ready.
	j := &journal{Owners: []ownerState{{Namespace: "apps", Name: "app", Kind: "StatefulSet", UID: "owner", Ready: 1}}}
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
		t.Error("probe ran before workload readiness")
		return nil, nil
	}
	require.NoError(t, c.verifyNodeRecovery(context.Background(), j, &inventory{}, node))
	require.Equal(t, "recovering", node.Phase)
	j.Owners = nil
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) { return nil, nil }
	require.NoError(t, c.verifyNodeRecovery(context.Background(), j, &inventory{}, node))
	require.Equal(t, "recovering", node.Phase)
}

func testEvictionDoesNotForceDeleteUncertainOrReplacedWorkloadsCase(t *testing.T, scenario string) {
	t.Helper()
	c, k, _ := fixture(t)
	controlling := true
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "ns", UID: "uid", OwnerReferences: []metav1.OwnerReference{{UID: "owner", Controller: &controlling}}}}
	j := &journal{Owners: []ownerState{{UID: "owner"}}}
	node := &cephx.MountNode{Name: "node"}
	state := &nodeState{}
	if scenario == "terminating" {
		now := metav1.Now()
		pod.DeletionTimestamp = &now
	}
	if scenario == "ownership changed" {
		pod.OwnerReferences = nil
	}
	if scenario == "unavailable" {
		k.PrependReactor("create", "pods", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("response lost") })
	}
	record := newPodRecord(&pod)
	evicted, err := c.evictWorkload(context.Background(), j, node, state, &record)
	require.False(t, evicted)
	if scenario == "terminating" {
		require.NoError(t, err)
		require.Equal(t, "Waiting for workload termination", node.Message)
	} else {
		require.Error(t, err)
	}
	require.Empty(t, state.Evicted)
	for _, action := range k.Actions() {
		require.NotEqual(t, "delete", action.GetVerb())
	}
}
