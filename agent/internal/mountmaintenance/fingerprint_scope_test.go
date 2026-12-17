package mountmaintenance

import (
	"context"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const changedPlanBlocker = "Nodes, volumes, or CSI credentials changed"

// addValidCephVolume provisions another PV with the current CSI credential: it
// can only be staged with that credential, which the live inventory verifies.
func addValidCephVolume(t *testing.T, k *fake.Clientset, name string) {
	t.Helper()
	ctx := context.Background()
	_, err := k.CoreV1().PersistentVolumes().Create(ctx, &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)}, Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: "apps", Name: name, UID: types.UID("claim-" + name)}, PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "rook.rbd.csi.ceph.com", VolumeHandle: name, VolumeAttributes: map[string]string{"clusterID": "rook"}, NodeStageSecretRef: &corev1.SecretReference{Namespace: "rook", Name: "node-key"}}}}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = k.CoreV1().PersistentVolumeClaims("apps").Create(ctx, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: name, UID: types.UID("claim-" + name)}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: name}}, metav1.CreateOptions{})
	require.NoError(t, err)
}

// touchCredentialMetadata changes only the Secret's metadata (a controller
// relabelling it): resourceVersion changes, the data CSI stages with does not.
func touchCredentialMetadata(t *testing.T, k *fake.Clientset) {
	t.Helper()
	secret, err := k.CoreV1().Secrets("rook").Get(context.Background(), "node-key", metav1.GetOptions{})
	require.NoError(t, err)
	secret.Labels = map[string]string{"reconciled": "again"}
	secret.ResourceVersion = "touched"
	_, err = k.CoreV1().Secrets("rook").Update(context.Background(), secret, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func completeJournal(t *testing.T, c *Controller, req *v1.CephxMountMaintenanceRequest) {
	t.Helper()
	cm, j, err := c.loadJournal(context.Background(), req)
	require.NoError(t, err)
	j.Status.Phase = "complete"
	j.Status.Verified = true
	j.Status.Nodes[0].Phase = "verified"
	j.Status.Nodes[0].UnmountedAt = "2026-09-14T00:00:00Z"
	j.Status.Nodes[0].CredentialsVerifiedAt = "2026-09-14T00:01:00Z"
	_, err = c.save(context.Background(), cm, j)
	require.NoError(t, err)
}

// Spec: docs/specs/agent-connection.md, Kubernetes RBAC. The chart grants
// Secret reads by name; a CSI Secret outside that list blocks the plan with
// the Helm value that grants it, not a misleading identity message.
func TestForbiddenCSISecretNamesTheHelmValue(t *testing.T) {
	c, k, req := fixture(t)
	k.PrependReactor("get", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, action.(k8stesting.GetAction).GetName(), nil)
	})
	status, err := c.Execute(context.Background(), req)
	require.NoError(t, err)
	require.False(t, status.CanStart)
	require.Contains(t, strings.Join(status.Blockers, "\n"), "CSI Secret rook/node-key that the agent may not read: add node-key to rbac.extraSecretNames")
}

// Churn that cannot reintroduce a mount staged with a previous credential
// (another valid Ceph PV, a deleted PV, a metadata-only Secret update) neither
// pauses a running operation nor revokes complete evidence.
func TestUnrelatedVolumeAndSecretChurnKeepsPlanAndEvidence(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	s := start(t, c, req)
	s = advance(t, c, req, s)
	addValidCephVolume(t, k, "pv-new")
	touchCredentialMetadata(t, k)
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers)
	require.Equal(t, "renewing", s.Phase, "the step advanced the operation")

	completeJournal(t, c, req)
	require.NoError(t, k.CoreV1().PersistentVolumes().Delete(ctx, "pv-new", metav1.DeleteOptions{}))
	addValidCephVolume(t, k, "pv-other")
	touchCredentialMetadata(t, k)
	req.Action = "status"
	status, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.Equal(t, s.OperationID, status.OperationID)
	require.True(t, status.ProvesRenewal(req.ClusterUid, req.Generation), "blockers: %v", status.Blockers)
}

// What can reintroduce or hide an old-credential mount still invalidates: new
// credential data, another credential reference, a node not in the plan, or a
// rebooted planned node.
func TestCredentialDataAndNodeChangesStillInvalidate(t *testing.T) {
	for _, mode := range []string{"secret data", "secret reference", "added node", "rebooted node"} {
		t.Run(mode, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			s := start(t, c, req)
			change := func() {
				switch mode {
				case "secret data":
					secret, err := k.CoreV1().Secrets("rook").Get(ctx, "node-key", metav1.GetOptions{})
					require.NoError(t, err)
					secret.Data["userKey"] = []byte("rotated-without-generation")
					_, err = k.CoreV1().Secrets("rook").Update(ctx, secret, metav1.UpdateOptions{})
					require.NoError(t, err)
				case "secret reference":
					_, err := k.CoreV1().Secrets("rook").Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "rook", Name: "other-key", UID: "other-key-uid"}, Data: map[string][]byte{"userID": []byte("csi-rbd-node.2"), "userKey": []byte("k")}}, metav1.CreateOptions{})
					require.NoError(t, err)
					pv, err := k.CoreV1().PersistentVolumes().Get(ctx, "pv", metav1.GetOptions{})
					require.NoError(t, err)
					pv.Spec.CSI.NodeStageSecretRef.Name = "other-key"
					_, err = k.CoreV1().PersistentVolumes().Update(ctx, pv, metav1.UpdateOptions{})
					require.NoError(t, err)
				case "added node":
					_, err := k.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "zz-autoscaled", UID: "new-uid"}, Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-2", KernelVersion: "7.0.1", OperatingSystem: "linux"}, Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}, metav1.CreateOptions{})
					require.NoError(t, err)
				case "rebooted node":
					node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
					require.NoError(t, err)
					node.Status.NodeInfo.BootID = "boot-after-reboot"
					_, err = k.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
					require.NoError(t, err)
				}
			}
			change()
			s = advance(t, c, req, s)
			require.Contains(t, strings.Join(s.Blockers, " "), changedPlanBlocker)

			c2, k2, req2 := fixture(t)
			c, k, req = c2, k2, req2
			start(t, c, req)
			completeJournal(t, c, req)
			change()
			req.Action = "status"
			status, err := c.Execute(ctx, req)
			require.NoError(t, err)
			require.False(t, status.ProvesRenewal(req.ClusterUid, req.Generation))
			require.Empty(t, status.OperationID, "a fresh plan replaces the invalidated evidence")
		})
	}
}

// The review token still binds every volume the operator approved.
func TestReviewTokenStillBindsVolumes(t *testing.T) {
	c, k, req := fixture(t)
	before, err := c.Execute(context.Background(), req)
	require.NoError(t, err)
	addValidCephVolume(t, k, "pv-new")
	after, err := c.Execute(context.Background(), req)
	require.NoError(t, err)
	require.NotEqual(t, before.ReviewToken, after.ReviewToken)
}
