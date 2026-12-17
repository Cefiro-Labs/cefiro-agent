package mountmaintenance

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// Mount maintenance spec criterion 13: a Released or Available Ceph volume has
// no consumer, so it neither blocks the plan nor counts as a managed volume;
// the probes still count any staging it left on a host.
func TestReleasedAndAvailablePVsDoNotBlock(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	csi := func() corev1.PersistentVolumeSource {
		return corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "rook.rbd.csi.ceph.com", VolumeHandle: "kept", VolumeAttributes: map[string]string{"clusterID": "rook"}, NodeStageSecretRef: &corev1.SecretReference{Namespace: "rook", Name: "node-key"}}}
	}
	// Retained after its claim was deleted: claimRef names a claim that is gone.
	released := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-released", UID: "released-uid"}, Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: "apps", Name: "deleted", UID: "deleted-claim"}, PersistentVolumeSource: csi()}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased}}
	// Pre-provisioned, never bound.
	available := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-available", UID: "available-uid"}, Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: csi()}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeAvailable}}
	legacy := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-legacy-released", UID: "legacy-uid"}, Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: "apps", Name: "old", UID: "old-claim"}, PersistentVolumeSource: corev1.PersistentVolumeSource{RBD: &corev1.RBDPersistentVolumeSource{}}}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased}}
	for _, pv := range []*corev1.PersistentVolume{released, available, legacy} {
		require.NoError(t, k.Tracker().Add(pv))
	}
	plan, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.Empty(t, plan.Blockers)
	require.True(t, plan.CanStart)
	require.Equal(t, 1, plan.VolumeCount, "only the bound volume is managed")

	// A bound volume with a stale binding still blocks, as before.
	pv, err := k.CoreV1().PersistentVolumes().Get(ctx, "pv", metav1.GetOptions{})
	require.NoError(t, err)
	pv.Spec.ClaimRef.UID = "old"
	pv.Status.Phase = corev1.VolumeBound
	require.NoError(t, k.Tracker().Update(corev1.SchemeGroupVersion.WithResource("persistentvolumes"), pv, ""))
	plan, err = c.Execute(ctx, req)
	require.NoError(t, err)
	require.Contains(t, plan.Blockers, cephVolumeLabel+"pv has an unverified claim binding")
}

// Mount maintenance spec criterion 13: a running Ceph-CSI image with no
// version tag (a digest-only pin, also behind a registry port, or an image ID)
// is never taken as compatible, and its blocker says why.
func TestDigestOnlyCSIImageGetsSpecificBlocker(t *testing.T) {
	const digest = "sha256:4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
	for _, tc := range []struct{ name, spec, running string }{
		{"digest-only pin", "quay.io/cephcsi/cephcsi@" + digest, "quay.io/cephcsi/cephcsi@" + digest},
		{"registry port without tag", "mirror.local:5000/storage/cephcsi@" + digest, "mirror.local:5000/storage/cephcsi@" + digest},
		{"image ID reported", "quay.io/cephcsi/cephcsi:v3.17.1", digest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			pod, err := k.CoreV1().Pods("rook").Get(ctx, "csi", metav1.GetOptions{})
			require.NoError(t, err)
			pod.Spec.Containers[0].Image = tc.spec
			pod.Status.ContainerStatuses[0].Image = tc.running
			_, err = k.CoreV1().Pods("rook").Update(ctx, pod, metav1.UpdateOptions{})
			require.NoError(t, err)
			plan, err := c.Execute(ctx, req)
			require.NoError(t, err)
			require.False(t, plan.CanStart)
			require.Equal(t, []string{"Ceph-CSI image " + tc.running + " reports no version tag; maintenance cannot verify CSI 3.17.1+"}, plan.Blockers)
		})
	}
}

// Mount maintenance spec criterion 13: a health warning Ceph reports muted
// (left out of its overall status) does not block; an unmuted warning and
// HEALTH_ERR still do.
func TestMutedHealthCheckDoesNotBlock(t *testing.T) {
	entities := `"entities":[{"name":"client.csi-rbd-node.2","key_type":"aes256k","pending_key_type":"none"},{"name":"client.csi-rbd-provisioner.2","key_type":"aes256k","pending_key_type":"none"},{"name":"client.csi-cephfs-node.2","key_type":"aes256k","pending_key_type":"none"},{"name":"client.csi-cephfs-provisioner.2","key_type":"aes256k","pending_key_type":"none"}],"insecure_codes":[],"muted_codes":[]`
	for _, tc := range []struct {
		name, raw string
		blocks    bool
	}{
		{"muted warning", `{"health_status":"HEALTH_OK","health_checks":["POOL_NO_REDUNDANCY"],"muted_health_checks":["POOL_NO_REDUNDANCY"],` + entities + `}`, false},
		{"unmuted warning next to a muted one", `{"health_status":"HEALTH_WARN","health_checks":["OSD_DOWN","POOL_NO_REDUNDANCY"],"muted_health_checks":["POOL_NO_REDUNDANCY"],` + entities + `}`, true},
		{"health error", `{"health_status":"HEALTH_ERR","health_checks":["POOL_NO_REDUNDANCY"],"muted_health_checks":["POOL_NO_REDUNDANCY"],` + entities + `}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := &inventory{}
			inspectCSIKeys(tc.raw, 2, i)
			if tc.blocks {
				require.NotEmpty(t, i.status.Blockers)
			} else {
				require.Empty(t, i.status.Blockers)
			}
		})
	}
}

// Mount maintenance spec criterion 10: the Eviction API refuses a pod that
// more than one disruption budget selects, so such a consumer blocks the plan
// and the blocker names the budgets; an eviction the API server answers with a
// 5xx carries the server's reason in its blocker.
func TestPodUnderTwoPDBsBlocksPlan(t *testing.T) {
	budget := func(name string, selector map[string]string) *policyv1.PodDisruptionBudget {
		return &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "apps", Generation: 1}, Spec: policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: selector}}, Status: policyv1.PodDisruptionBudgetStatus{ObservedGeneration: 1, DisruptionsAllowed: 1}}
	}
	labelled := func(t *testing.T, k interface {
		Tracker() ktesting.ObjectTracker
	}) {
		t.Helper()
		obj, err := k.Tracker().Get(podsResource, "apps", "app-0")
		require.NoError(t, err)
		pod := obj.(*corev1.Pod).DeepCopy()
		pod.Labels = map[string]string{"app": "x", "tier": "db"}
		require.NoError(t, k.Tracker().Update(podsResource, pod, "apps"))
	}
	t.Run("plan", func(t *testing.T) {
		c, k, req := fixture(t)
		ctx := context.Background()
		labelled(t, k)
		_, err := k.PolicyV1().PodDisruptionBudgets("apps").Create(ctx, budget("pdb-b", map[string]string{"tier": "db"}), metav1.CreateOptions{})
		require.NoError(t, err)
		plan, err := c.Execute(ctx, req)
		require.NoError(t, err)
		require.True(t, plan.CanStart, "one budget that allows a disruption does not block: %v", plan.Blockers)
		_, err = k.PolicyV1().PodDisruptionBudgets("apps").Create(ctx, budget("pdb-a", map[string]string{"app": "x"}), metav1.CreateOptions{})
		require.NoError(t, err)
		plan, err = c.Execute(ctx, req)
		require.NoError(t, err)
		require.False(t, plan.CanStart)
		require.Equal(t, []string{"Pod apps/app-0 is selected by more than one PodDisruptionBudget (pdb-a, pdb-b); Kubernetes cannot evict it"}, plan.Blockers)
	})
	t.Run("eviction answered 5xx", func(t *testing.T) {
		c, k, req := fixture(t)
		draining := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
		const reason = "This pod has more than one PodDisruptionBudget, which the eviction subresource does not support."
		k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() != "eviction" {
				return false, nil, nil
			}
			return true, nil, &apierrors.StatusError{ErrStatus: metav1.Status{Status: metav1.StatusFailure, Code: http.StatusInternalServerError, Reason: metav1.StatusReasonInternalError, Message: reason}}
		})
		s := advance(t, c, req, draining)
		require.Len(t, s.Blockers, 1)
		require.True(t, strings.HasPrefix(s.Blockers[0], "eviction of apps/app-0 was not confirmed; no forced deletion attempted"), s.Blockers[0])
		require.Contains(t, s.Blockers[0], reason)
		require.Equal(t, "draining", s.Nodes[0].Phase)
	})
}

// Mount maintenance spec criterion 36: a cordon cannot keep a consumer off
// its node when its controller sets spec.nodeName in the pod template or the
// consumer tolerates the unschedulable taint; every eviction would bring it
// back, so the plan blocks and names it. A controller that cannot be read
// blocks too; one that is gone creates no replacement.
func TestPlanBlocksNodePinnedOrUnschedulableTolerantConsumers(t *testing.T) {
	statefulSets := appsv1.SchemeGroupVersion.WithResource("statefulsets")
	tolerate := func(toleration corev1.Toleration) func(*testing.T, *kubefake.Clientset) {
		return func(t *testing.T, k *kubefake.Clientset) {
			obj, err := k.Tracker().Get(podsResource, "apps", "app-0")
			require.NoError(t, err)
			pod := obj.(*corev1.Pod).DeepCopy()
			pod.Spec.Tolerations = append(pod.Spec.Tolerations, toleration)
			require.NoError(t, k.Tracker().Update(podsResource, pod, "apps"))
		}
	}
	for _, tc := range []struct {
		name    string
		change  func(*testing.T, *kubefake.Clientset)
		blocker string
	}{
		{"blanket toleration", tolerate(corev1.Toleration{Operator: corev1.TolerationOpExists}), "Workload apps/app-0 tolerates the node.kubernetes.io/unschedulable taint"},
		{"unschedulable toleration", tolerate(corev1.Toleration{Key: corev1.TaintNodeUnschedulable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}), "Workload apps/app-0 tolerates the node.kubernetes.io/unschedulable taint"},
		{"unschedulable toleration without effect", tolerate(corev1.Toleration{Key: corev1.TaintNodeUnschedulable}), "Workload apps/app-0 tolerates the node.kubernetes.io/unschedulable taint"},
		{"another effect", tolerate(corev1.Toleration{Key: corev1.TaintNodeUnschedulable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute}), ""},
		{"another taint", tolerate(corev1.Toleration{Key: "node.kubernetes.io/not-ready", Operator: corev1.TolerationOpExists}), ""},
		{"pinned template", func(t *testing.T, k *kubefake.Clientset) {
			obj, err := k.Tracker().Get(statefulSets, "apps", "app")
			require.NoError(t, err)
			set := obj.(*appsv1.StatefulSet).DeepCopy()
			set.Spec.Template.Spec.NodeName = "node"
			require.NoError(t, k.Tracker().Update(statefulSets, set, "apps"))
		}, "Workload controller StatefulSet apps/app sets spec.nodeName in its pod template"},
		{"unreadable controller", func(_ *testing.T, k *kubefake.Clientset) { denyStatefulSets(k) }, "Workload controller StatefulSet apps/app cannot be read"},
		{"controller gone", func(t *testing.T, k *kubefake.Clientset) {
			require.NoError(t, k.Tracker().Delete(statefulSets, "apps", "app"))
		}, ""},
		{"controller replaced under the same name", func(t *testing.T, k *kubefake.Clientset) {
			// The consumer's controller is gone; its name now belongs to
			// another StatefulSet, whose pinned template creates no
			// replacement of this consumer.
			obj, err := k.Tracker().Get(statefulSets, "apps", "app")
			require.NoError(t, err)
			set := obj.(*appsv1.StatefulSet).DeepCopy()
			set.UID = "another-owner"
			set.Spec.Template.Spec.NodeName = "node"
			require.NoError(t, k.Tracker().Update(statefulSets, set, "apps"))
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, k, req := fixture(t)
			tc.change(t, k)
			plan, err := c.Execute(context.Background(), req)
			require.NoError(t, err)
			if tc.blocker == "" {
				require.Empty(t, plan.Blockers)
				require.True(t, plan.CanStart)
				return
			}
			require.False(t, plan.CanStart)
			require.Len(t, plan.Blockers, 1)
			require.Contains(t, plan.Blockers[0], tc.blocker)
			req.Action, req.MaintenanceApproved, req.ReviewToken, req.OperationId = "start", true, plan.ReviewToken, "f14e3b8f-0e6f-40d2-8f8a-78663d74761e"
			_, err = c.Execute(context.Background(), req)
			require.True(t, cephx.MaintenanceNotStarted(err), "%v", err)
		})
	}
}

// statefulSetReads counts the StatefulSet reads the agent sent.
func statefulSetReads(k *kubefake.Clientset) int {
	n := 0
	for _, action := range k.Actions() {
		if action.GetVerb() == "get" && action.GetResource().Resource == "statefulsets" {
			n++
		}
	}
	return n
}

// Mount maintenance spec criterion 36: plan and status, which the panel polls
// every 6 s, reuse for a minute a controller read that added no blocker. A
// read that blocks is repeated on every one, so a fixed template shows at
// once, and a start reads every controller, so a template pinned since the
// last read still refuses it.
func TestPlanReadsEachControllerOncePerMinute(t *testing.T) {
	c, k, req := fixture(t)
	clock := useClock(c)
	ctx := context.Background()
	statefulSets := appsv1.SchemeGroupVersion.WithResource("statefulsets")
	status := func() *cephx.MountMaintenance {
		t.Helper()
		s, err := c.Execute(ctx, freshRequest(req, "status"))
		require.NoError(t, err)
		return s
	}
	pin := func(node string) {
		t.Helper()
		obj, err := k.Tracker().Get(statefulSets, "apps", "app")
		require.NoError(t, err)
		set := obj.(*appsv1.StatefulSet).DeepCopy()
		set.Spec.Template.Spec.NodeName = node
		require.NoError(t, k.Tracker().Update(statefulSets, set, "apps"))
	}

	require.True(t, status().CanStart)
	require.Equal(t, 1, statefulSetReads(k))
	// An inventory that does not list the owner (another CephCluster's
	// status, or its consumer briefly gone) keeps its read.
	obj, err := k.Tracker().Get(podsResource, "apps", "app-0")
	require.NoError(t, err)
	consumer := obj.(*corev1.Pod).DeepCopy()
	require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
	status()
	require.NoError(t, k.Tracker().Add(consumer))
	clock.now = clock.now.Add(59 * time.Second)
	require.True(t, status().CanStart)
	require.Equal(t, 1, statefulSetReads(k), "a read that added no blocker is reused for a minute")
	clock.now = clock.now.Add(2 * time.Second)
	require.True(t, status().CanStart)
	require.Equal(t, 2, statefulSetReads(k), "and read again after it")

	pin("node")
	plan := status()
	require.True(t, plan.CanStart, "within the minute, status reuses the earlier read")
	require.Equal(t, 2, statefulSetReads(k))
	start := freshRequest(req, "start")
	start.MaintenanceApproved, start.ReviewToken, start.OperationId = true, plan.ReviewToken, "f14e3b8f-0e6f-40d2-8f8a-78663d74761e"
	_, err = c.Execute(ctx, start)
	require.True(t, cephx.MaintenanceNotStarted(err), "a start reads the controller: %v", err)
	require.Equal(t, 3, statefulSetReads(k))

	for reads := 4; reads <= 5; reads++ {
		blocked := status()
		require.False(t, blocked.CanStart)
		require.Contains(t, strings.Join(blocked.Blockers, "\n"), "sets spec.nodeName in its pod template")
		require.Equal(t, reads, statefulSetReads(k), "a read that blocks is repeated")
	}
	pin("")
	require.True(t, status().CanStart, "a fixed template shows at once")
	require.Equal(t, 6, statefulSetReads(k))

	// An unreadable controller blocks, and is read again on every status.
	clock.now = clock.now.Add(61 * time.Second)
	denied := true
	k.PrependReactor("get", "statefulsets", func(a ktesting.Action) (bool, runtime.Object, error) {
		if !denied {
			return false, nil, nil
		}
		return true, nil, apierrors.NewServiceUnavailable("unavailable")
	})
	for reads := 7; reads <= 8; reads++ {
		blocked := status()
		require.Contains(t, strings.Join(blocked.Blockers, "\n"), "cannot be read to verify that a cordon keeps its replacements off the node")
		require.Equal(t, reads, statefulSetReads(k), "a read that fails is repeated")
	}
	denied = false
	require.True(t, status().CanStart)
	require.Equal(t, 9, statefulSetReads(k))
}
