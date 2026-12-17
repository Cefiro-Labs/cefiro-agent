package mountmaintenance

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

// consumerPod is a pod on the fixture's node that mounts its managed claim.
func consumerPod(name string, uid types.UID, owner metav1.OwnerReference, ready bool) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: name, UID: uid, OwnerReferences: []metav1.OwnerReference{owner}},
		Spec:       corev1.PodSpec{NodeName: "node", Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}}},
	}
}

func controllerRef(kind, name string, uid types.UID) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: "apps/v1", Kind: kind, Name: name, UID: uid, Controller: ptr.To(true)}
}

// evictByDeleting makes an accepted eviction remove the pod at once.
func evictByDeleting(k *kubefake.Clientset) {
	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "eviction" {
			return false, nil, nil
		}
		e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
		return true, nil, k.Tracker().Delete(podsResource, e.Namespace, e.Name)
	})
}

// setReplicas changes the desired replicas of an apps/v1 controller, as an
// HPA, a rollout or an operator does.
func setReplicas(t *testing.T, k *kubefake.Clientset, kind, name string, replicas int32) {
	t.Helper()
	ctx := context.Background()
	switch kind {
	case "StatefulSet":
		set, err := k.AppsV1().StatefulSets("apps").Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		set.Spec.Replicas = &replicas
		_, err = k.AppsV1().StatefulSets("apps").Update(ctx, set, metav1.UpdateOptions{})
		require.NoError(t, err)
	case "ReplicaSet":
		set, err := k.AppsV1().ReplicaSets("apps").Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		set.Spec.Replicas = &replicas
		_, err = k.AppsV1().ReplicaSets("apps").Update(ctx, set, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
}

func setPodReady(t *testing.T, k *kubefake.Clientset, name string, ready bool) {
	t.Helper()
	obj, err := k.Tracker().Get(podsResource, "apps", name)
	require.NoError(t, err)
	pod := obj.(*corev1.Pod).DeepCopy()
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	if ready {
		pod.Status.Conditions[0].Status = corev1.ConditionTrue
	}
	require.NoError(t, k.Tracker().Update(podsResource, pod, "apps"))
}

// advanceToComplete steps a fault-free run until it completes.
func advanceToComplete(t *testing.T, c *Controller, req *v1.CephxMountMaintenanceRequest, s *cephx.MountMaintenance) *cephx.MountMaintenance {
	t.Helper()
	for n := 0; n < 8 && s.Phase != "complete"; n++ {
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
	}
	require.Equal(t, "complete", s.Phase, "node phase %s, message %q", s.Nodes[0].Phase, s.Nodes[0].Message)
	require.True(t, s.Verified)
	return s
}

// Mount maintenance spec criterion 23: an owner scaled down (an HPA, a
// StatefulSet scaled by hand) recovers at its current desired replicas, below
// the Ready count approved at start, both during the run and after it.
func TestScaledDownOwnerCountsAsRecovered(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	app := controllerRef("StatefulSet", "app", "owner")
	require.NoError(t, k.Tracker().Add(consumerPod("app-1", "old-pod-1", app, true)))
	setReplicas(t, k, "StatefulSet", "app", 2)
	evictByDeleting(k)
	s := start(t, c, req)
	require.Equal(t, 2, storedJournal(t, k).Owners[0].Ready)
	s = advanceToNodePhase(t, c, req, s, "waiting_ready")

	// Overnight the StatefulSet is scaled to one replica: only app-0 returns.
	setReplicas(t, k, "StatefulSet", "app", 1)
	require.NoError(t, k.Tracker().Add(consumerPod("app-0", "new-pod", app, true)))
	s = advanceToComplete(t, c, req, s)

	// After completion it is scaled to zero, and its last pod goes.
	setReplicas(t, k, "StatefulSet", "app", 0)
	require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
	status, err := c.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	require.Equal(t, s.OperationID, status.OperationID)
	require.True(t, status.ProvesRenewal(req.ClusterUid, req.Generation), "%v", status.Blockers)
}

// Mount maintenance spec criterion 23: a Deployment rollout scales the
// approved ReplicaSet to zero under a new ReplicaSet. The superseded owner
// counts as recovered once its pods are gone, which is logged, and stays so
// when the Deployment's history limit deletes it.
func TestSupersededReplicaSetCountsAsRecovered(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	var logs bytes.Buffer
	c.log = slog.New(slog.NewJSONHandler(&logs, nil))
	require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
	require.NoError(t, k.Tracker().Add(&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "web-r1", UID: "r1"}, Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1))}}))
	require.NoError(t, k.Tracker().Add(consumerPod("web-r1-a", "web-a", controllerRef("ReplicaSet", "web-r1", "r1"), true)))
	evictByDeleting(k)
	s := start(t, c, req)
	s = advanceToNodePhase(t, c, req, s, "waiting_ready")

	setReplicas(t, k, "ReplicaSet", "web-r1", 0)
	require.NoError(t, k.Tracker().Add(&appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "web-r2", UID: "r2"}, Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1))}}))
	require.NoError(t, k.Tracker().Add(consumerPod("web-r2-b", "web-b", controllerRef("ReplicaSet", "web-r2", "r2"), true)))
	s = advanceToComplete(t, c, req, s)
	require.Contains(t, logs.String(), "apps/web-r1")
	require.Contains(t, logs.String(), "current desired replicas")

	require.NoError(t, k.Tracker().Delete(appsv1.SchemeGroupVersion.WithResource("replicasets"), "apps", "web-r1"))
	status, err := c.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	require.Equal(t, s.OperationID, status.OperationID)
	require.True(t, status.ProvesRenewal(req.ClusterUid, req.Generation), "%v", status.Blockers)
}

// Mount maintenance spec criterion 23: an approved owner that falls short of
// its approved Ready count and cannot be read is a blocker, during a run and
// for complete evidence, which keeps its operation; an owner whose name now
// belongs to another UID wants none.
func TestUnreadableOrReplacedOwnerRecovery(t *testing.T) {
	t.Run("unreadable owner during a run", func(t *testing.T) {
		c, k, req := fixture(t)
		evictByDeleting(k)
		s := start(t, c, req) // the plan reads the owner (criterion 36)
		denyStatefulSets(k)
		s = advanceToNodePhase(t, c, req, s, "waiting_ready")
		s = advance(t, c, req, s)
		require.Equal(t, "waiting_ready", s.Nodes[0].Phase)
		require.Contains(t, strings.Join(s.Blockers, "\n"), "StatefulSet apps/app cannot be read to verify its recovery")
	})
	t.Run("unreadable owner of complete evidence", func(t *testing.T) {
		c, k, req := fixture(t)
		ctx := context.Background()
		s := start(t, c, req)
		completeJournal(t, c, req)
		require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
		denyStatefulSets(k)
		status, err := c.Execute(ctx, freshRequest(req, "status"))
		require.NoError(t, err)
		require.Equal(t, s.OperationID, status.OperationID, "unverifiable evidence is kept, not replaced")
		require.False(t, status.Verified)
		require.False(t, status.ProvesRenewal(req.ClusterUid, req.Generation))
		require.Contains(t, strings.Join(status.Blockers, "\n"), "StatefulSet apps/app cannot be read to verify its recovery")
	})
	t.Run("owner name taken by another UID", func(t *testing.T) {
		c, k, req := fixture(t)
		ctx := context.Background()
		s := start(t, c, req)
		completeJournal(t, c, req)
		// The StatefulSet is deleted and recreated under the same name: the
		// approved owner is gone and its pods with it.
		statefulSets := appsv1.SchemeGroupVersion.WithResource("statefulsets")
		require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
		require.NoError(t, k.Tracker().Delete(statefulSets, "apps", "app"))
		require.NoError(t, k.Tracker().Add(&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "app", UID: "owner-2"}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(int32(1))}}))
		require.NoError(t, k.Tracker().Add(consumerPod("app-0", "new-pod", controllerRef("StatefulSet", "app", "owner-2"), true)))
		status, err := c.Execute(ctx, freshRequest(req, "status"))
		require.NoError(t, err)
		require.Equal(t, s.OperationID, status.OperationID)
		require.True(t, status.ProvesRenewal(req.ClusterUid, req.Generation), "%v", status.Blockers)
	})
}

// denyStatefulSets makes every StatefulSet read forbidden.
func denyStatefulSets(k *kubefake.Clientset) {
	k.PrependReactor("get", "statefulsets", func(a ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "apps", Resource: "statefulsets"}, a.(ktesting.GetAction).GetName(), nil)
	})
}

// Mount maintenance spec criterion 15: during final verification a momentary
// readiness dip of an approved workload waits, as waiting_ready does, instead
// of pausing the run; the step that completes still requires recovery, and
// readiness that never returns is a blocker after a bounded number of checks.
func TestFinalVerificationWaitsOnReadinessDip(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	_, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	j.Status.Phase = "renewing"
	j.Status.Nodes[0].Phase = "verified"
	j.Status.Nodes[0].Message = "Full release and current CSI identity verified; workload readiness restored"
	probes := 0
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
		probes++
		return &MountProbe{Protocol: 1, CredentialUsers: []string{}}, nil
	}
	pods := func(ready bool) []podRecord {
		setPodReady(t, k, "app-0", ready)
		list, err := k.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		return podRecords(list.Items)
	}
	live := &inventory{pods: pods(false)}
	require.NoError(t, c.finalVerificationStep(ctx, j, live), "a readiness dip waits")
	require.Zero(t, probes)
	require.Zero(t, j.CredentialCheckIndex)
	require.Contains(t, j.Status.Nodes[0].Message, "workload readiness")
	live.pods = pods(true)
	require.NoError(t, c.finalVerificationStep(ctx, j, live))
	require.Equal(t, 1, j.CredentialCheckIndex)
	require.Equal(t, 1, probes)
	require.Equal(t, "Full release and current CSI identity verified; workload readiness restored", j.Status.Nodes[0].Message)

	live.pods = pods(false)
	require.NoError(t, c.finalVerificationStep(ctx, j, live))
	require.Equal(t, "renewing", j.Status.Phase, "completing still requires recovery")
	require.False(t, j.Status.Verified)
	live.pods = pods(true)
	require.NoError(t, c.finalVerificationStep(ctx, j, live))
	require.Equal(t, "complete", j.Status.Phase)
	require.True(t, j.Status.Verified)

	// Readiness that never returns pauses the run, after at least 15
	// minutes at the API worker's 3-second cadence.
	j.Status.Phase, j.Status.Verified, j.CredentialCheckIndex = "renewing", false, 0
	live.pods = pods(false)
	checks := 1
	for ; checks <= 1000; checks++ {
		if err = c.finalVerificationStep(ctx, j, live); err != nil {
			break
		}
	}
	require.ErrorContains(t, err, "final verification")
	require.GreaterOrEqual(t, checks, 300)
	require.False(t, j.Status.Verified)
}

// Mount maintenance spec criterion 23 and the Actions table: complete
// evidence whose workload recovery is revoked is replaceable. Status answers
// a fresh plan, and an approved start replaces the journal.
func TestRevokedEvidenceCanBeReplanned(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	old := start(t, c, req)
	completeJournal(t, c, req)
	// The consumer's pod is gone and its StatefulSet, still wanting a
	// replica, cannot recreate it (an exhausted quota): recovery is revoked.
	require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
	status, err := c.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	require.False(t, status.Verified)
	require.False(t, status.ProvesRenewal(req.ClusterUid, req.Generation))
	require.Empty(t, status.OperationID, "a fresh plan replaces revoked evidence")
	require.True(t, status.CanStart, "%v", status.Blockers)

	started, err := startFresh(t, c, req, nextOperation)
	require.NoError(t, err)
	require.Equal(t, nextOperation, started.OperationID)
	require.Equal(t, "preflight", started.Phase)
	require.NotEqual(t, old.OperationID, storedJournal(t, k).Status.OperationID)
}

func TestEarlierJournalNeedsCurrentPerClientEvidence(t *testing.T) {
	c, _, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	completeJournal(t, c, req)
	cm, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	j.PerClientEvidence = false
	_, err = c.save(ctx, cm, j)
	require.NoError(t, err)
	plan, err := c.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	require.False(t, plan.ProvesRenewal(req.ClusterUid, req.Generation))
	require.True(t, plan.CanStart)
	require.Empty(t, plan.OperationID)
}
