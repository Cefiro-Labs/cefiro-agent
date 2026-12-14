package mountmaintenance

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
)

// Mount maintenance spec criterion: one inventory lists the claims once and
// reads each referenced Secret once, however many volumes share them, instead
// of one claim GET and one or two Secret GETs per volume.
func TestInventoryReadsEachSecretOnceAndListsClaims(t *testing.T) {
	c, k, req := fixture(t)
	for _, name := range []string{"pv-b", "pv-c", "pv-d"} {
		addValidCephVolume(t, k, name)
	}
	k.ClearActions()
	plan, err := c.Execute(context.Background(), req)
	require.NoError(t, err)
	require.Empty(t, plan.Blockers)
	require.Equal(t, 4, plan.VolumeCount)

	secretGets, claimGets, claimLists := map[string]int{}, 0, 0
	for _, action := range k.Actions() {
		switch {
		case action.GetResource().Resource == "secrets" && action.GetVerb() == "get":
			secretGets[action.GetNamespace()+"/"+action.(ktesting.GetAction).GetName()]++
		case action.GetResource().Resource == "persistentvolumeclaims" && action.GetVerb() == "get":
			claimGets++
		case action.GetResource().Resource == "persistentvolumeclaims" && action.GetVerb() == "list":
			claimLists++
		}
	}
	require.Equal(t, map[string]int{"rook/node-key": 1}, secretGets)
	require.Zero(t, claimGets)
	require.Equal(t, 1, claimLists)
}

// A failed claim list fails the inventory, like the other bounded lists: no
// partial plan is published.
func TestInventoryClaimListFailureIsAnError(t *testing.T) {
	c, k, req := fixture(t)
	k.PrependReactor("list", "persistentvolumeclaims", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("forbidden")
	})
	_, err := c.Execute(context.Background(), req)
	require.ErrorContains(t, err, "claim inventory unavailable")
}

// A claim the list does not return (or that binds another volume) still
// blocks the volume as an unverified binding.
func TestInventoryClaimListStillVerifiesTheBinding(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	claim, err := k.CoreV1().PersistentVolumeClaims("apps").Get(ctx, "data", metav1.GetOptions{})
	require.NoError(t, err)
	claim.Spec.VolumeName = "other"
	_, err = k.CoreV1().PersistentVolumeClaims("apps").Update(ctx, claim, metav1.UpdateOptions{})
	require.NoError(t, err)
	plan, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.Contains(t, plan.Blockers, cephVolumeLabel+"pv has an unverified claim binding")
}

// A pod that mounts a Ceph volume through a generic ephemeral volume (claim
// "<pod>-<volume>") is a consumer: it is inventoried on its node and drained.
func TestEphemeralCephVolumeConsumerIsDrained(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	addValidCephVolume(t, k, "eph-0-scratch")
	owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "eph", UID: "eph-owner", Controller: boolPtr(true)}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "eph-0", UID: types.UID("eph-pod"), OwnerReferences: []metav1.OwnerReference{owner}},
		Spec: corev1.PodSpec{NodeName: "node", Volumes: []corev1.Volume{{Name: "scratch", VolumeSource: corev1.VolumeSource{
			Ephemeral: &corev1.EphemeralVolumeSource{VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{}},
		}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	_, err := k.CoreV1().Pods("apps").Create(ctx, pod, metav1.CreateOptions{})
	require.NoError(t, err)

	plan, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.Empty(t, plan.Blockers)
	require.Contains(t, plan.Nodes[0].Workloads, "apps/eph-0")

	live := &inventory{claims: map[string]bool{"apps/eph-0-scratch": true}, pods: podRecords([]corev1.Pod{*pod})}
	require.True(t, usesClaims(&live.pods[0], live.claims))
	// Another pod's ephemeral volume of the same name is not this claim.
	other := pod.DeepCopy()
	other.Name = "eph-1"
	otherRecord := newPodRecord(other)
	require.False(t, usesClaims(&otherRecord, live.claims))
}

// Mount maintenance spec criterion: when a node goes back from
// verifying_unmount to draining, the probe taken before the bounce (stored
// result or pod still running) is discarded, so the next verification uses a
// probe started after the new consumer left.
func TestBounceToDrainingDiscardsEarlierProbe(t *testing.T) {
	for _, mode := range []string{"stored result", "probe running"} {
		t.Run(mode, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			start(t, c, req)
			_, j, err := c.loadJournal(ctx, req)
			require.NoError(t, err)
			node := &j.Status.Nodes[0]
			require.NoError(t, c.cordon(ctx, j, *node, false))
			node.Phase = "verifying_unmount"
			j.ProbeName = "probe-earlier"
			j.ProbeUID = "probe-earlier-uid"
			if mode == "stored result" {
				j.ProbeResult = &MountProbe{Protocol: 1, Nonce: "probe-earlier", CredentialUsers: []string{}}
			}
			consumer, err := k.CoreV1().Pods("apps").Get(ctx, "app-0", metav1.GetOptions{})
			require.NoError(t, err)
			live := &inventory{claims: map[string]bool{"apps/data": true}, pods: podRecords([]corev1.Pod{*consumer})}
			require.NoError(t, c.verifyNodeUnmount(ctx, j, live, node))
			require.Equal(t, "draining", node.Phase)
			require.Nil(t, j.ProbeResult, "the earlier result must not be reused")
			require.True(t, j.ProbeDiscard, "the earlier probe pod must be removed before a new one")
		})
	}
}

func boolPtr(b bool) *bool { return &b }
