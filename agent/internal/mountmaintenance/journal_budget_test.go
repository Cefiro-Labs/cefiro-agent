package mountmaintenance

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

// The spec's journal bounds: 768 KiB for any checkpoint, 512 KiB for the
// journal a start writes plus one evicted UID (a quoted UUID and its comma)
// for each consumer.
const (
	specJournalLimit = 768 << 10
	specStartBudget  = 512 << 10
	specEvictedUID   = len(`"00000000-0000-0000-0000-000000000000",`)
)

// addConsumers adds n Ready consumers of the managed claim on the fixture's
// node, each under its own StatefulSet: the most journal per consumer.
func addConsumers(t *testing.T, k *kubefake.Clientset, n int) {
	t.Helper()
	for i := range n {
		owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "StatefulSet", Name: fmt.Sprintf("set-%d", i), UID: types.UID(fmt.Sprintf("set-owner-%d", i)), Controller: ptr.To(true)}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: fmt.Sprintf("set-%d-0", i), UID: types.UID(fmt.Sprintf("set-pod-%d", i)), OwnerReferences: []metav1.OwnerReference{owner}},
			Spec:       corev1.PodSpec{NodeName: "node", Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
		}
		require.NoError(t, k.Tracker().Add(pod))
	}
}

func configMapCreates(k *kubefake.Clientset) int {
	n := 0
	for _, action := range k.Actions() {
		if action.GetVerb() == "create" && action.GetResource().Resource == "configmaps" {
			n++
		}
	}
	return n
}

// Mount maintenance spec criterion 33: a plan whose start journal, with
// headroom for one evicted UID per consumer, exceeds the 512 KiB start budget
// is not startable, and its start is refused before anything is written.
func TestPlanBlocksJournalOverStartBudget(t *testing.T) {
	const added = 40
	consumers := added + 1 // the fixture's app-0
	ctx := context.Background()

	// The size of the journal a start really writes, with a short identity.
	c, k, req := fixture(t)
	addConsumers(t, k, added)
	start(t, c, req)
	base := len(storedJournal(t, k).Identity)
	cm, err := k.CoreV1().ConfigMaps("agent").Get(ctx, journalName, metav1.GetOptions{})
	require.NoError(t, err)
	written := len(cm.Data[journalDataKey])

	// planOf plans with the identity padded so that the start journal is size
	// bytes; the identity is the one field a start copies verbatim.
	planOf := func(t *testing.T, size int) (*Controller, *kubefake.Clientset, *cephx.MountMaintenance) {
		c, k, req := fixture(t)
		addConsumers(t, k, added)
		c.config.Identity = strings.Repeat("i", base+size-written)
		plan, err := c.Execute(ctx, req)
		require.NoError(t, err)
		return c, k, plan
	}

	_, _, plan := planOf(t, specStartBudget-consumers*specEvictedUID)
	require.True(t, plan.CanStart, "a journal that keeps room for every consumer's eviction fits: %v", plan.Blockers)
	require.Empty(t, plan.Blockers)

	// One byte more fits the 768 KiB limit at start, but a run that records
	// every consumer's eviction could not checkpoint.
	c, k, plan = planOf(t, specStartBudget-consumers*specEvictedUID+1)
	require.False(t, plan.CanStart)
	require.Equal(t, "blocked", plan.Phase)
	require.Contains(t, strings.Join(plan.Blockers, " "), "maintenance journal")

	req.Action = "start"
	req.MaintenanceApproved = true
	req.ReviewToken = plan.ReviewToken
	req.OperationId = "f14e3b8f-0e6f-40d2-8f8a-78663d74761e"
	k.ClearActions()
	_, err = c.Execute(ctx, req)
	require.Error(t, err)
	require.True(t, cephx.MaintenanceNotStarted(err), "a refused start is not started: %v", err)
	require.Zero(t, configMapCreates(k))
}

// Mount maintenance spec criterion 4: a start journal over the 768 KiB limit
// is refused before any write, so the start is NotStarted and logged, even
// when the plan's budget check did not catch it.
func TestOversizeStartJournalIsRefusedBeforeAnyWrite(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	var logs bytes.Buffer
	c.log = slog.New(slog.NewJSONHandler(&logs, nil))
	live, err := c.inventory(ctx, req, true, "")
	require.NoError(t, err)
	require.True(t, live.status.CanStart)
	c.config.Identity = strings.Repeat("x", specJournalLimit)
	req.Action = "start"
	req.MaintenanceApproved = true
	req.ReviewToken = live.status.ReviewToken
	req.OperationId = "f14e3b8f-0e6f-40d2-8f8a-78663d74761e"
	k.ClearActions()
	attempted := false
	_, err = c.startMaintenance(ctx, req, nil, live, &attempted)
	require.ErrorContains(t, err, "journal exceeds its limit")
	require.False(t, attempted, "nothing was written, so the start counts as not started")
	require.Zero(t, configMapCreates(k))
	require.Contains(t, logs.String(), "exceeds its limit")
	require.Contains(t, logs.String(), req.OperationId)
}

// Mount maintenance spec criterion 33: an evicted UID is kept while its pod
// exists and dropped at the next step once it is gone, so a long run does not
// grow the journal with every eviction.
func TestEvictedUIDsArePrunedWhenGone(t *testing.T) {
	c, k, req := fixture(t)
	draining := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "eviction" {
			return false, nil, nil
		}
		markTerminating(t, k, "apps", "app-0")
		return true, nil, nil
	})
	evicted := advance(t, c, req, draining)
	require.Equal(t, []types.UID{"old-pod"}, storedJournal(t, k).Nodes[0].Evicted)

	// Still terminating: the UID stays, it still gates waiting_ready.
	waiting := advance(t, c, req, evicted)
	require.Equal(t, "draining", waiting.Nodes[0].Phase)
	require.Equal(t, []types.UID{"old-pod"}, storedJournal(t, k).Nodes[0].Evicted)

	require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
	next := advance(t, c, req, waiting)
	require.Equal(t, "verifying_unmount", next.Nodes[0].Phase)
	require.Empty(t, storedJournal(t, k).Nodes[0].Evicted, "a UID whose pod is gone never matters again")
}
