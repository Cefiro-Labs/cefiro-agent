package mountmaintenance

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

// rewriteStoredJournal edits the journal as stored, so a test can write what
// another agent version (or a hand edit) leaves in the ConfigMap.
func rewriteStoredJournal(t *testing.T, k *kubefake.Clientset, edit func(map[string]any)) {
	t.Helper()
	ctx := context.Background()
	cm, err := k.CoreV1().ConfigMaps("agent").Get(ctx, journalName, metav1.GetOptions{})
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal([]byte(cm.Data[journalDataKey]), &doc))
	edit(doc)
	data, err := json.Marshal(doc)
	require.NoError(t, err)
	cm.Data[journalDataKey] = string(data)
	_, err = k.CoreV1().ConfigMaps("agent").Update(ctx, cm, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// noEffects fails when the recorded actions cordon, restore or evict.
func noEffects(t *testing.T, k *kubefake.Clientset) {
	t.Helper()
	for _, action := range k.Actions() {
		require.False(t, action.GetVerb() == "patch" && action.GetResource().Resource == "nodes", "no node patch")
		require.False(t, action.GetSubresource() == "eviction", "no eviction")
	}
}

// Mount maintenance spec criterion 34: the journal records the fingerprint
// format it was written with, absent meaning 1. A format this agent does not
// know is never taken for a cluster change: a running operation stops, and
// complete evidence stops verifying but is kept, each with a blocker naming
// the format.
func TestJournalFingerprintVersionMismatchBlocksWithReason(t *testing.T) {
	ctx := context.Background()
	t.Run("a start records its format", func(t *testing.T) {
		c, k, req := fixture(t)
		start(t, c, req)
		cm, err := k.CoreV1().ConfigMaps("agent").Get(ctx, journalName, metav1.GetOptions{})
		require.NoError(t, err)
		require.Contains(t, cm.Data[journalDataKey], `"fingerprint_version":1`)
	})
	t.Run("absent means format 1", func(t *testing.T) {
		c, k, req := fixture(t)
		s := start(t, c, req)
		rewriteStoredJournal(t, k, func(doc map[string]any) { delete(doc, "fingerprint_version") })
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
	})
	t.Run("an unknown format stops a running operation", func(t *testing.T) {
		c, k, req := fixture(t)
		s := start(t, c, req)
		rewriteStoredJournal(t, k, func(doc map[string]any) { doc["fingerprint_version"] = 7 })
		k.ClearActions()
		s = advance(t, c, req, s)
		blockers := strings.Join(s.Blockers, " ")
		require.Contains(t, blockers, "fingerprint format 7")
		require.Contains(t, blockers, "cancel")
		require.NotContains(t, blockers, changedPlanBlocker, "an unknown format is not a cluster change")
		require.Equal(t, "preflight", s.Phase)
		noEffects(t, k)
	})
	t.Run("an unknown format revokes complete evidence without replacing it", func(t *testing.T) {
		c, k, req := fixture(t)
		s := start(t, c, req)
		completeJournal(t, c, req)
		rewriteStoredJournal(t, k, func(doc map[string]any) { doc["fingerprint_version"] = 7 })
		req.Action = "status"
		status, err := c.Execute(ctx, req)
		require.NoError(t, err)
		require.Equal(t, s.OperationID, status.OperationID, "an agent that knows the format can still verify it")
		require.False(t, status.Verified)
		require.False(t, status.ProvesRenewal(req.ClusterUid, req.Generation))
		require.Contains(t, strings.Join(status.Blockers, " "), "fingerprint format 7")
	})
}

// Mount maintenance spec criterion 34: format 1 is pinned. Changing what
// enters the fingerprint must add a format, not change this one, or every
// journal written before stops (running) or loses its evidence (complete).
func TestFingerprintFormatOneIsPinned(t *testing.T) {
	c, _, req := fixture(t)
	live, err := c.inventory(context.Background(), req, false, "")
	require.NoError(t, err)
	// The fixture's fingerprint as the agent computed it before formats were
	// recorded.
	const formatOne = "42d13530c893ecc0d7f42c9cfb099cb53598b4f7d01b4a1f4e83f853d8f803d2"
	require.Equal(t, formatOne, live.fingerprint)
	for _, version := range []int{0, 1} {
		got, known := live.fingerprintAt(version)
		require.True(t, known)
		require.Equal(t, formatOne, got)
	}
	_, known := live.fingerprintAt(fingerprintVersion + 1)
	require.False(t, known)
}

// Mount maintenance spec criterion 18: a journal whose preflight or
// credential-check index lies outside 0..node count, or whose probe failure
// or wait count is negative, is incomplete. A journal that loads has indexes every
// step can use: none panics, and none skips the probes of a node.
func FuzzLoadJournalRejectsOutOfRangeIndexes(f *testing.F) {
	for _, seed := range [][5]int{{0, 0, 0, 0, 0}, {1, 1, 2, 39, 299}, {-1, 0, 0, 0, 0}, {0, -1, 0, 0, 0}, {2, 0, 0, 0, 0}, {0, 2, 0, 0, 0}, {99, 0, 0, 0, 0}, {0, 0, -1, 0, 0}, {0, 0, 0, -1, 0}, {0, 0, 0, 0, -1}, {math.MinInt64, math.MaxInt64, 0, 0, 0}} {
		f.Add(seed[0], seed[1], seed[2], seed[3], seed[4])
	}
	f.Fuzz(func(t *testing.T, preflight, credential, failures, probeWaits, recoveryWaits int) {
		c, k, req := fixture(t)
		ctx := context.Background()
		start(t, c, req)
		rewriteStoredJournal(t, k, func(doc map[string]any) {
			doc["preflight_index"] = preflight
			doc["credential_check_index"] = credential
			doc["probe_failures"] = failures
			doc["probe_waits"] = probeWaits
			doc["recovery_waits"] = recoveryWaits
		})
		_, j, err := c.loadJournal(ctx, req)
		nodes := 1
		if preflight < 0 || preflight > nodes || credential < 0 || credential > nodes || failures < 0 || probeWaits < 0 || recoveryWaits < 0 {
			require.Error(t, err)
			require.Nil(t, j)
			return
		}
		require.NoError(t, err)
		require.Len(t, j.Status.Nodes, nodes)
		probed := 0
		c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
			probed++
			return nil, nil
		}
		j.Owners = nil
		require.NotPanics(t, func() { _ = c.preflightStep(ctx, j) })
		require.Equal(t, preflight < nodes, probed == 1, "a node short of the index is probed")
		probed = 0
		require.NotPanics(t, func() { _ = c.finalVerificationStep(ctx, j, &inventory{}) })
		require.Equal(t, credential < nodes, probed == 1, "a node short of the index is probed")
	})
}

// Mount maintenance spec criterion 35: a node carrying another operation's
// maintenance marker (for a new plan, any marker) blocks the plan, naming the
// node, the operation and the manual remedy, before any node is cordoned or
// drained. A cancellation that skips a replaced node leaves such a marker
// (TestCancellationSkipsDeletedOrReplacedNodes).
func TestPlanBlocksNodeWithForeignMarker(t *testing.T) {
	ctx := context.Background()
	const stale = "6c1d6f0e-2b7a-4c55-9a7e-0d9f2e1b3c4d"
	markerBlocker := func(t *testing.T, blockers []string, node string) string {
		t.Helper()
		for _, b := range blockers {
			if strings.Contains(b, "Node "+node+" ") && strings.Contains(b, stale) {
				return b
			}
		}
		require.Failf(t, "no marker blocker", "node %s, blockers %v", node, blockers)
		return ""
	}
	t.Run("a new plan", func(t *testing.T) {
		c, k, req := fixture(t)
		template, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
		require.NoError(t, err)
		left := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "m-stale", UID: "m-uid", Annotations: map[string]string{ownerAnnotation: stale}}, Spec: corev1.NodeSpec{Unschedulable: true}, Status: template.Status}
		_, err = k.CoreV1().Nodes().Create(ctx, left, metav1.CreateOptions{})
		require.NoError(t, err)
		plan, err := c.Execute(ctx, req)
		require.NoError(t, err)
		require.False(t, plan.CanStart)
		blocker := markerBlocker(t, plan.Blockers, "m-stale")
		require.Contains(t, blocker, ownerAnnotation)
		require.Contains(t, blocker, "remove the annotation")
		require.Contains(t, blocker, "uncordon")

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
		node.Annotations = map[string]string{ownerAnnotation: stale}
		node.Spec.Unschedulable = true
		_, err = k.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
		require.NoError(t, err)
		k.ClearActions()
		s = advance(t, c, req, s)
		markerBlocker(t, s.Blockers, "node")
		require.Equal(t, "preflight", s.Phase)
		noEffects(t, k)
	})
}
