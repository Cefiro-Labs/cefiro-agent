package mountmaintenance

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

// reregistered is the same agent installation after a reinstall with a new
// OAuth client: the journal ConfigMap survives, its identity does not match.
func reregistered(c *Controller) *Controller {
	config := c.config
	config.Identity = "new registration"
	next := New(c.kube, c.dynamic, c.inspector, config)
	next.observe = c.observe
	return next
}

func freshRequest(req *v1.CephxMountMaintenanceRequest, action string) *v1.CephxMountMaintenanceRequest {
	return &v1.CephxMountMaintenanceRequest{Action: action, Namespace: req.Namespace, ClusterName: req.ClusterName, ClusterUid: req.ClusterUid, Generation: req.Generation}
}

func startFresh(t *testing.T, c *Controller, req *v1.CephxMountMaintenanceRequest, operation string) (*cephx.MountMaintenance, error) {
	t.Helper()
	plan, err := c.Execute(context.Background(), freshRequest(req, "status"))
	require.NoError(t, err)
	r := freshRequest(req, "start")
	r.MaintenanceApproved = true
	r.ReviewToken = plan.ReviewToken
	r.OperationId = operation
	return c.Execute(context.Background(), r)
}

const nextOperation = "0b6f7d0e-5c1a-4a8e-9a43-3c7e2d1f9a10"

func TestForeignJournalKeepsItsProbeUntilGone(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	cm, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	j.ProbeSerial = 1
	j.ProbeName = probeName(j, j.Status.Nodes[0])
	j.ProbeUID = "old-pod-uid"
	_, err = c.save(ctx, cm, j)
	require.NoError(t, err)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: j.ProbeName, Namespace: c.config.Namespace, UID: j.ProbeUID, Labels: map[string]string{helperLabel: j.Status.OperationID}}}
	_, err = k.CoreV1().Pods(c.config.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	require.NoError(t, err)
	other := reregistered(c)
	plan, err := other.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	require.NotEmpty(t, plan.Blockers)
	_, err = startFresh(t, other, req, nextOperation)
	require.Error(t, err)
	require.Equal(t, j.ProbeUID, storedJournal(t, k).ProbeUID)
	require.NoError(t, k.CoreV1().Pods(c.config.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}))
	plan, err = startFresh(t, other, req, nextOperation)
	require.NoError(t, err)
	require.Equal(t, nextOperation, plan.OperationID)
}

// Mount maintenance spec criterion 18: a journal bound to another agent
// registration or CephCluster whose operation still holds a node is reported,
// not an error: status answers this cluster's identity with verified=false, no
// operation to resume or cancel, the journal's nodes, and a blocker naming the
// binding and the held node. Its operation is never advanced from here.
func TestForeignJournalStatusIsBlockerNotError(t *testing.T) {
	for _, tc := range []struct{ name, binding string }{
		{"another registration", "another agent registration"},
		{"another cluster", "another CephCluster (rook/cluster, UID cluster-uid)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			draining := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			other, r := c, freshRequest(req, "status")
			if tc.name == "another registration" {
				other = reregistered(c)
			} else {
				r.ClusterUid = "recreated-uid" // the CephCluster was deleted and recreated
			}
			state, err := other.Execute(ctx, r)
			require.NoError(t, err)
			require.Equal(t, 1, state.Protocol)
			require.Equal(t, r.ClusterUid, state.ClusterUID, "the API accepts only its own cluster's identity")
			require.False(t, state.Verified)
			require.False(t, state.CanStart)
			require.Empty(t, state.OperationID, "nothing here can resume or cancel another binding's operation")
			require.Empty(t, state.ReviewToken)
			require.Len(t, state.Blockers, 1)
			require.Contains(t, state.Blockers[0], tc.binding)
			require.Contains(t, state.Blockers[0], "node")
			require.NotContains(t, state.Blockers[0], "archive")
			require.Len(t, state.Nodes, 1)
			require.Equal(t, "draining", state.Nodes[0].Phase)
			require.False(t, state.ProvesRenewal(r.ClusterUid, r.Generation))

			for _, action := range []string{"step", "resume", "cancel"} {
				a := freshRequest(r, action)
				a.OperationId = draining.OperationID
				a.ExpectedResourceVersion = draining.ResourceVersion
				a.MaintenanceApproved = true
				_, err := other.Execute(ctx, a)
				require.ErrorContains(t, err, tc.binding, action)
				require.NotContains(t, err.Error(), "archive")
			}
			require.Equal(t, "identity", storedJournal(t, k).Identity, "the foreign journal is left as it is")
			require.Equal(t, draining.OperationID, storedJournal(t, k).Status.OperationID)
		})
	}
}

// Mount maintenance spec criterion 18: a foreign journal that holds nothing
// (complete, cancelled, or running with no node carrying its marker) is not
// adopted, so its evidence never verifies here, and a new approved start
// replaces it.
func TestTerminalForeignJournalIsReplaceable(t *testing.T) {
	for _, phase := range []string{"complete", "cancelled", "preflight"} {
		t.Run(phase, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			old := start(t, c, req)
			cm, j, err := c.loadJournal(ctx, req)
			require.NoError(t, err)
			j.Status.Phase = phase
			if phase == "complete" {
				j.Status.Verified = true
				j.Status.Nodes[0].Phase = "verified"
				j.Status.Nodes[0].UnmountedAt = "2026-09-14T00:00:00Z"
				j.Status.Nodes[0].CredentialsVerifiedAt = "2026-09-14T00:01:00Z"
			}
			_, err = c.save(ctx, cm, j)
			require.NoError(t, err)
			if phase == "complete" {
				own, err := c.Execute(ctx, freshRequest(req, "status"))
				require.NoError(t, err)
				require.True(t, own.ProvesRenewal(req.ClusterUid, req.Generation), "the registration that ran it keeps its evidence")
			}

			other := reregistered(c)
			var logs bytes.Buffer
			other.log = slog.New(slog.NewJSONHandler(&logs, nil))
			plan, err := other.Execute(ctx, freshRequest(req, "status"))
			require.NoError(t, err)
			require.Empty(t, plan.OperationID)
			require.False(t, plan.Verified)
			require.False(t, plan.ProvesRenewal(req.ClusterUid, req.Generation), "another registration's evidence is never adopted")
			require.True(t, plan.CanStart, "%v", plan.Blockers)

			started, err := startFresh(t, other, req, nextOperation)
			require.NoError(t, err)
			require.Equal(t, nextOperation, started.OperationID)
			require.Equal(t, "preflight", started.Phase)
			stored := storedJournal(t, k)
			require.Equal(t, "new registration", stored.Identity)
			require.Equal(t, nextOperation, stored.Status.OperationID)
			require.NotEqual(t, old.OperationID, stored.Status.OperationID)
			require.Contains(t, logs.String(), "replaced a journal")
			require.Contains(t, logs.String(), old.OperationID)
		})
	}
}

// Mount maintenance spec criterion 18: a start never replaces a foreign
// journal whose marker a node still carries, or whose nodes cannot be read; the
// refusal writes nothing and is NotStarted. Once the marker is removed by
// hand, a new plan can start.
func TestForeignJournalWithMarkerStillRefusesStart(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	draining := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
	other := reregistered(c)

	refuse := func(t *testing.T) {
		t.Helper()
		r := freshRequest(req, "start")
		r.MaintenanceApproved = true
		r.ReviewToken = draining.ReviewToken
		r.OperationId = nextOperation
		k.ClearActions()
		_, err := other.Execute(ctx, r)
		require.Error(t, err)
		require.True(t, cephx.MaintenanceNotStarted(err), "a refused replacement writes nothing: %v", err)
		for _, action := range k.Actions() {
			require.False(t, action.GetResource().Resource == "configmaps" && action.GetVerb() != "get", "no journal write")
			require.False(t, action.GetResource().Resource == "nodes" && action.GetVerb() == "patch", "no node patch")
		}
		require.Equal(t, draining.OperationID, storedJournal(t, k).Status.OperationID)
	}
	refuse(t)
	node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, node.Spec.Unschedulable)
	require.Equal(t, draining.OperationID, node.Annotations[ownerAnnotation])

	t.Run("unreadable nodes fail closed", func(t *testing.T) {
		k.PrependReactor("list", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("unavailable")
		})
		defer func() { k.ReactionChain = k.ReactionChain[1:] }()
		state, err := other.Execute(ctx, freshRequest(req, "status"))
		require.NoError(t, err)
		require.False(t, state.CanStart)
		require.Contains(t, strings.Join(state.Blockers, " "), "cannot be verified")
		refuse(t)
	})

	// The operator removes the marker and restores scheduling by hand.
	node.Annotations = nil
	node.Spec.Unschedulable = false
	_, err = k.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
	require.NoError(t, err)
	started, err := startFresh(t, other, req, nextOperation)
	require.NoError(t, err)
	require.Equal(t, nextOperation, started.OperationID)
	require.Equal(t, "new registration", storedJournal(t, k).Identity)
}
