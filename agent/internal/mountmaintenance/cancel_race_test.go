package mountmaintenance

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// versionJournal gives the journal ConfigMap a new resourceVersion on every
// write, as the API server does; the fake tracker leaves the field unchanged.
func versionJournal(k *kubefake.Clientset) {
	written := 0
	bump := func(a ktesting.Action) (bool, runtime.Object, error) {
		written++
		a.(interface{ GetObject() runtime.Object }).GetObject().(*corev1.ConfigMap).ResourceVersion = strconv.Itoa(written)
		return false, nil, nil
	}
	k.PrependReactor("create", "configmaps", bump)
	k.PrependReactor("update", "configmaps", bump)
}

// heldInspector lets each inventory's Ceph read through only when the test
// says so, which decides how long an action holds the controller's gate.
type heldInspector struct {
	CephxInspector
	proceed chan struct{}
}

func (n *heldInspector) InspectCephx(ctx context.Context, namespace string) (string, error) {
	<-n.proceed
	return n.CephxInspector.InspectCephx(ctx, namespace)
}

func maintenanceRequest(action, operation, version string) *v1.CephxMountMaintenanceRequest {
	return &v1.CephxMountMaintenanceRequest{Action: action, Namespace: "rook", ClusterName: "cluster", ClusterUid: "cluster-uid", Generation: 2, OperationId: operation, ExpectedResourceVersion: version}
}

// Criterion 19: cancel needs only the current operation. A cancel computed
// from a status read before a step checkpointed is applied, not answered with
// the unchanged status the API would take for an applied cancel.
func TestStaleCancelIsApplied(t *testing.T) {
	c, k, req := fixture(t)
	versionJournal(k)
	s := start(t, c, req)
	stale := s.ResourceVersion
	s = advance(t, c, req, s)
	require.NotEqual(t, stale, s.ResourceVersion, "the step must checkpoint a new version")
	state, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, stale))
	require.NoError(t, err)
	require.Equal(t, "cancelling", state.Phase)
	require.Empty(t, state.Blockers)
	saved := storedJournal(t, k)
	require.True(t, saved.Cancelling)
	require.Equal(t, "cancelling", saved.Status.Phase)
	// Only the current operation can be cancelled.
	_, err = c.Execute(context.Background(), maintenanceRequest("cancel", "f14e3b8f-0e6f-40d2-8f8a-000000000000", state.ResourceVersion))
	require.ErrorContains(t, err, "operation not found")
}

// Criterion 19, the race of finding hunt-mount-maintenance#0: the API's POST
// reads status (a full inventory under the gate), the running worker's next
// step queues behind it, and the cancel built from that status queues behind
// the step. The step checkpoints first, so the cancel carries a stale version;
// it must still cancel.
func TestCancelRacingAStepIsNotDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		versionJournal(k)
		s := start(t, c, req)
		held := &heldInspector{CephxInspector: c.inspector, proceed: make(chan struct{})}
		c.inspector = held
		type answer struct {
			state *cephx.MountMaintenance
			err   error
		}
		run := func(r *v1.CephxMountMaintenanceRequest) chan answer {
			done := make(chan answer, 1)
			go func() {
				state, err := c.Execute(context.Background(), r)
				done <- answer{state, err}
			}()
			return done
		}
		status := run(maintenanceRequest("status", "", ""))
		synctest.Wait() // status holds the gate inside its inventory
		step := run(maintenanceRequest("step", s.OperationID, s.ResourceVersion))
		synctest.Wait() // the worker's step waits for the gate
		held.proceed <- struct{}{}
		read := <-status
		require.NoError(t, read.err)
		require.Equal(t, s.ResourceVersion, read.state.ResourceVersion)
		synctest.Wait() // the step holds the gate inside its inventory
		cancel := run(maintenanceRequest("cancel", s.OperationID, read.state.ResourceVersion))
		synctest.Wait() // the cancel waits for the gate
		held.proceed <- struct{}{}
		stepped := <-step
		require.NoError(t, stepped.err)
		require.NotEqual(t, read.state.ResourceVersion, stepped.state.ResourceVersion, "the step must checkpoint before the cancel runs")
		cancelled := <-cancel
		require.NoError(t, cancelled.err)
		require.Equal(t, "cancelling", cancelled.state.Phase)
		require.True(t, storedJournal(t, k).Cancelling)
	})
}

// A cancel of a `complete` journal is applied too: the evidence is dropped
// (cancelling, never verified) and the next step ends it cancelled, with
// nothing to restore. The API never sends one, since completion closed the
// operation's reservation (criterion 7); only a new start replaces a complete
// journal otherwise.
func TestCancelOfCompleteJournalDropsItsEvidence(t *testing.T) {
	c, k, req := fixture(t)
	versionJournal(k)
	ctx := context.Background()
	s := start(t, c, req)
	completeJournal(t, c, req)
	status, err := c.Execute(ctx, maintenanceRequest("status", "", ""))
	require.NoError(t, err)
	require.Equal(t, s.OperationID, status.OperationID)
	require.True(t, status.ProvesRenewal(req.ClusterUid, req.Generation), "%v", status.Blockers)

	cancelling, err := c.Execute(ctx, maintenanceRequest("cancel", s.OperationID, status.ResourceVersion))
	require.NoError(t, err)
	require.Equal(t, "cancelling", cancelling.Phase)
	require.False(t, cancelling.Verified)
	require.False(t, cancelling.ProvesRenewal(req.ClusterUid, req.Generation))
	cancelled, err := c.Execute(ctx, maintenanceRequest("step", s.OperationID, cancelling.ResourceVersion))
	require.NoError(t, err)
	require.Equal(t, "cancelled", cancelled.Phase)
	require.False(t, cancelled.ProvesRenewal(req.ClusterUid, req.Generation))
}
