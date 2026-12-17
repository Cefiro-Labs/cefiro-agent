package mountmaintenance

import (
	"context"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

// threeNodes are the fixture's node and two more, in name order. Each runs one
// Ready replica of the fixture's StatefulSet on the managed claim.
var threeNodes = []string{"node", "node-b", "node-c"}

// threeNodeFixture adds node-c before node-b, so name order is not the order
// the API server returns them in.
func threeNodeFixture(t *testing.T) (*Controller, *kubefake.Clientset, *v1.CephxMountMaintenanceRequest) {
	t.Helper()
	c, k, req := fixture(t)
	for _, name := range []string{"node-c", "node-b"} {
		require.NoError(t, k.Tracker().Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid"), ResourceVersion: "1"}, Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: name + "-boot", KernelVersion: "7.0.1", OperatingSystem: "linux"}, Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}))
	}
	for i, node := range threeNodes[1:] {
		pod := consumerPod(fmtReplica(i+1), types.UID(fmtReplica(i+1)+"-uid"), controllerRef("StatefulSet", "app", "owner"), true)
		pod.Spec.NodeName = node
		require.NoError(t, k.Tracker().Add(pod))
	}
	setReplicas(t, k, "StatefulSet", "app", 3)
	return c, k, req
}

func fmtReplica(i int) string { return "app-" + string(rune('0'+i)) }

// renewalTrace is what a fault-free three-node run observed.
type renewalTrace struct {
	preflight []string // nodes probed during preflight, in order
	final     []string // nodes probed once every node was verified, in order
	status    *cephx.MountMaintenance
}

// runThreeNodeRenewal drives a fault-free operation on the three-node fixture
// to completion: evictions remove the pod, and the StatefulSet recreates it
// on its node once the node is uncordoned. At every checkpoint it requires
// that at most one node is between cordoning and waiting_ready, that at most
// one node carries this operation's marker, that only a node being drained,
// verified unmounted or restored holds recorded consumers (one node's pods at
// a time, as the start budget assumes), and that a node only starts once
// every earlier node is verified.
func runThreeNodeRenewal(t *testing.T) renewalTrace {
	t.Helper()
	c, k, req := threeNodeFixture(t)
	ctx := context.Background()
	evictByDeleting(k)
	trace := renewalTrace{}
	c.observe = func(_ context.Context, j *journal, node cephx.MountNode) (*MountProbe, error) {
		switch {
		case j.Status.Phase == "preflight":
			trace.preflight = append(trace.preflight, node.Name)
		case allVerified(j.Status.Nodes):
			trace.final = append(trace.final, node.Name)
		}
		return &MountProbe{Protocol: 1, CredentialUsers: []string{}}, nil
	}
	s := start(t, c, req)
	operation := s.OperationID
	for n := 0; n < 120 && s.Phase != "complete"; n++ {
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
		active, marked := 0, 0
		for i, node := range s.Nodes {
			if node.Phase != "pending" && node.Phase != "verified" {
				active++
				for _, earlier := range s.Nodes[:i] {
					require.Equal(t, "verified", earlier.Phase, "node %s started before %s was verified", node.Name, earlier.Name)
				}
			}
			live, err := k.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
			require.NoError(t, err)
			if live.Annotations[ownerAnnotation] == operation {
				marked++
				require.True(t, live.Spec.Unschedulable)
			} else if !live.Spec.Unschedulable {
				recreateReplica(t, k, live.Name)
			}
		}
		require.LessOrEqual(t, active, 1, "nodes renewed at once: %+v", s.Nodes)
		require.LessOrEqual(t, marked, 1, "nodes holding the marker at once")
		for i, state := range storedJournal(t, k).Nodes {
			if state.Consumers != nil {
				require.Contains(t, []string{"draining", "verifying_unmount", "restoring"}, s.Nodes[i].Phase, "node %s keeps its recorded consumers", s.Nodes[i].Name)
			}
		}
	}
	require.Equal(t, "complete", s.Phase)
	require.True(t, s.ProvesRenewal(req.ClusterUid, req.Generation), "%+v", s)
	trace.status = s
	return trace
}

func allVerified(nodes []cephx.MountNode) bool {
	for _, n := range nodes {
		if n.Phase != "verified" {
			return false
		}
	}
	return true
}

// recreateReplica puts back the StatefulSet replica of an uncordoned node, as
// the controller does after an eviction.
func recreateReplica(t *testing.T, k *kubefake.Clientset, node string) {
	t.Helper()
	for i, name := range threeNodes {
		if name != node {
			continue
		}
		replica := fmtReplica(i)
		if _, err := k.Tracker().Get(podsResource, "apps", replica); err == nil {
			return
		}
		pod := consumerPod(replica, types.UID(replica+"-replacement"), controllerRef("StatefulSet", "app", "owner"), true)
		pod.Spec.NodeName = node
		require.NoError(t, k.Tracker().Add(pod))
	}
}

// Mount maintenance spec criterion 15 and Purpose: on a cluster of three
// nodes, one node at a time is cordoned, drained, restored and verified, in
// name order, and only one node ever carries the operation's marker.
func TestRenewalAdvancesOneNodeAtATimeOnThreeNodes(t *testing.T) {
	s := runThreeNodeRenewal(t).status
	names := []string{}
	for _, node := range s.Nodes {
		names = append(names, node.Name)
		require.Equal(t, "verified", node.Phase)
		require.NotEmpty(t, node.UnmountedAt)
	}
	require.Equal(t, threeNodes, names)
}

// Mount maintenance spec criterion 15 (Operation phases, preflight): preflight
// probes every node once, in name order, before any node is disrupted.
func TestPreflightProbesNodesInNameOrder(t *testing.T) {
	require.Equal(t, threeNodes, runThreeNodeRenewal(t).preflight)
}

// Mount maintenance spec criterion 15: the operation completes only after a
// final probe of every node (the final placement can differ from the
// per-node check), each recording its credential verification.
func TestFinalVerificationProbesEveryNode(t *testing.T) {
	trace := runThreeNodeRenewal(t)
	require.Equal(t, threeNodes, trace.final)
	for _, node := range trace.status.Nodes {
		require.NotEmpty(t, node.CredentialsVerifiedAt, node.Name)
	}
}

// Mount maintenance spec criterion 38: terminal pods (Succeeded, or Failed
// such as a kubelet eviction leaves them) are not consumers. They do not block
// the plan or count as Ready, are never evicted, and do not hold their node in
// draining or send it back from verifying_unmount.
func TestTerminalPodsAreNotConsumers(t *testing.T) {
	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
		t.Run(string(phase), func(t *testing.T) {
			c, k, req := fixture(t)
			terminal := consumerPod("app-evicted", "terminal-pod", controllerRef("StatefulSet", "app", "owner"), false)
			terminal.Status.Phase = phase
			if phase == corev1.PodFailed {
				terminal.Status.Reason = "Evicted"
			}
			require.NoError(t, k.Tracker().Add(terminal))
			evictByDeleting(k)
			plan, err := c.Execute(context.Background(), req)
			require.NoError(t, err)
			require.Empty(t, plan.Blockers, "a terminal pod is not a consumer that must be Ready")
			require.Equal(t, []string{"apps/app-0"}, plan.Nodes[0].Workloads)
			s := start(t, c, req)
			require.Equal(t, 1, storedJournal(t, k).Owners[0].Ready, "a terminal pod is not counted as Ready")

			s = advanceToNodePhase(t, c, req, s, "verifying_unmount")
			s = advance(t, c, req, s)
			require.Equal(t, "restoring", s.Nodes[0].Phase, "a terminal pod does not send the node back to draining")
			require.Equal(t, []string{"app-0"}, evictions(k), "a terminal pod is never evicted")
		})
	}
}
