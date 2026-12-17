package failover

import (
	"context"
	"testing"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

func fenceInput() wire.Input { return wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}} }

// activeSide is a side with a claim consumed by a pod on node n1.
func activeSide(t *testing.T, extra ...runtime.Object) *harness {
	typed := []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass(),
		pod("web", appNS, "n1", "data"), node("n1", "10.0.0.11"), node("n2", "10.0.0.12"), node("n3", "fd00::13")}
	return newHarness(t, append(typed, extra...))
}

// Criterion 32: the fence is the nodes of the consumers, as /32 (and /128), with
// the deprecated driver form when no NetworkFenceClass exists.
func TestFenceCutsOffTheConsumerNodesWithTheDriverForm(t *testing.T) {
	h := activeSide(t, pod("web6", appNS, "n3", "data"))
	resp, res := h.do(request(wire.ActionFence, fenceInput()))
	h.requireOK(resp, res)
	require.Equal(t, []string{"10.0.0.11/32", "fd00::13/128"}, res.Fence.CIDRs)
	require.Equal(t, []string{"n1", "n3"}, res.Fence.Nodes)
	require.Equal(t, []string{"create networkfences"}, h.writes())
	obj := h.dynamicGetCluster(fenceGVR, wire.FenceName(runID))
	require.Equal(t, "cefiro-fence-4f6c2d7e", obj.GetName())
	require.True(t, wire.HasCefiroLabels(obj.GetLabels(), group))
	require.Equal(t, runID, obj.GetLabels()[wire.RunLabel])
	spec := obj.Object["spec"].(map[string]any)
	require.Equal(t, "Fenced", spec["fenceState"])
	require.Equal(t, driver, spec["driver"])
	require.Equal(t, map[string]any{"name": "rook-csi-rbd-provisioner", "namespace": cephNS}, spec["secret"])
	require.Equal(t, map[string]any{"clusterID": "rook-ceph"}, spec["parameters"])
	require.NotContains(t, spec, "networkFenceClassName")
}

func TestFenceNamesTheDriversNetworkFenceClassWhenOneExists(t *testing.T) {
	class := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "csiaddons.openshift.io/v1alpha1", "kind": "NetworkFenceClass",
		"metadata": map[string]any{"name": "rbd-fence"}, "spec": map[string]any{"provisioner": driver}}}
	h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass(),
		pod("web", appNS, "n1", "data"), node("n1", "10.0.0.11")}, class)
	resp, res := h.do(request(wire.ActionFence, fenceInput()))
	h.requireOK(resp, res)
	spec := h.dynamicGetCluster(fenceGVR, wire.FenceName(runID)).Object["spec"].(map[string]any)
	require.Equal(t, "rbd-fence", spec["networkFenceClassName"])
	require.NotContains(t, spec, "driver")
}

func TestFenceIncludesEveryInternalIPOfADualStackNode(t *testing.T) {
	for _, ips := range [][]string{{"10.0.0.11", "fd00::11"}, {"fd00::11", "10.0.0.11"}} {
		n := node("n1", ips[0])
		n.Status.Addresses = append(n.Status.Addresses, corev1.NodeAddress{Type: corev1.NodeInternalIP, Address: ips[1]})
		h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass(),
			pod("web", appNS, "n1", "data"), n})
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireOK(resp, res)
		require.Equal(t, []string{"10.0.0.11/32", "fd00::11/128"}, res.Fence.CIDRs)
	}
}

// podNetworkNode is a node with a pod CIDR, as a cluster whose Ceph runs on the
// pod network has.
func podNetworkNode(name, ip, podCIDR string) *corev1.Node {
	n := node(name, ip)
	n.Spec.PodCIDRs = []string{podCIDR}
	return n
}

// Criterion 32: a client that holds the image open is fenced by the address
// Ceph reports for it. With Ceph on the pod network that is the node's address
// on that network, not its InternalIP: the lab trial of 2026-11-11 fenced the
// InternalIP alone and the node went on writing.
func TestFenceCutsTheAddressCephReportsForAClient(t *testing.T) {
	watch := func(h *harness, addr string) {
		h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{{Addr: addr}}
	}
	base := func(nodes ...runtime.Object) []runtime.Object {
		return append([]runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass()}, nodes...)
	}
	t.Run("on the node's InternalIP", func(t *testing.T) {
		h := newHarness(t, base(node("n2", "10.0.0.12")))
		watch(h, "10.0.0.12:0/55")
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireOK(resp, res)
		require.Equal(t, []string{"10.0.0.12/32"}, res.Fence.CIDRs)
		require.Equal(t, []string{"n2"}, res.Fence.Nodes)
	})
	t.Run("on the node's pod-network address, beside the InternalIP of its Pod's node", func(t *testing.T) {
		h := newHarness(t, base(podNetworkNode("n1", "192.168.100.209", "10.244.9.0/24"), podNetworkNode("n2", "192.168.100.210", "10.244.1.0/24"),
			pod("web", appNS, "n1", "data")))
		watch(h, "10.244.9.0:0/1962888420")
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireOK(resp, res)
		require.Equal(t, []string{"10.244.9.0/32", "192.168.100.209/32"}, res.Fence.CIDRs)
		require.Equal(t, []string{"n1"}, res.Fence.Nodes)
	})
	t.Run("on an address of no node", func(t *testing.T) {
		h := newHarness(t, base(node("n2", "10.0.0.12")))
		watch(h, "[fd00::77]:0/9")
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireOK(resp, res)
		require.Equal(t, []string{"fd00::77/128"}, res.Fence.CIDRs)
		require.Empty(t, res.Fence.Nodes)
	})
}

// hostNetworked puts a pod on its node's own addresses.
func hostNetworked(p *corev1.Pod, node, nodeIP string) *corev1.Pod {
	p.Spec.NodeName, p.Spec.HostNetwork, p.Status.PodIP = node, true, nodeIP
	return p
}

// Criterion 32: the fence is refused, before any write, when it would reach a
// Ceph daemon, the provisioner or the agent: one of them on host networking on
// a fenced node, or one whose own address is fenced. rook-ceph-exporter, on
// every node, is not one of them.
func TestFenceRefusesAnAddressTheClusterNeeds(t *testing.T) {
	for _, app := range []string{"rook-ceph-osd", "rook-ceph-mon", "rook-ceph-mgr", "rook-ceph-mds", "rook-ceph-rgw", "rook-ceph-rbd-mirror", "rook-ceph-nfs"} {
		t.Run(app+" on host networking", func(t *testing.T) {
			h := activeSide(t, hostNetworked(daemonPod("daemon", app, ""), "n1", "10.0.0.11"))
			resp, res := h.do(request(wire.ActionFence, fenceInput()))
			h.requireRefused(resp, res, wire.CodeForbiddenNode)
			require.Empty(t, h.writes())
		})
	}
	t.Run("the RBD provisioner of Rook on host networking", func(t *testing.T) {
		prov := hostNetworked(daemonPod("prov", "csi-rbdplugin-provisioner", ""), "n1", "10.0.0.11")
		prov.Namespace = "csi"
		h := activeSide(t, prov)
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireRefused(resp, res, wire.CodeForbiddenNode)
	})
	t.Run("the controller plugin whose own address holds the image", func(t *testing.T) {
		h := activeSide(t, daemonPod("ctrl", "rook-ceph.rbd.csi.ceph.com-ctrlplugin", "10.9.9.9"))
		h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{{Addr: "10.9.9.9:0/7"}}
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireRefused(resp, res, wire.CodeForbiddenNode)
		require.Empty(t, h.writes())
	})
	t.Run("the agent on host networking", func(t *testing.T) {
		h := activeSide(t, hostNetworked(pod("agent-0", agentNS, "n1"), "n1", "10.0.0.11"))
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireRefused(resp, res, wire.CodeForbiddenNode)
	})
	t.Run("a daemon on host networking on another node is no obstacle", func(t *testing.T) {
		h := activeSide(t, hostNetworked(daemonPod("osd", "rook-ceph-osd", ""), "n2", "10.0.0.12"),
			hostNetworked(daemonPod("exporter", "rook-ceph-exporter", ""), "n1", "10.0.0.11"))
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireOK(resp, res)
	})
	t.Run("a finished daemon pod", func(t *testing.T) {
		done := hostNetworked(daemonPod("osd-old", "rook-ceph-osd", ""), "n1", "10.0.0.11")
		done.Status.Phase = corev1.PodSucceeded
		h := activeSide(t, done)
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireOK(resp, res)
	})
}

// Criterion 32: a Ceph daemon, the provisioner or the agent on the pod network
// of a fenced node is no obstacle: the fence does not reach its address. A
// hyperconverged cluster runs an OSD on every node, and the lab trial showed
// the OSD, the rbd-mirror daemon and the provisioner of a fenced node at work.
func TestFenceSparesPodNetworkDaemonsOfAFencedNode(t *testing.T) {
	onNode := func(p *corev1.Pod, node string) *corev1.Pod {
		p.Spec.NodeName = node
		return p
	}
	agent := onNode(pod("agent-0", agentNS, "n1"), "n1")
	agent.Status.PodIP = "10.244.9.73"
	h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass(),
		podNetworkNode("n1", "192.168.100.209", "10.244.9.0/24"), pod("web", appNS, "n1", "data"), agent,
		onNode(daemonPod("osd", "rook-ceph-osd", "10.244.9.67"), "n1"),
		onNode(daemonPod("mirror", "rook-ceph-rbd-mirror", "10.244.9.74"), "n1"),
		onNode(daemonPod("ctrl", "rook-ceph.rbd.csi.ceph.com-ctrlplugin", "10.244.9.61"), "n1")})
	h.session.daemons = []cephcontract.DaemonClient{{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 4147, Addrs: []string{"10.244.9.74:0/5"}}}
	h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{{Addr: "10.244.9.0:0/1962888420", ID: 9}, {Addr: "10.244.9.74:0/5", ID: 4147}}
	resp, res := h.do(request(wire.ActionFence, fenceInput()))
	h.requireOK(resp, res)
	require.Equal(t, []string{"10.244.9.0/32", "192.168.100.209/32"}, res.Fence.CIDRs, "the rbd-mirror daemon's watcher is no consumer")
	require.Equal(t, []string{"n1"}, res.Fence.Nodes)
}

// Criterion 32: the rbd-mirror daemon of the peer cluster is not fenced: it
// watches the image from outside this cluster, Ceph names it, and a fence that
// cut it would cut the mirror link the failback needs.
func TestFenceSparesThePeersMirrorDaemon(t *testing.T) {
	h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass(),
		podNetworkNode("n1", "192.168.100.209", "10.244.9.0/24"), pod("web", appNS, "n1", "data")})
	h.session.daemons = []cephcontract.DaemonClient{{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 88}}
	h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{
		{Addr: "10.244.9.0:0/1962888420", ID: 9}, {Addr: "192.168.100.211:0/4242", ID: 88}}
	resp, res := h.do(request(wire.ActionFence, fenceInput()))
	h.requireOK(resp, res)
	require.Equal(t, []string{"10.244.9.0/32", "192.168.100.209/32"}, res.Fence.CIDRs)
}

// Criterion 32: a CephCluster on host networking, and a group with no consumer
// node, are refused before any write.
func TestFenceRefusesHostNetworkingAndNoConsumerNodes(t *testing.T) {
	t.Run("host network provider", func(t *testing.T) {
		h := activeSide(t)
		c := cluster()
		_ = unstructured.SetNestedField(c.Object, "host", "spec", "network", "provider")
		_, err := h.dyn.Resource(cephClusterGVR).Namespace(cephNS).Update(context.Background(), c, metav1.UpdateOptions{})
		require.NoError(t, err)
		h.dyn.ClearActions()
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireRefused(resp, res, wire.CodeHostNetwork)
	})
	t.Run("hostNetwork true", func(t *testing.T) {
		h := activeSide(t)
		c := cluster()
		_ = unstructured.SetNestedField(c.Object, true, "spec", "network", "hostNetwork")
		_, err := h.dyn.Resource(cephClusterGVR).Namespace(cephNS).Update(context.Background(), c, metav1.UpdateOptions{})
		require.NoError(t, err)
		h.dyn.ClearActions()
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireRefused(resp, res, wire.CodeHostNetwork)
	})
	t.Run("no consumer", func(t *testing.T) {
		h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass(), node("n1", "10.0.0.11")})
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireRefused(resp, res, wire.CodeNoConsumerNodes)
	})
	t.Run("a pod on a node with no IP", func(t *testing.T) {
		h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass(), pod("web", appNS, "n9", "data")})
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireRefused(resp, res, wire.CodeNoConsumerNodes)
	})
	t.Run("no run ID", func(t *testing.T) {
		h := activeSide(t)
		req := request(wire.ActionFence, fenceInput())
		req.RunId = ""
		resp, res := h.do(req)
		h.requireRefused(resp, res, wire.CodeInvalidRequest)
	})
}

// Criterion 32: a fence of the run's name is success when it is the same, and a
// conflict when it is another.
func TestFenceOfTheRunsNameThatExists(t *testing.T) {
	h := activeSide(t)
	resp, res := h.do(request(wire.ActionFence, fenceInput()))
	h.requireOK(resp, res)
	uid := res.Fence.UID
	h.dyn.ClearActions()
	h.kube.ClearActions()
	resp, res = h.do(request(wire.ActionFence, fenceInput()))
	h.requireOK(resp, res)
	require.Equal(t, uid, res.Fence.UID)
	require.Empty(t, h.writes(), "the same fence is success and writes nothing")

	own := h.dynamicGetCluster(fenceGVR, wire.FenceName(runID))
	own.SetGeneration(2)
	own.Object["spec"].(map[string]any)["fenceState"] = "Unfenced"
	own.Object["status"] = map[string]any{"result": "Succeeded"}
	_, err := h.dyn.Resource(fenceGVR).Update(context.Background(), own, metav1.UpdateOptions{})
	require.NoError(t, err)
	h.dyn.ClearActions()
	resp, res = h.do(request(wire.ActionFence, fenceInput()))
	h.requireRefused(resp, res, wire.CodeConflict)
	require.Empty(t, h.writes())

	h2 := activeSide(t)
	foreign := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "csiaddons.openshift.io/v1alpha1", "kind": "NetworkFence",
		"metadata": map[string]any{"name": wire.FenceName(runID)}, "spec": map[string]any{"cidrs": []any{"10.0.0.11/32"}}}}
	_, err = h2.dyn.Resource(fenceGVR).Create(context.Background(), foreign, metav1.CreateOptions{})
	require.NoError(t, err)
	h2.dyn.ClearActions()
	resp, res = h2.do(request(wire.ActionFence, fenceInput()))
	h2.requireRefused(resp, res, wire.CodeConflict)
}

func fenceOf(uid string, labelled bool) *unstructured.Unstructured {
	f := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "csiaddons.openshift.io/v1alpha1", "kind": "NetworkFence",
		"metadata": map[string]any{"name": wire.FenceName(runID)}, "spec": map[string]any{}}}
	f.SetUID(types.UID(uid))
	if labelled {
		f.SetLabels(wire.CefiroLabels(group))
	}
	return f
}

// Criterion 33: unfence deletes only a fence Cefiro made, by the UID the run
// recorded; one that is gone is success.
func TestUnfenceDeletesOnlyTheRunsFenceByUID(t *testing.T) {
	in := func(uid string) wire.Input { return wire.Input{FenceName: wire.FenceName(runID), FenceUID: uid} }
	t.Run("deleted by UID", func(t *testing.T) {
		h := newHarness(t, nil, fenceOf("fence-uid", true))
		resp, res := h.do(request(wire.ActionUnfence, in("fence-uid")))
		h.requireOK(resp, res)
		require.Equal(t, []string{"delete networkfences"}, h.writes())
		for _, a := range h.dyn.Actions() {
			if d, ok := a.(ktesting.DeleteActionImpl); ok {
				require.Equal(t, "fence-uid", string(*d.DeleteOptions.Preconditions.UID))
			}
		}
	})
	t.Run("absent is success", func(t *testing.T) {
		h := newHarness(t, nil)
		resp, res := h.do(request(wire.ActionUnfence, in("fence-uid")))
		h.requireOK(resp, res)
		require.Empty(t, h.writes())
	})
	t.Run("another UID", func(t *testing.T) {
		h := newHarness(t, nil, fenceOf("other", true))
		resp, res := h.do(request(wire.ActionUnfence, in("fence-uid")))
		h.requireRefused(resp, res, wire.CodeUIDMismatch)
	})
	t.Run("not Cefiro's", func(t *testing.T) {
		h := newHarness(t, nil, fenceOf("fence-uid", false))
		resp, res := h.do(request(wire.ActionUnfence, in("fence-uid")))
		h.requireRefused(resp, res, wire.CodeNotCefiro)
	})
	t.Run("a name that is not a Cefiro fence's", func(t *testing.T) {
		h := newHarness(t, nil)
		resp, res := h.do(request(wire.ActionUnfence, wire.Input{FenceName: "cluster-fence", FenceUID: "u"}))
		h.requireRefused(resp, res, wire.CodeNotCefiro)
	})
}

// Criterion 32: the fence is planned from every consumer, not from the bounded
// consumers answer: a client listed after more Pods than that answer holds is
// still fenced, and a client whose address cannot be read refuses the fence.
func TestFenceCoversEveryConsumerAndRefusesAnAddressItCannotRead(t *testing.T) {
	t.Run("past the bound of the consumers answer", func(t *testing.T) {
		objs := []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), rbdClass(), node("n1", "10.0.0.11"), node("n2", "10.0.0.12")}
		for i := 0; i <= wire.MaxConsumers; i++ {
			objs = append(objs, pod("p"+string(rune('a'+i%26))+string(rune('a'+i/26)), appNS, "n1", "data"))
		}
		h := newHarness(t, objs)
		h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{{Addr: "10.0.0.12:0/55"}}
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireOK(resp, res)
		require.Equal(t, []string{"10.0.0.11/32", "10.0.0.12/32"}, res.Fence.CIDRs)
		require.Equal(t, []string{"n1", "n2"}, res.Fence.Nodes)
	})
	t.Run("an address that cannot be read", func(t *testing.T) {
		h := activeSide(t)
		h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{{Addr: "v2:not-an-ip:0/7"}}
		resp, res := h.do(request(wire.ActionFence, fenceInput()))
		h.requireRefused(resp, res, wire.CodeNoConsumerNodes)
		require.Empty(t, h.writes())
	})
}

// Criterion 32 (another CephCluster of the same Kubernetes): its daemons on a
// fenced node do not refuse this cluster's fence.
func TestFenceIgnoresTheDaemonsOfAnotherCephCluster(t *testing.T) {
	other := hostNetworked(daemonPod("mon-b", "rook-ceph-mon", ""), "n1", "10.0.0.11")
	other.Namespace = "rook-ceph-b"
	h := activeSide(t, other)
	resp, res := h.do(request(wire.ActionFence, fenceInput()))
	h.requireOK(resp, res)
}

// Criterion 32: the controller plugin of the CSI driver is found in any
// namespace, in Rook's form and in ceph-csi-operator's, not only in the
// CephCluster's.
func TestFenceFindsTheControllerPluginInAnotherNamespace(t *testing.T) {
	for _, app := range []string{"csi-rbdplugin-provisioner", "ceph-csi.rbd.csi.ceph.com-ctrlplugin"} {
		t.Run(app+" on host networking", func(t *testing.T) {
			ctrl := hostNetworked(daemonPod("ctrl", app, ""), "n1", "10.0.0.11")
			ctrl.Namespace = "ceph-csi"
			h := activeSide(t, ctrl)
			resp, res := h.do(request(wire.ActionFence, fenceInput()))
			h.requireRefused(resp, res, wire.CodeForbiddenNode)
			require.Empty(t, h.writes())
		})
		t.Run(app+" whose own address holds the image", func(t *testing.T) {
			ctrl := daemonPod("ctrl", app, "10.9.9.9")
			ctrl.Namespace = "ceph-csi"
			h := activeSide(t, ctrl)
			h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{{Addr: "10.9.9.9:0/7"}}
			resp, res := h.do(request(wire.ActionFence, fenceInput()))
			h.requireRefused(resp, res, wire.CodeForbiddenNode)
			require.Empty(t, h.writes())
		})
	}
}
