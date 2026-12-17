package failover

import (
	"context"
	"net/netip"
	"slices"
	"strings"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// forbiddenApps are the `app` labels of the Ceph daemons a fence must never cut
// off from the cluster (criterion 32); rook-ceph-exporter runs on every node
// and is not one of them.
var forbiddenApps = []string{"rook-ceph-osd", "rook-ceph-mon", "rook-ceph-mgr", "rook-ceph-mds", "rook-ceph-rgw", "rook-ceph-rbd-mirror", "rook-ceph-nfs"}

const rbdProvisionerApp = "csi-rbdplugin-provisioner"

// forbiddenApp says an `app` label names a Ceph daemon or the RBD
// provisioner (Rook's, or the ceph-csi-operator's controller plugin).
func forbiddenApp(app string) bool {
	return slices.Contains(forbiddenApps, app) || rbdProvisioner(app)
}

// rbdProvisioner says an `app` label names the RBD provisioner (Rook's, or the
// ceph-csi-operator's controller plugin). Only these are read cluster-wide: the
// daemons of another CephCluster are not this fence's concern.
func rbdProvisioner(app string) bool {
	return app == rbdProvisionerApp || strings.HasSuffix(app, "rbd.csi.ceph.com-ctrlplugin")
}

// fenceTarget is what fence found it must create.
type fenceTarget struct {
	cidrs, nodes []string
	driver       string
	class        string
	secret       *corev1.SecretReference
	clusterID    string
}

// fence answers the fence action (criterion 32): a NetworkFence of the nodes
// that run a consumer of the group's claims, refused before any write when a
// node runs something the cluster needs.
func (r *run) fence(ctx context.Context) *v1.MirrorFailoverResponse {
	name := wire.FenceName(r.runID)
	if name == "" {
		return r.refuse(wire.CodeInvalidRequest, "fence needs the run's ID")
	}
	if r.cluster.hostNetwork {
		return r.refuse(wire.CodeHostNetwork, "the CephCluster uses host networking: a node's address is also its Ceph daemons'")
	}
	target, p := r.planFence(ctx)
	if p != nil {
		return r.refuseProblem(p, nil)
	}
	res := wire.Result{Fence: &wire.FenceResult{Name: name, CIDRs: target.cidrs, Nodes: target.nodes}}
	existing, err := r.get(ctx, fenceGVR, "", name)
	if err != nil {
		return r.refuseProblem(kubeProblem(err), nil)
	}
	if existing != nil {
		if !hasCefiroLabels(existing, r.group) || existing.GetLabels()[wire.RunLabel] != r.runID || !sameStrings(fenceCIDRs(existing), target.cidrs) {
			return r.refuse(wire.CodeConflict, "a fence named "+name+" exists that this run did not make")
		}
		res.Fence.UID = string(existing.GetUID())
		state, _, _ := unstructured.NestedString(existing.Object, "spec", "fenceState")
		if state != wire.FenceStateFenced || existing.GetDeletionTimestamp() != nil || existing.GetGeneration() > 1 {
			return r.refuse(wire.CodeConflict, "the fence changed or is being deleted; review its state before continuing")
		}
		res.Fence.Result, _, _ = unstructured.NestedString(existing.Object, "status", "result")
		observed := wire.FenceFacts{State: state, Result: res.Fence.Result, Generation: existing.GetGeneration()}
		res.Fence.Confirmed = observed.Confirmed()
		if res.Fence.Result == "Succeeded" && !res.Fence.Confirmed {
			res.Fence.Result = "" // older APIs only read the result field
		}
		return r.ok(res)
	}
	created, err := r.resource(fenceGVR, "").Create(ctx, r.fenceObject(name, target), metav1.CreateOptions{FieldManager: fieldManager})
	if err != nil {
		return r.failed(res, wire.CodeKubernetesFailure, "Cannot create the fence: "+truncate(err.Error(), reasonLimit))
	}
	res.Fence.UID = string(created.GetUID())
	return r.ok(res)
}

func fenceCIDRs(obj *unstructured.Unstructured) []string {
	cidrs, _, _ := unstructured.NestedStringSlice(obj.Object, "spec", "cidrs")
	return cidrs
}

func sameStrings(a, b []string) bool {
	a, b = slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b))
	return slices.Equal(a, b)
}

func (r *run) fenceObject(name string, t fenceTarget) *unstructured.Unstructured {
	cidrs := make([]any, 0, len(t.cidrs))
	for _, c := range t.cidrs {
		cidrs = append(cidrs, c)
	}
	spec := map[string]any{"fenceState": wire.FenceStateFenced, "cidrs": cidrs}
	if t.class != "" {
		spec["networkFenceClassName"] = t.class
	} else {
		spec["driver"] = t.driver
		spec["secret"] = map[string]any{"name": t.secret.Name, "namespace": t.secret.Namespace}
		spec["parameters"] = map[string]any{"clusterID": t.clusterID}
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": wire.CSIAddonsGroup + "/" + wire.CSIAddonsVersion,
		"kind":       wire.NetworkFenceKind,
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
	labels := wire.CefiroLabels(r.group)
	labels[wire.RunLabel] = r.runID
	obj.SetLabels(labels)
	return obj
}

// planFence reads the consumers' addresses and the driver, and applies every
// guard of criterion 32.
//
// What is fenced is what Ceph knows a consumer by. A client that holds an
// image open is fenced by the address Ceph reports for it: with Ceph on the
// pod network that is the node's address on that network, not its InternalIP
// (lab trial of 2026-11-11: a fence of the InternalIP left the node writing).
// A node that runs a Pod of the group is fenced by its InternalIP as well, the
// address its clients have when Ceph is reached outside the pod network.
func (r *run) planFence(ctx context.Context) (fenceTarget, *problem) {
	var t fenceTarget
	consumers, p := r.listConsumers(ctx)
	if p != nil {
		return t, p
	}
	list, err := r.kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return t, kubeProblem(err)
	}
	nodes := indexNodes(list.Items)
	fenced := map[netip.Addr]bool{}
	named := map[string]bool{}
	for _, c := range consumers {
		switch c.Kind {
		case wire.ConsumerPod:
			if c.Node == "" {
				continue
			}
			ips := nodes.internalIP[c.Node]
			if len(ips) == 0 {
				return t, refusal(wire.CodeNoConsumerNodes, "node "+c.Node+" has no InternalIP to fence")
			}
			for _, ip := range ips {
				fenced[ip] = true
			}
			named[c.Node] = true
		case wire.ConsumerClient:
			ip, err := netip.ParseAddr(hostOf(c.Address))
			if err != nil {
				// A client whose address cannot be fenced would go on writing.
				return t, refusal(wire.CodeNoConsumerNodes, "the address Ceph reports for a client of "+c.Claim+", "+truncate(c.Address, reasonLimit)+", cannot be fenced")
			}
			ip = ip.Unmap()
			fenced[ip] = true
			if node := nodes.of(ip); node != "" {
				named[node] = true
			}
		}
	}
	if len(fenced) == 0 {
		return t, refusal(wire.CodeNoConsumerNodes, "no node runs a consumer of the group's claims")
	}
	for ip := range fenced {
		t.cidrs = append(t.cidrs, netip.PrefixFrom(ip, ip.BitLen()).String())
	}
	slices.Sort(t.cidrs)
	for name := range named {
		t.nodes = append(t.nodes, name)
	}
	slices.Sort(t.nodes)
	if p := r.guardAddresses(ctx, fenced, named); p != nil {
		return t, p
	}
	return t, r.fenceDriver(ctx, &t)
}

// nodeIndex finds the node an address belongs to: by InternalIP, or by the
// pod CIDR that holds it.
type nodeIndex struct {
	internalIP map[string][]netip.Addr
	byIP       map[netip.Addr]string
	podCIDRs   map[string][]netip.Prefix
}

func indexNodes(items []corev1.Node) nodeIndex {
	ix := nodeIndex{internalIP: map[string][]netip.Addr{}, byIP: map[netip.Addr]string{}, podCIDRs: map[string][]netip.Prefix{}}
	for i := range items {
		n := &items[i]
		for _, a := range n.Status.Addresses {
			if a.Type != corev1.NodeInternalIP {
				continue
			}
			ip, err := netip.ParseAddr(a.Address)
			if err != nil {
				continue
			}
			ip = ip.Unmap()
			ix.internalIP[n.Name] = append(ix.internalIP[n.Name], ip)
			ix.byIP[ip] = n.Name
		}
		cidrs := n.Spec.PodCIDRs
		if len(cidrs) == 0 && n.Spec.PodCIDR != "" {
			cidrs = []string{n.Spec.PodCIDR}
		}
		for _, c := range cidrs {
			if prefix, err := netip.ParsePrefix(c); err == nil {
				ix.podCIDRs[n.Name] = append(ix.podCIDRs[n.Name], prefix.Masked())
			}
		}
	}
	return ix
}

// of names the node of an address, or "" when no node holds it.
func (ix nodeIndex) of(ip netip.Addr) string {
	if name, ok := ix.byIP[ip]; ok {
		return name
	}
	for name, prefixes := range ix.podCIDRs {
		for _, p := range prefixes {
			if p.Contains(ip) {
				return name
			}
		}
	}
	return ""
}

// guardAddresses refuses a fence that would cut off something the cluster
// needs: a Ceph daemon, the RBD provisioner or the agent itself. One of those
// on the pod network is cut only when its own address is fenced; one on host
// networking shares its node's addresses, so a named node may not run it.
func (r *run) guardAddresses(ctx context.Context, fenced map[netip.Addr]bool, named map[string]bool) *problem {
	inCeph, err := r.kube.CoreV1().Pods(r.req.GetCephNamespace()).List(ctx, metav1.ListOptions{})
	if err != nil {
		return kubeProblem(err)
	}
	// The provisioner (Rook's, or the ceph-csi-operator's controller plugin,
	// whose app label is per driver) lives in any namespace: every pod with an
	// app label is read, and a failed read refuses the plan.
	provisioners, err := r.kube.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: "app"})
	if err != nil {
		return kubeProblem(err)
	}
	for n, pods := range [][]corev1.Pod{inCeph.Items, provisioners.Items} {
		for i := range pods {
			p := &pods[i]
			// The cluster's own namespace is read for every daemon; the rest of
			// the Kubernetes cluster only for the provisioner.
			needed := forbiddenApp(p.Labels["app"])
			if n == 1 {
				needed = rbdProvisioner(p.Labels["app"])
			}
			if terminated(p) || !needed {
				continue
			}
			if problem := neededPod(p, p.Labels["app"], fenced, named); problem != nil {
				return problem
			}
		}
	}
	if r.podName != "" && r.scope.AgentNamespace != "" {
		self, err := r.kube.CoreV1().Pods(r.scope.AgentNamespace).Get(ctx, r.podName, metav1.GetOptions{})
		switch {
		case err == nil:
			if problem := neededPod(self, "the agent", fenced, named); problem != nil {
				return problem
			}
		case !apierrors.IsNotFound(err):
			return kubeProblem(err)
		}
	}
	return nil
}

// neededPod refuses when the fence reaches a pod the cluster needs.
func neededPod(p *corev1.Pod, what string, fenced map[netip.Addr]bool, named map[string]bool) *problem {
	if p.Spec.HostNetwork && named[p.Spec.NodeName] {
		return refusal(wire.CodeForbiddenNode, "node "+p.Spec.NodeName+" runs "+what+" on its own addresses, which a fence would cut off")
	}
	ips := []string{p.Status.PodIP}
	for _, ip := range p.Status.PodIPs {
		ips = append(ips, ip.IP)
	}
	for _, raw := range ips {
		ip, err := netip.ParseAddr(raw)
		if err == nil && fenced[ip.Unmap()] {
			return refusal(wire.CodeForbiddenNode, what+" uses "+raw+", which a fence would cut off")
		}
	}
	return nil
}

// fenceDriver fills the driver of the fence: the NetworkFenceClass of the
// claims' RBD driver when one exists, otherwise the driver, its provisioner
// secret and the cluster ID.
func (r *run) fenceDriver(ctx context.Context, t *fenceTarget) *problem {
	var driver string
	var scName string
	var claimName string
	for _, c := range r.in.Claims {
		_, pv, err := r.boundVolume(ctx, c.Name)
		if err != nil {
			return kubeProblem(err)
		}
		if pv == nil || pv.Spec.CSI == nil || !wire.IsRBDDriver(pv.Spec.CSI.Driver) {
			continue
		}
		if driver != "" && driver != pv.Spec.CSI.Driver {
			return refusal(wire.CodeInvalidRequest, "the group's claims use more than one RBD driver")
		}
		if driver == "" {
			driver, claimName = pv.Spec.CSI.Driver, c.Name
			scName = pv.Spec.StorageClassName
			t.clusterID = pv.Spec.CSI.VolumeAttributes["clusterID"]
		}
	}
	if driver == "" {
		return refusal(wire.CodeDriverNotOwn, "no claim of the group is bound to an RBD volume")
	}
	t.driver = driver
	classes, err := r.list(ctx, fenceClassGVR, "", metav1.ListOptions{})
	if err != nil {
		return kubeProblem(err)
	}
	for _, c := range classes {
		if prov, _, _ := unstructured.NestedString(c.Object, "spec", "provisioner"); prov == driver {
			t.class = c.GetName()
			return nil
		}
	}
	sc, err := r.kube.StorageV1().StorageClasses().Get(ctx, scName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return refusal(wire.CodeClassMissing, "the StorageClass "+scName+" of the group's claims does not exist")
		}
		return kubeProblem(err)
	}
	t.secret = secretRef(sc.Parameters, "csi.storage.k8s.io/provisioner-secret-name", "csi.storage.k8s.io/provisioner-secret-namespace", r.ns, claimName, "")
	if t.secret == nil || t.secret.Namespace == "" {
		return refusal(wire.CodeClassMissing, "the StorageClass "+scName+" names no provisioner secret to fence with")
	}
	if id := sc.Parameters["clusterID"]; id != "" {
		t.clusterID = id
	}
	return nil
}

// unfence answers the unfence action (criterion 33): the fence a run made is
// deleted by the UID that run recorded, only when it carries Cefiro's labels.
func (r *run) unfence(ctx context.Context) *v1.MirrorFailoverResponse {
	name, uid := r.in.FenceName, r.in.FenceUID
	if !strings.HasPrefix(name, "cefiro-fence-") {
		return r.refuse(wire.CodeNotCefiro, "the fence's name is not a Cefiro fence's")
	}
	res := wire.Result{Fence: &wire.FenceResult{Name: name, UID: uid}}
	live, err := r.get(ctx, fenceGVR, "", name)
	if err != nil {
		return r.refuseProblem(kubeProblem(err), nil)
	}
	switch {
	case live == nil:
		return r.ok(res)
	case !hasCefiroLabels(live, r.group):
		return r.refuse(wire.CodeNotCefiro, "the fence "+name+" is not Cefiro's")
	case string(live.GetUID()) != uid:
		return r.refuse(wire.CodeUIDMismatch, "the fence "+name+" is not the one the request names")
	}
	u := types.UID(uid)
	err = r.resource(fenceGVR, "").Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &u}})
	if err != nil && !apierrors.IsNotFound(err) {
		return r.failed(res, wire.CodeKubernetesFailure, "Cannot delete the fence: "+truncate(err.Error(), reasonLimit))
	}
	return r.ok(res)
}
