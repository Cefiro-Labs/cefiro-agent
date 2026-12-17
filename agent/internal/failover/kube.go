package failover

import (
	"context"
	"errors"
	"strings"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

const fieldManager = "cefiro-storage-agent"

var (
	replicationGVR      = schema.GroupVersionResource{Group: wire.ReplicationGroup, Version: wire.ReplicationVersion, Resource: wire.VolumeReplicationResource}
	replicationClassGVR = schema.GroupVersionResource{Group: wire.ReplicationGroup, Version: wire.ReplicationVersion, Resource: wire.VolumeReplicationClassResource}
	fenceGVR            = schema.GroupVersionResource{Group: wire.CSIAddonsGroup, Version: wire.CSIAddonsVersion, Resource: wire.NetworkFenceResource}
	fenceClassGVR       = schema.GroupVersionResource{Group: wire.CSIAddonsGroup, Version: wire.CSIAddonsVersion, Resource: wire.NetworkFenceClassResource}
	mappingGVR          = schema.GroupVersionResource{Group: wire.ClientProfileMappingGroup, Version: wire.ClientProfileMappingVersion, Resource: wire.ClientProfileMappingResource}
	cephClusterGVR      = schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephclusters"}
)

// kindMissingError says a kind's CRD is not installed on this cluster.
type kindMissingError struct{ resource string }

func (e *kindMissingError) Error() string {
	return e.resource + " is not installed on this cluster"
}

// isMissingKind reports whether err says the resource type itself is unknown to
// the API server: no match in discovery, or a NotFound with no object name.
func isMissingKind(err error) bool {
	if err == nil {
		return false
	}
	if meta.IsNoMatchError(err) {
		return true
	}
	var status apierrors.APIStatus
	if errors.As(err, &status) && status.Status().Reason == metav1.StatusReasonNotFound {
		d := status.Status().Details
		return d == nil || d.Name == ""
	}
	return false
}

func (e *Executor) resource(gvr schema.GroupVersionResource, namespace string) dynamic.ResourceInterface {
	if namespace == "" {
		return e.dynamic.Resource(gvr)
	}
	return e.dynamic.Resource(gvr).Namespace(namespace)
}

// get reads one object live: nil with no error when it is absent, a
// *kindMissingError when its CRD is not installed.
func (e *Executor) get(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) (*unstructured.Unstructured, error) {
	obj, err := e.resource(gvr, namespace).Get(ctx, name, metav1.GetOptions{})
	switch {
	case err == nil:
		return obj, nil
	case isMissingKind(err):
		return nil, &kindMissingError{resource: gvr.Resource}
	case apierrors.IsNotFound(err):
		return nil, nil
	}
	return nil, err
}

// list reads every object of a resource ("" is every namespace), live. A kind
// whose CRD is not installed answers none.
func (e *Executor) list(ctx context.Context, gvr schema.GroupVersionResource, namespace string, opts metav1.ListOptions) ([]unstructured.Unstructured, error) {
	l, err := e.resource(gvr, namespace).List(ctx, opts)
	switch {
	case err == nil:
		return l.Items, nil
	case isMissingKind(err):
		return nil, nil
	}
	return nil, err
}

func hasCefiroLabels(obj *unstructured.Unstructured, group string) bool {
	return wire.HasCefiroLabels(obj.GetLabels(), group)
}

// expand replaces the placeholders a StorageClass parameter may hold with the
// claim's and the volume's names, as Ceph-CSI's external provisioner does.
func expand(value, claimNamespace, claimName, pvName string) string {
	return strings.NewReplacer("${pvc.namespace}", claimNamespace, "${pvc.name}", claimName, "${pv.name}", pvName).Replace(value)
}

// clusterInfo is what the request keeps of the CephCluster it names.
type clusterInfo struct {
	hostNetwork bool
}

// checkCluster refuses unless the CephCluster the request names has the UID it
// carries (criterion 36's guard against a recreated cluster).
func (r *run) checkCluster(ctx context.Context) *v1.MirrorFailoverResponse {
	obj, err := r.get(ctx, cephClusterGVR, r.req.GetCephNamespace(), r.req.GetClusterName())
	if err != nil {
		return r.refuseProblem(kubeProblem(err), nil)
	}
	if obj == nil || string(obj.GetUID()) != r.req.GetClusterUid() {
		return r.refuse(wire.CodeClusterMismatch, "The CephCluster is not the one the request names; nothing was changed")
	}
	provider, _, _ := unstructured.NestedString(obj.Object, "spec", "network", "provider")
	hostNet, _, _ := unstructured.NestedBool(obj.Object, "spec", "network", "hostNetwork")
	r.cluster = clusterInfo{hostNetwork: provider == "host" || hostNet}
	return nil
}
