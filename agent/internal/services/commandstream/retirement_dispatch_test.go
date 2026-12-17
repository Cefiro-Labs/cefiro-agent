package commandstream

import (
	"context"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// liveClusterRecorder is a cluster whose CephCluster is healthy: the
// retirement gate must refuse there, and the plain patch handler would not.
type liveClusterRecorder struct {
	kube.CommandResourceManager
	lists   []string
	patches int
	deletes int
}

func (r *liveClusterRecorder) DeleteResourceIfUID(context.Context, schema.GroupVersionKind, string, string, string, string, bool) error {
	r.deletes++
	return nil
}

func (r *liveClusterRecorder) ResourceExists(context.Context, schema.GroupVersionKind, string, string) (bool, error) {
	return false, nil
}

func (r *liveClusterRecorder) ListResources(_ context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (*unstructured.UnstructuredList, error) {
	r.lists = append(r.lists, gvk.Kind)
	out := &unstructured.UnstructuredList{}
	switch gvk.Kind {
	case "CephBlockPool":
		out.Items = append(out.Items, unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{
			"name": "replicapool", "namespace": options.Namespace, "uid": "pool-uid", "resourceVersion": "7",
			"deletionTimestamp": "2020-01-01T00:00:00Z", "finalizers": []any{"cephblockpool.ceph.rook.io"}}}})
	case "CephRBDMirror":
		out.Items = append(out.Items, unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{
			"name": "my-rbd-mirror", "namespace": options.Namespace, "uid": "mirror-uid", "resourceVersion": "7"}}})
	case "CephClient":
		out.Items = append(out.Items, unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{
			"name": "csi-client", "namespace": options.Namespace, "uid": "client-uid", "resourceVersion": "7"}}})
	case "Secret", "ConfigMap":
		out.Items = append(out.Items, unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{
			"name": options.FieldSelector[len("metadata.name="):], "namespace": options.Namespace, "uid": "mon-uid", "resourceVersion": "7",
			"finalizers": []any{"ceph.rook.io/disaster-protection"}}}})
	case "CephConnection":
		out.Items = append(out.Items, unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{
			"name": "rook-ceph", "namespace": options.Namespace, "uid": "conn-uid"}, "spec": map[string]any{"monitors": []any{"10.0.0.1:3300"}}}})
	case "CephCluster":
		out.Items = append(out.Items, unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": "rook-ceph", "namespace": options.Namespace, "uid": "cluster-uid"},
			"status":   map[string]any{"ceph": map[string]any{"health": "HEALTH_OK"}}}})
	}
	return out, nil
}

func (r *liveClusterRecorder) PatchResource(context.Context, schema.GroupVersionKind, string, string, []byte, types.PatchType) (*unstructured.Unstructured, error) {
	r.patches++
	return &unstructured.Unstructured{Object: map[string]any{}}, nil
}

// A patch in the retirement shape is admitted by the write scope and then run
// only behind the live gate, as a legacy payload and as the generic one: on a
// cluster Rook reports healthy it is refused and nothing is patched
// (docs/specs/cluster-retirement.md, criterion 14).
func TestRetirementFinalizerPatchRunsTheLiveGate(t *testing.T) {
	patch := resourcepolicy.RetirementFinalizerPatch(resourcepolicy.RetirementFinalizerRemoval{UID: "pool-uid", Index: 0, Finalizer: "cephblockpool.ceph.rook.io"})
	request := func(origin v1.WriteOrigin) *v1.UpdateResourceRequest {
		return &v1.UpdateResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBlockPool", Namespace: "rook-ceph", Name: "replicapool",
			PatchType: "json", PatchData: patch, Origin: origin}
	}
	for name, cmd := range map[string]*v1.Command{
		"legacy payload":  {Id: "retire-legacy", Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: request(v1.WriteOrigin_WRITE_ORIGIN_EDITOR)}},
		"generic payload": {Id: "retire-generic", Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: request(v1.WriteOrigin_WRITE_ORIGIN_FEATURE)}},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := &liveClusterRecorder{}
			dispatcher := withoutPolicyGate(NewCommandDispatcher(discardLogger(), recorder, nil, nil, newRunContext(context.Background())))
			result := dispatcher.dispatch(context.Background(), cmd)
			require.Contains(t, result.GetUpdateResourceResponse().GetError(), "rook_reaches_ceph")
			require.True(t, result.GetMutationNotStarted())
			require.Zero(t, recorder.patches, "the plain patch handler never ran")
			require.Contains(t, recorder.lists, "CephCluster", "the gate read the cluster live")
		})
	}

	// The editor's patch of the same bytes is refused before any read.
	recorder := &liveClusterRecorder{}
	dispatcher := withoutPolicyGate(NewCommandDispatcher(discardLogger(), recorder, nil, nil, newRunContext(context.Background())))
	result := dispatcher.dispatch(context.Background(), &v1.Command{Id: "retire-editor", Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: request(v1.WriteOrigin_WRITE_ORIGIN_EDITOR)}})
	require.True(t, result.GetMutationNotStarted())
	require.NotNil(t, result.GetErrorResponse())
	require.Zero(t, recorder.patches)
	require.Empty(t, recorder.lists)
}

// A guarded delete of a kind only a retirement deletes is admitted by the
// write scope and then run only behind the live gate, as a legacy payload and
// as the generic one: on a cluster Rook reports healthy nothing is deleted. A
// guarded delete of any other kind goes to the plain handler, as before
// (docs/specs/cluster-retirement.md, criterion 14).
func TestRetirementDeleteRunsTheLiveGate(t *testing.T) {
	request := func(kind, name, uid string, origin v1.WriteOrigin) *v1.GuardedDeleteResourceRequest {
		return &v1.GuardedDeleteResourceRequest{ExpectedUid: uid, Resource: &v1.DeleteResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: kind, Namespace: "rook-ceph", Name: name, Origin: origin}}
	}
	for name, cmd := range map[string]*v1.Command{
		"legacy payload": {Id: "retire-delete-legacy", Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: request("CephRBDMirror", "my-rbd-mirror", "mirror-uid", v1.WriteOrigin_WRITE_ORIGIN_EDITOR)}},
		"generic payload": {Id: "retire-delete-generic", Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephRBDMirror", Namespace: "rook-ceph", Name: "my-rbd-mirror", ExpectedUid: "mirror-uid", Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}}},
		// A CephClient's delete has no other handler at all: on a living cluster Rook would remove its cephx user.
		"a client, legacy payload": {Id: "retire-client-legacy", Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: request("CephClient", "csi-client", "client-uid", v1.WriteOrigin_WRITE_ORIGIN_EDITOR)}},
		"a client, generic payload": {Id: "retire-client-generic", Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephClient", Namespace: "rook-ceph", Name: "csi-client", ExpectedUid: "client-uid", Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}}},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := &liveClusterRecorder{}
			dispatcher := withoutPolicyGate(NewCommandDispatcher(discardLogger(), recorder, nil, nil, newRunContext(context.Background())))
			result := dispatcher.dispatch(context.Background(), cmd)
			require.Contains(t, result.GetDeleteResourceResponse().GetError(), "rook_reaches_ceph")
			require.True(t, result.GetMutationNotStarted())
			require.Zero(t, recorder.deletes, "the plain delete handler never ran")
			require.Contains(t, recorder.lists, "CephCluster", "the gate read the cluster live")
		})
	}

	// A pool's guarded delete is every delete route's: it reads no cluster first.
	recorder := &liveClusterRecorder{}
	dispatcher := withoutPolicyGate(NewCommandDispatcher(discardLogger(), recorder, nil, nil, newRunContext(context.Background())))
	result := dispatcher.dispatch(context.Background(), &v1.Command{Id: "pool-delete", Payload: &v1.Command_DeleteResourceIfUidRequest{
		DeleteResourceIfUidRequest: request("CephBlockPool", "replicapool", "pool-uid", v1.WriteOrigin_WRITE_ORIGIN_EDITOR)}})
	require.Empty(t, result.GetDeleteResourceResponse().GetError())
	require.Equal(t, 1, recorder.deletes)
	require.Empty(t, recorder.lists)
}

// The cleanup objects of a retirement run behind the same live gate as every
// retirement write, as a legacy payload and as the generic one: the release of
// the monitors' finalizer and the delete of a CephConnection are refused while
// the cluster is not being deleted, and nothing is patched or deleted
// (docs/specs/cluster-retirement.md, criterion 25).
func TestRetirementCleanupObjectsRunTheLiveGate(t *testing.T) {
	release := func(kind, name string, origin v1.WriteOrigin) *v1.UpdateResourceRequest {
		return &v1.UpdateResourceRequest{ApiVersion: "v1", Kind: kind, Namespace: "rook-ceph", Name: name, PatchType: "json", Origin: origin,
			PatchData: resourcepolicy.RetirementFinalizerPatch(resourcepolicy.RetirementFinalizerRemoval{UID: "mon-uid", Index: 0, Finalizer: "ceph.rook.io/disaster-protection"})}
	}
	for name, cmd := range map[string]*v1.Command{
		"a Secret, legacy payload":     {Id: "release-secret", Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: release("Secret", "rook-ceph-mon", v1.WriteOrigin_WRITE_ORIGIN_EDITOR)}},
		"a ConfigMap, generic payload": {Id: "release-configmap", Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: release("ConfigMap", "rook-ceph-mon-endpoints", v1.WriteOrigin_WRITE_ORIGIN_FEATURE)}},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := &liveClusterRecorder{}
			dispatcher := withoutPolicyGate(NewCommandDispatcher(discardLogger(), recorder, nil, nil, newRunContext(context.Background())))
			result := dispatcher.dispatch(context.Background(), cmd)
			require.Contains(t, result.GetUpdateResourceResponse().GetError(), "cluster_not_terminating")
			require.True(t, result.GetMutationNotStarted())
			require.Zero(t, recorder.patches, "the plain patch handler never ran")
		})
	}
	recorder := &liveClusterRecorder{}
	dispatcher := withoutPolicyGate(NewCommandDispatcher(discardLogger(), recorder, nil, nil, newRunContext(context.Background())))
	result := dispatcher.dispatch(context.Background(), &v1.Command{Id: "csi-delete", Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
		ExpectedUid: "conn-uid", Resource: &v1.DeleteResourceRequest{Group: "csi.ceph.io", ApiVersion: "v1", Kind: "CephConnection", Namespace: "rook-ceph", Name: "rook-ceph"}}}})
	require.True(t, result.GetMutationNotStarted())
	require.Contains(t, result.GetDeleteResourceResponse().GetError(), "retirement refused")
	require.Zero(t, recorder.deletes, "the plain delete handler never ran")
}
