package kube

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The REST mapper also answers a lowercase kind; the policies on both sides
// are written against the canonical kind, so a write must name it canonically.
func TestWritesRefuseANonCanonicalKind(t *testing.T) {
	canonical := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}
	mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		return &meta.RESTMapping{GroupVersionKind: canonical, Resource: schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephclusters"}, Scope: meta.RESTScopeNamespace}, nil
	}
	rm, _ := newTestResourceManager(t, mapper)
	lower := canonical
	lower.Kind = "cephcluster"
	err := rm.DeleteResource(context.Background(), lower, "rook-ceph", "rook-ceph")
	require.Error(t, err)
	require.Contains(t, err.Error(), "not canonical")
	var ns *NotStartedError
	require.ErrorAs(t, err, &ns)
	_, err = rm.getManifestObjectInterface(t.Context(), lower, "rook-ceph")
	require.ErrorContains(t, err, "not canonical")
	_, err = rm.getResourceInterface(t.Context(), canonical, "rook-ceph")
	require.NoError(t, err)
}

// The same refusal against the production Mapper over a discovery, where
// client-go answers a lowercase kind with the spelling that was asked for.
func TestWritesRefuseALowercaseKindOnTheRealMapper(t *testing.T) {
	rm, _, _ := widgetCluster(t, []string{"v1"}, []string{"v1"}, 0)
	for _, kind := range []string{"widget", "namespace", "configmap"} {
		gvk := schema.GroupVersionKind{Version: "v1", Kind: kind}
		if kind == "widget" {
			gvk = schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: kind}
		}
		err := rm.DeleteResource(context.Background(), gvk, "rook-ceph", "x")
		require.ErrorContains(t, err, "not canonical", kind)
		var ns *NotStartedError
		require.ErrorAs(t, err, &ns, kind)
	}
	canonical := schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}
	_, err := rm.getResourceInterface(t.Context(), canonical, "rook-ceph")
	require.NoError(t, err)
}
