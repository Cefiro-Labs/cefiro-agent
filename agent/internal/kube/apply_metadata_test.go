package kube

import (
	"context"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"testing"
)

func TestApplyPreservesControllerFinalizersAndOwnership(t *testing.T) {
	for _, preflight := range []bool{false, true} {
		rm, client := newTestResourceManager(t, bundleMapper)
		gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
		original := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]interface{}{"name": "protected", "namespace": "apps"},
			"data": map[string]interface{}{"key": "before"},
		}}
		original.SetResourceVersion("7")
		original.SetUID("uid-original")
		original.SetFinalizers([]string{"controller.example/protect"})
		original.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "owner", UID: "owner-uid"}})
		_, err := client.Resource(gvr).Namespace("apps").Create(context.Background(), original, metav1.CreateOptions{})
		require.NoError(t, err)
		desired := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]interface{}{"name": "protected", "namespace": "apps"},
			"data": map[string]interface{}{"key": "after"},
		}}
		if preflight {
			require.NoError(t, rm.dryRunObject(context.Background(), desired, nil, nil, featureApply))
		}
		_, err = rm.applyObject(context.Background(), desired, fieldManagerName)
		require.NoError(t, err)
		got, err := client.Resource(gvr).Namespace("apps").Get(context.Background(), "protected", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, original.GetFinalizers(), got.GetFinalizers())
		require.Equal(t, original.GetOwnerReferences(), got.GetOwnerReferences())
		require.Equal(t, original.GetUID(), got.GetUID())
		require.Equal(t, "7", got.GetResourceVersion())
		value, _, err := unstructured.NestedString(got.Object, "data", "key")
		require.NoError(t, err)
		require.Equal(t, "after", value)
	}
}
