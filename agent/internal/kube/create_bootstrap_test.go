package kube

import (
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"testing"
)

func TestCreateBootstrapReusesNamespaceButNeverExistingResources(t *testing.T) {
	for _, kind := range []string{"Namespace", "ConfigMap"} {
		t.Run(kind, func(t *testing.T) {
			old := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": kind, "metadata": map[string]any{"name": "existing", "labels": map[string]any{"owner": "external"}}}}
			if kind == "ConfigMap" {
				old.SetNamespace("ns")
			}
			mapper := bootstrapTestMapping
			rm, client := newTestResourceManager(t, mapper, old)
			desired := old.DeepCopy()
			desired.SetLabels(map[string]string{"owner": "cefiro"})
			err := rm.dryRunObject(t.Context(), desired, nil, nil, featureCreate)
			if kind == "Namespace" {
				require.NoError(t, err)
			} else {
				require.True(t, apierrors.IsAlreadyExists(err))
			}
			result, err := rm.createObject(t.Context(), desired)
			if kind == "Namespace" {
				require.NoError(t, err)
				require.Equal(t, "external", result.GetLabels()["owner"])
			} else {
				require.True(t, apierrors.IsAlreadyExists(err))
			}
			for _, action := range client.Actions() {
				require.NotContains(t, []string{"patch", "update", "delete"}, action.GetVerb())
			}
		})
	}
}

func bootstrapTestMapping(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
	resource, scope := "namespaces", meta.RESTScopeRoot
	if gvk.Kind == "ConfigMap" {
		resource = "configmaps"
		scope = meta.RESTScopeNamespace
	}
	return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: resource}, GroupVersionKind: gvk, Scope: scope}, nil
}
