package kube

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Every write of a manifest document (the pre-flight's apply or create
// dry-run, the apply, the create) maps the document's kind once and leaves
// the document it was given as declared: it addresses an aligned copy
// (docs/specs/kubernetes-writes.md, criterion 4). The create used to map
// twice and clear a cluster-scoped document's namespace in place, and the
// apply to map twice and copy the document twice.
func TestManifestWritesMapOnceAndKeepTheDocument(t *testing.T) {
	var mappings atomic.Int32
	mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		mappings.Add(1)
		if gvk.Kind == "StorageClass" {
			return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"}, Scope: meta.RESTScopeRoot}, nil
		}
		return bundleMapper(gvk)
	}
	docs := map[string]*unstructured.Unstructured{
		"namespaced": {Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "cfg", "namespace": "apps", "uid": "declared-uid"},
			"data":     map[string]any{"a": "1"},
			"status":   map[string]any{"phase": "declared"},
		}},
		"cluster-scoped with a namespace": {Object: map[string]any{
			"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
			"metadata":    map[string]any{"name": "fast", "namespace": "ignored-on-a-cluster-scoped-kind"},
			"provisioner": "example.com",
		}},
	}
	writes := map[string]func(*ResourceManager, *unstructured.Unstructured) error{
		"apply dry-run": func(rm *ResourceManager, obj *unstructured.Unstructured) error {
			return rm.dryRunObject(context.Background(), obj, nil, nil, featureApply)
		},
		"create dry-run": func(rm *ResourceManager, obj *unstructured.Unstructured) error {
			return rm.dryRunObject(context.Background(), obj, nil, nil, featureCreate)
		},
		"apply": func(rm *ResourceManager, obj *unstructured.Unstructured) error {
			_, err := rm.applyObject(context.Background(), obj, fieldManagerName)
			return err
		},
		"create": func(rm *ResourceManager, obj *unstructured.Unstructured) error {
			_, err := rm.createObject(context.Background(), obj)
			return err
		},
	}
	for name, declared := range docs {
		for write, run := range writes {
			t.Run(name+"/"+write, func(t *testing.T) {
				rm, _ := newTestResourceManager(t, mapper)
				obj := declared.DeepCopy()
				mappings.Store(0)
				require.NoError(t, run(rm, obj))
				assert.Equal(t, int32(1), mappings.Load(), "the kind is mapped once")
				assert.Equal(t, declared, obj, "the document is left as declared")
			})
		}
	}
}

// A namespaced document left without a namespace (no single bundle Namespace
// to default it to) is refused by the pre-flight before its dry-run, as its
// apply and create already were: it is never addressed at cluster scope
// (docs/specs/kubernetes-writes.md, criterion 11). The refusal carries
// not-started evidence.
func TestManifestDocumentWithoutNamespaceIsRefusedBeforeAnyRequest(t *testing.T) {
	rm, client := newTestResourceManager(t, bundleMapper)
	doc := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "cfg"},
	}}
	for _, mode := range []manifestMode{featureApply, featureCreate, editorApply} {
		err := rm.dryRunObject(context.Background(), doc, nil, nil, mode)
		require.ErrorContains(t, err, "namespace is required to address namespaced ConfigMap")
		var evidence interface{ MutationNotStarted() bool }
		require.True(t, errors.As(err, &evidence) && evidence.MutationNotStarted(), "%+v", mode)
	}
	assert.Empty(t, client.Actions(), "nothing is sent, not even a dry-run")
}
