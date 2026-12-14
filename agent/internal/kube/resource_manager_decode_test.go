package kube

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"
)

// stickyJSONStream is two JSON objects and the start of a third.
const stickyJSONStream = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"a","namespace":"x"}}{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"b","namespace":"x"}}{`

func TestDecodeManifestDocuments(t *testing.T) {
	t.Run("valid multi-document manifest", func(t *testing.T) {
		manifest := `
apiVersion: v1
kind: ConfigMap
metadata:
  name: one
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: two
`
		docs, errs := decodeManifestDocuments(context.Background(), []byte(manifest))
		require.Len(t, docs, 2)
		assert.Empty(t, errs)
		assert.Equal(t, "one", docs[0].GetName())
		assert.Equal(t, "two", docs[1].GetName())
	})

	t.Run("decode error is recorded", func(t *testing.T) {
		manifest := `::: not yaml :::`
		docs, errs := decodeManifestDocuments(context.Background(), []byte(manifest))
		assert.Empty(t, docs)
		require.Len(t, errs, 1)
		assert.Contains(t, errs[0], "failed to decode document")
	})

	// Once a JSON stream decoded two objects, encoding/json's error is sticky:
	// Decode returns it forever, and it is not io.EOF. Decoding stops at the
	// first such error, which refuses the bundle anyway (criterion 57).
	t.Run("a syntax error after two JSON objects ends decoding", func(t *testing.T) {
		var docs []*unstructured.Unstructured
		var errs []string
		done := make(chan struct{})
		go func() {
			defer close(done)
			docs, errs = decodeManifestDocuments(context.Background(), []byte(stickyJSONStream))
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("decoding a JSON stream with a syntax error after two objects never ended")
		}
		require.Len(t, docs, 2)
		require.Len(t, errs, 1)
		assert.Contains(t, errs[0], "failed to decode document")
	})

	t.Run("a context that ended stops decoding", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		docs, errs := decodeManifestDocuments(ctx, []byte(stickyJSONStream))
		assert.Empty(t, docs)
		require.Len(t, errs, 1)
		assert.Contains(t, errs[0], "context canceled")
	})

	t.Run("missing metadata name is skipped with error", func(t *testing.T) {
		manifest := `
apiVersion: v1
kind: ConfigMap
metadata: {}
`
		docs, errs := decodeManifestDocuments(context.Background(), []byte(manifest))
		assert.Empty(t, docs)
		require.Len(t, errs, 1)
		assert.Contains(t, errs[0], "missing kind or metadata.name")
	})

	t.Run("empty documents are ignored", func(t *testing.T) {
		manifest := `
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: only
`
		docs, errs := decodeManifestDocuments(context.Background(), []byte(manifest))
		require.Len(t, docs, 1)
		assert.Equal(t, "only", docs[0].GetName())
		assert.Empty(t, errs)
	})
}

func TestResourceManager_applyObject_CreateAndUpdate(t *testing.T) {
	t.Run("creates new object", func(t *testing.T) {
		rm, dynamicClient := newTestResourceManager(t, bundleMapper)
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "new-cm", "namespace": "rook-ceph"},
			"data":     map[string]interface{}{"k": "v"},
		}}
		out, err := rm.applyObject(context.Background(), obj, fieldManagerName)
		require.NoError(t, err)
		assert.Equal(t, "new-cm", out.GetName())

		gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
		got, err := dynamicClient.Resource(gvr).Namespace("rook-ceph").Get(context.Background(), "new-cm", metav1.GetOptions{})
		require.NoError(t, err)
		val, _, _ := unstructured.NestedString(got.Object, "data", "k")
		assert.Equal(t, "v", val)
	})

	t.Run("create error other than already exists", func(t *testing.T) {
		rm, dynamicClient := newTestResourceManager(t, bundleMapper)
		dynamicClient.PrependReactor("patch", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("quota exceeded")
		})
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "fail-cm", "namespace": "rook-ceph"},
		}}
		_, err := rm.applyObject(context.Background(), obj, fieldManagerName)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "quota exceeded")
	})

	t.Run("update error on existing object", func(t *testing.T) {
		existing := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "upd-cm", "namespace": "rook-ceph", "resourceVersion": "9"},
		}}
		rm, dynamicClient := newTestResourceManager(t, bundleMapper, existing)
		dynamicClient.PrependReactor("patch", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("immutable field")
		})
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "upd-cm", "namespace": "rook-ceph"},
			"data":     map[string]interface{}{"k": "v2"},
		}}
		_, err := rm.applyObject(context.Background(), obj, fieldManagerName)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "immutable field")
	})
}

func TestResourceManager_dryRunObject(t *testing.T) {
	t.Run("tolerates bundle namespace not found", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, bundleMapper)
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph"},
		}}
		err := rm.dryRunObject(context.Background(), obj, map[string]bool{"rook-ceph": true}, nil, featureApply)
		assert.NoError(t, err)
	})

	t.Run("tolerates unknown kind when bundle installs CRD", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
			return nil, errors.New("no match")
		})
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "example.com/v1", "kind": "Widget",
			"metadata": map[string]interface{}{"name": "w", "namespace": "rook-ceph"},
		}}
		gk := schema.GroupKind{Group: "example.com", Kind: "Widget"}
		err := rm.dryRunObject(context.Background(), obj, nil, map[schema.GroupKind]bool{gk: true}, featureApply)
		assert.NoError(t, err)
	})

	t.Run("unknown kind without bundle CRD fails", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
			return nil, errors.New("no match")
		})
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "example.com/v1", "kind": "Widget",
			"metadata": map[string]interface{}{"name": "w"},
		}}
		err := rm.dryRunObject(context.Background(), obj, nil, nil, featureApply)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown resource kind")
	})

	t.Run("already exists triggers update dry-run validation", func(t *testing.T) {
		existing := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph", "resourceVersion": "1"},
			"data":     map[string]interface{}{"k": "v1"},
		}}
		rm, _ := newTestResourceManager(t, bundleMapper, existing)
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph"},
			"data":     map[string]interface{}{"k": "v2"},
		}}
		err := rm.dryRunObject(context.Background(), obj, nil, nil, featureApply)
		assert.NoError(t, err)
	})

	t.Run("already exists update dry-run failure surfaces error", func(t *testing.T) {
		existing := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph", "resourceVersion": "1"},
		}}
		rm, dynamicClient := newTestResourceManager(t, bundleMapper, existing)
		dynamicClient.PrependReactor("patch", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("immutable field changed")
		})
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph"},
			"data":     map[string]interface{}{"k": "v2"},
		}}
		err := rm.dryRunObject(context.Background(), obj, nil, nil, featureApply)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "immutable field changed")
	})

	t.Run("apply dry-run does not read live metadata", func(t *testing.T) {
		existing := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph", "resourceVersion": "1"},
		}}
		rm, dynamicClient := newTestResourceManager(t, bundleMapper, existing)
		dynamicClient.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("temporary get failure")
		})
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph"},
		}}
		err := rm.dryRunObject(context.Background(), obj, nil, nil, featureApply)
		assert.NoError(t, err)
	})
}

func TestResourceManager_applyObject_DoesNotNeedGetPermission(t *testing.T) {
	existing := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph", "resourceVersion": "1"},
	}}
	rm, dynamicClient := newTestResourceManager(t, bundleMapper, existing)
	dynamicClient.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("get denied")
	})
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph"},
	}}
	_, err := rm.applyObject(context.Background(), obj, fieldManagerName)
	require.NoError(t, err)
}

func TestResourceManager_WatchResources_MappingError(t *testing.T) {
	rm, _ := newTestResourceManager(t, func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		return nil, errors.New("mapping unavailable")
	})
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "Pod"}

	_, err := rm.WatchResources(context.Background(), gvk, ListOptions{Namespace: "ns"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "error getting interface")
}

func TestResourceManager_ResourceExists_GetError(t *testing.T) {
	rm, dynamicClient := newTestResourceManager(t, nil)
	dynamicClient.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}

	exists, err := rm.ResourceExists(context.Background(), gvk, "ns", "cfg")
	require.Error(t, err)
	assert.False(t, exists)
}

// An apply is one server-side-apply PATCH, whether the object exists or not:
// no GET, Create or Update beside it (a 59-document Rook bundle costs 59
// requests, not several each).
func TestResourceManager_applyObject_SendsASingleServerSideApply(t *testing.T) {
	t.Run("an existing object is patched in place without probing", func(t *testing.T) {
		existing := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph", "resourceVersion": "9"},
			"data":     map[string]interface{}{"k": "v1"},
		}}
		rm, dynamicClient := newTestResourceManager(t, bundleMapper, existing)
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph", "resourceVersion": "9"},
			"data":     map[string]interface{}{"k": "v2"},
		}}

		_, err := rm.applyObject(context.Background(), obj, fieldManagerName)
		require.NoError(t, err)

		var verbs []string
		for _, a := range dynamicClient.Actions() {
			verbs = append(verbs, a.GetVerb())
		}
		assert.Equal(t, []string{"patch"}, verbs)

		got, err := dynamicClient.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
			Namespace("rook-ceph").Get(context.Background(), "cm", metav1.GetOptions{})
		require.NoError(t, err)
		val, _, _ := unstructured.NestedString(got.Object, "data", "k")
		assert.Equal(t, "v2", val)
	})

	t.Run("an object that vanished after the pre-flight is created by the same patch", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, bundleMapper)
		obj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph", "resourceVersion": "9"},
		}}

		out, err := rm.applyObject(context.Background(), obj, fieldManagerName)
		require.NoError(t, err)
		assert.Equal(t, "cm", out.GetName())
	})
}

func TestCreateObjectNeverUpdatesConcurrentWinner(t *testing.T) {
	rm, client := newTestResourceManager(t, bundleMapper)
	obj := &unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]interface{}{"name": "race", "namespace": "rook-ceph"}, "data": map[string]interface{}{"owner": "winner"}}}
	// A third party creates the object after the API existence check.
	_, err := rm.createObject(context.Background(), obj.DeepCopy())
	require.NoError(t, err)
	loser := obj.DeepCopy()
	require.NoError(t, unstructured.SetNestedField(loser.Object, "loser", "data", "owner"))
	_, err = rm.createObject(context.Background(), loser)
	require.Error(t, err)
	live, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("rook-ceph").Get(context.Background(), "race", metav1.GetOptions{})
	require.NoError(t, err)
	owner, _, _ := unstructured.NestedString(live.Object, "data", "owner")
	assert.Equal(t, "winner", owner)
	for _, action := range client.Actions() {
		assert.NotEqual(t, "update", action.GetVerb())
		assert.NotEqual(t, "patch", action.GetVerb())
	}
}

// The agent never applies a List as one object, and does not unpack its
// items: a manifest with a document of kind List, named or not, of any group,
// is refused whole before any request, not even a dry-run, as not started,
// with a message that says why (docs/specs/kubernetes-writes.md, criterion
// 58). The mapper here even serves a kind named List, so nothing but that
// refusal keeps a named List from its dry-run.
func TestListManifestIsRefusedUpFront(t *testing.T) {
	listMapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		if gvk.Kind == "List" {
			return &meta.RESTMapping{Resource: schema.GroupVersionResource{Group: gvk.Group, Version: gvk.Version, Resource: "lists"}, Scope: meta.RESTScopeNamespace}, nil
		}
		return bundleMapper(gvk)
	}
	manifests := map[string]string{
		"kubectl get -o yaml": "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: ConfigMap\n  metadata:\n    name: a\n    namespace: ns\n",
		"named":               "apiVersion: v1\nkind: List\nmetadata:\n  name: l\n  namespace: ns\nitems: []\n",
		"custom group":        "apiVersion: x.example/v1\nkind: List\nmetadata:\n  name: l\n  namespace: ns\nitems: []\n",
		"after a document":    configMapManifest + "---\napiVersion: v1\nkind: List\nmetadata:\n  name: l\n  namespace: ns\nitems: []\n",
	}
	for name, manifest := range manifests {
		for mode, write := range map[string]func(*ResourceManager) ([]AppliedResource, error){
			"apply": func(rm *ResourceManager) ([]AppliedResource, error) {
				return rm.ApplyManifest(context.Background(), []byte(manifest))
			},
			"create": func(rm *ResourceManager) ([]AppliedResource, error) {
				return rm.CreateManifest(context.Background(), []byte(manifest))
			},
			"editor apply": func(rm *ResourceManager) ([]AppliedResource, error) {
				return rm.ApplyEditorManifest(context.Background(), []byte(manifest))
			},
		} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				rm, client := newTestResourceManager(t, listMapper)
				results, err := write(rm)
				require.Error(t, err)
				require.Empty(t, results)
				require.Contains(t, err.Error(), "kind List is not supported")
				require.True(t, notStartedEvidence(err), "refused before any request")
				require.Empty(t, client.Actions(), "not even a dry-run")
			})
		}
	}
}
