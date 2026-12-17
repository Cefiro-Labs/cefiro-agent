package kube

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"
)

// PatchResource is the mutation primitive behind every day-2 op (block-pool,
// cluster, storage-class, volume patches). Verify a merge patch reaches the
// right namespaced object and that a missing target surfaces a not-found error.
func TestResourceManager_PatchResource(t *testing.T) {
	cm := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]interface{}{"name": "cfg", "namespace": "ns"},
		"data":       map[string]interface{}{"a": "1"},
	}}
	rm, _ := newTestResourceManager(t, nil, cm)
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}

	out, err := rm.PatchResource(context.Background(), gvk, "ns", "cfg", []byte(`{"data":{"a":"2"}}`), types.MergePatchType)
	require.NoError(t, err)
	require.NotNil(t, out)
	got, _, _ := unstructured.NestedString(out.Object, "data", "a")
	assert.Equal(t, "2", got, "merge patch must update the field")

	_, err = rm.PatchResource(context.Background(), gvk, "ns", "does-not-exist", []byte(`{"data":{"a":"2"}}`), types.MergePatchType)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}

// Every patch the agent sends names its field manager, whatever the patch type:
// a merge or JSON patch without one is recorded under the client's default
// manager, so ownership of the fields the agent set is lost between writes.
// A feature patch is cefiro-storage-agent and an editor patch cefiro-editor, dry-run
// or not (docs/specs/kubernetes-writes.md, criterion 29): recorded as the
// agent's own Update ownership, an editor's fields would be migrated by the
// next feature apply and overwritten (criterion 51). The fake client cannot
// apply a strategic merge patch to an unstructured object, so a reactor
// answers it after the client recorded the request.
func TestResourceManager_PatchAlwaysSetsFieldManager(t *testing.T) {
	patches := map[types.PatchType]string{
		types.MergePatchType:          `{"data":{"a":"2"}}`,
		types.JSONPatchType:           `[{"op":"replace","path":"/data/a","value":"4"}]`,
		types.StrategicMergePatchType: `{"data":{"a":"3"}}`,
	}
	for pt, body := range patches {
		for _, editor := range []bool{false, true} {
			for _, dryRun := range []bool{false, true} {
				cm := &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1", "kind": "ConfigMap",
					"metadata": map[string]interface{}{"name": "cfg", "namespace": "ns"},
					"data":     map[string]interface{}{"a": "1"},
				}}
				rm, client := newTestResourceManager(t, nil, cm)
				if pt == types.StrategicMergePatchType {
					client.PrependReactor("patch", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
						return true, cm.DeepCopy(), nil
					})
				}
				gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
				var err error
				want := fieldManagerName
				switch {
				case editor:
					want = editorFieldManagerName
					_, err = rm.PatchEditorResource(context.Background(), gvk, "ns", "cfg", []byte(body), pt, dryRun)
				case dryRun:
					_, err = rm.PatchResourceDryRun(context.Background(), gvk, "ns", "cfg", []byte(body), pt)
				default:
					_, err = rm.PatchResource(context.Background(), gvk, "ns", "cfg", []byte(body), pt)
				}
				require.NoError(t, err, "%s editor=%v dryRun=%v", pt, editor, dryRun)
				patches := 0
				for _, action := range client.Actions() {
					if patch, ok := action.(clienttesting.PatchActionImpl); ok {
						patches++
						assert.Equal(t, want, patch.GetPatchOptions().FieldManager, "%s editor=%v dryRun=%v", pt, editor, dryRun)
						assert.Equal(t, dryRun, len(patch.GetPatchOptions().DryRun) > 0, "%s editor=%v dryRun=%v", pt, editor, dryRun)
					}
				}
				require.Equal(t, 1, patches, "%s editor=%v dryRun=%v", pt, editor, dryRun)
			}
		}
	}
}

// The filesystem wizard emits these RFC6902 tests before appending. Verify the
// agent preserves their atomic failure semantics, including a replay after an
// uncertain first response; failure must not append again or overwrite state.
func TestResourceManager_GuardedFilesystemAppend(t *testing.T) {
	const patch = `[{"op":"test","path":"/metadata/uid","value":"original"},{"op":"test","path":"/spec/dataPools","value":[{"name":"old"}]},{"op":"add","path":"/spec/dataPools/-","value":{"name":"new"}}]`
	for _, tc := range []struct {
		name, uid string
		pools     []interface{}
		succeeds  bool
	}{
		{"unchanged", "original", []interface{}{map[string]interface{}{"name": "old"}}, true},
		{"recreated", "replacement", []interface{}{map[string]interface{}{"name": "old"}}, false},
		{"competing append", "original", []interface{}{map[string]interface{}{"name": "old"}, map[string]interface{}{"name": "other"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj := &unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]interface{}{"name": "fs", "namespace": "ns", "uid": tc.uid}, "spec": map[string]interface{}{"dataPools": tc.pools}}}
			// Fake dynamic client applies JSON Patch independent of CRD validation.
			rm, client := newTestResourceManager(t, nil, obj)
			gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
			result, err := rm.PatchResource(context.Background(), gvk, "ns", "fs", []byte(patch), types.JSONPatchType)
			if tc.succeeds {
				require.NoError(t, err)
				pools, _, err := unstructured.NestedSlice(result.Object, "spec", "dataPools")
				require.NoError(t, err)
				require.Len(t, pools, 2)
			} else {
				require.Error(t, err)
			}
			// A first success or a stale snapshot must both reject the next attempt.
			_, err = rm.PatchResource(context.Background(), gvk, "ns", "fs", []byte(patch), types.JSONPatchType)
			require.Error(t, err)
			stored, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("ns").Get(context.Background(), "fs", metav1.GetOptions{})
			require.NoError(t, err)
			actual, _, err := unstructured.NestedSlice(stored.Object, "spec", "dataPools")
			require.NoError(t, err)
			expected := tc.pools
			if tc.succeeds {
				expected = append(append([]interface{}{}, tc.pools...), map[string]interface{}{"name": "new"})
			}
			require.Equal(t, expected, actual)
		})
	}
}

// A dry-run patch asks Kubernetes for dryRun=All, so the apiserver persists
// nothing; the real patch never does (docs/specs/kubernetes-writes.md,
// criterion 16). The fake tracker ignores dryRun, so a reactor plays the
// apiserver: a request with dryRun=All gets the stored object back and
// changes nothing, any other request reaches the tracker and persists.
func TestPatchDryRunSetsDryRunAll(t *testing.T) {
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	patches := map[types.PatchType]string{
		types.MergePatchType: `{"data":{"a":"2"}}`,
		types.JSONPatchType:  `[{"op":"replace","path":"/data/a","value":"2"}]`,
	}
	for pt, body := range patches {
		for name, call := range map[string]func(*ResourceManager) (*unstructured.Unstructured, error){
			"dry-run": func(rm *ResourceManager) (*unstructured.Unstructured, error) {
				return rm.PatchResourceDryRun(context.Background(), gvk, "ns", "cfg", []byte(body), pt)
			},
			"editor dry-run": func(rm *ResourceManager) (*unstructured.Unstructured, error) {
				return rm.PatchEditorResource(context.Background(), gvk, "ns", "cfg", []byte(body), pt, true)
			},
			"patch": func(rm *ResourceManager) (*unstructured.Unstructured, error) {
				return rm.PatchResource(context.Background(), gvk, "ns", "cfg", []byte(body), pt)
			},
			"editor patch": func(rm *ResourceManager) (*unstructured.Unstructured, error) {
				return rm.PatchEditorResource(context.Background(), gvk, "ns", "cfg", []byte(body), pt, false)
			},
		} {
			t.Run(string(pt)+"/"+name, func(t *testing.T) {
				dryRun := strings.HasSuffix(name, "dry-run")
				cm := &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1", "kind": "ConfigMap",
					"metadata": map[string]interface{}{"name": "cfg", "namespace": "ns"},
					"data":     map[string]interface{}{"a": "1"},
				}}
				rm, client := newTestResourceManager(t, nil, cm)
				client.PrependReactor("patch", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
					if !slices.Equal(action.(clienttesting.PatchActionImpl).GetPatchOptions().DryRun, []string{metav1.DryRunAll}) {
						return false, nil, nil
					}
					stored, err := client.Tracker().Get(gvr, "ns", "cfg")
					return true, stored, err
				})

				out, err := call(rm)
				require.NoError(t, err)
				require.NotNil(t, out)

				var options []metav1.PatchOptions
				for _, action := range client.Actions() {
					if patch, ok := action.(clienttesting.PatchActionImpl); ok {
						options = append(options, patch.GetPatchOptions())
					}
				}
				require.Len(t, options, 1)
				want := "2"
				if dryRun {
					require.Equal(t, []string{metav1.DryRunAll}, options[0].DryRun)
					want = "1"
				} else {
					require.Empty(t, options[0].DryRun)
				}
				stored, err := client.Tracker().Get(gvr, "ns", "cfg")
				require.NoError(t, err)
				got, _, _ := unstructured.NestedString(stored.(*unstructured.Unstructured).Object, "data", "a")
				require.Equal(t, want, got, "stored value after %s", name)
			})
		}
	}
}

// Every JSON patch that guards a write against a replaced or concurrently
// changed object starts with the same two tests, then its operations.
func TestPinnedPatchTestsUIDAndResourceVersionFirst(t *testing.T) {
	raw, err := pinnedPatch("u1", "17", map[string]any{"op": "remove", "path": "/metadata/finalizers"}, json.RawMessage(`{"op":"add","path":"/x","value":1}`))
	require.NoError(t, err)
	require.JSONEq(t, `[
		{"op":"test","path":"/metadata/uid","value":"u1"},
		{"op":"test","path":"/metadata/resourceVersion","value":"17"},
		{"op":"remove","path":"/metadata/finalizers"},
		{"op":"add","path":"/x","value":1}
	]`, string(raw))
}
