package kube

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

var podGVK = schema.GroupVersionKind{Version: "v1", Kind: "Pod"}

// testPod builds a Pod, optionally already Terminating (deletionTimestamp set)
// and held by a finalizer — the state force delete exists to unstick.
func testPod(name string, terminating bool) *unstructured.Unstructured {
	pod := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata": map[string]interface{}{
			"name":            name,
			"namespace":       "ns",
			"uid":             "uid-original",
			"resourceVersion": "17",
			"finalizers":      []interface{}{"example.com/protect"},
		},
	}}
	if terminating {
		now := metav1.Now()
		pod.SetDeletionTimestamp(&now)
	}
	return pod
}

// forceDelete is the only force path: guarded by the UID the caller observed
// (testPod's), with no resourceVersion so the read decides the version pinned.
func forceDelete(rm *ResourceManager, name string) error {
	return rm.DeleteResourceIfUID(context.Background(), podGVK, "ns", name, "uid-original", "", true)
}

func TestForceDeleteResource(t *testing.T) {
	t.Run("refuses an object that is not terminating", func(t *testing.T) {
		// The guard that keeps force from being a way around finalizer
		// protections: stripping finalizers off a live object would skip
		// pvc-protection and Rook's dependency checks outright.
		rm, client := newTestResourceManager(t, nil, testPod("live", false))

		err := forceDelete(rm, "live")

		require.Error(t, err)
		assert.Contains(t, err.Error(), "not terminating")
		// The object must survive untouched — no delete may have been issued.
		for _, action := range client.Actions() {
			assert.NotEqual(t, "delete", action.GetVerb(), "force delete must not touch a live object")
		}
	})

	t.Run("clears finalizers on a terminating object", func(t *testing.T) {
		rm, client := newTestResourceManager(t, nil, testPod("stuck", true))
		// The fake tracker has no finalizer semantics and would just drop the
		// object; a real apiserver keeps a finalizer-held object alive, which is
		// precisely the state that makes the finalizer patch necessary.
		client.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, nil
		})

		require.NoError(t, forceDelete(rm, "stuck"))

		var deleted, patched bool
		for _, action := range client.Actions() {
			switch action.GetVerb() {
			case "delete":
				deleted = true
			case "patch":
				patched = true
			}
		}
		assert.True(t, deleted, "expected a grace-0 delete")
		assert.True(t, patched, "expected the finalizers to be cleared")
	})

	t.Run("missing object is an idempotent success", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, nil)

		assert.NoError(t, forceDelete(rm, "gone"))
	})

	t.Run("a failed re-read is an error, not a silent success", func(t *testing.T) {
		// A transient Get failure after the delete leaves the finalizers in
		// place. Reporting success there would tell the user the object was
		// forced away while it sits there Terminating forever.
		rm, client := newTestResourceManager(t, nil, testPod("stuck", true))
		gets := 0
		client.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			gets++
			if gets == 1 { // the pre-delete terminating check
				return false, nil, nil
			}
			return true, nil, k8serrors.NewInternalError(assert.AnError)
		})

		err := forceDelete(rm, "stuck")

		require.Error(t, err)
		assert.Contains(t, err.Error(), "clear finalizers")
	})
}

func TestForceDeletePinsObjectIdentity(t *testing.T) { // NOSONAR -- explicit orchestration and fail-closed branches preserve this workflow's invariants.
	t.Run("delete uses both UID and version preconditions", func(t *testing.T) {
		rm, client := newTestResourceManager(t, nil, testPod("stuck", true))
		client.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			opts := action.(k8stesting.DeleteAction).GetDeleteOptions()
			require.NotNil(t, opts.Preconditions)
			require.EqualValues(t, "uid-original", *opts.Preconditions.UID)
			require.Equal(t, "17", *opts.Preconditions.ResourceVersion)
			return true, nil, k8serrors.NewConflict(schema.GroupResource{Resource: "pods"}, "stuck", assert.AnError)
		})
		require.Error(t, forceDelete(rm, "stuck"))
		for _, action := range client.Actions() {
			require.NotEqual(t, "patch", action.GetVerb())
		}
	})
	for _, stage := range []string{"before reread", "before patch"} {
		for _, change := range []string{"replacement", "controller update"} {
			t.Run(stage+"/"+change, func(t *testing.T) {
				original := testPod("stuck", true)
				rm, client := newTestResourceManager(t, nil, original)
				replacement := original.DeepCopy()
				if change == "replacement" {
					replacement.SetUID("uid-replacement")
				} else {
					replacement.SetResourceVersion("18")
				}
				gvr := schema.GroupVersionResource{Version: "v1", Resource: "pods"}
				client.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if stage == "before reread" {
						require.NoError(t, client.Tracker().Update(gvr, replacement, "ns"))
					}
					return true, nil, nil
				})
				if stage == "before patch" {
					client.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
						require.NoError(t, client.Tracker().Update(gvr, replacement, "ns"))
						return false, nil, nil // tracker applies the real JSON Patch tests
					})
				}
				err := forceDelete(rm, "stuck")
				if stage == "before reread" && change == "controller update" {
					// A fresh read of the same terminating object can be acted upon.
					require.NoError(t, err)
					return
				}
				if stage == "before reread" && change == "replacement" {
					// The forced object is gone; its replacement is left alone
					// (TestForceDeleteReplacementCountsAsSuccess).
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
				stored, err := client.Tracker().Get(gvr, "ns", "stuck")
				require.NoError(t, err)
				require.Equal(t, []string{"example.com/protect"}, stored.(*unstructured.Unstructured).GetFinalizers())
			})
		}
	}
	for _, field := range []string{"uid", "resourceVersion"} {
		t.Run("missing "+field, func(t *testing.T) {
			pod := testPod("stuck", true)
			unstructured.RemoveNestedField(pod.Object, "metadata", field)
			rm, client := newTestResourceManager(t, nil, pod)
			require.Error(t, forceDelete(rm, "stuck"))
			for _, action := range client.Actions() {
				require.Equal(t, "get", action.GetVerb())
			}
		})
	}
}

func TestDeleteResourceIfUIDUsesServerPreconditions(t *testing.T) {
	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprint(force), func(t *testing.T) {
			rm, client := newTestResourceManager(t, nil, testPod("stuck", true))
			client.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
				opts := action.(k8stesting.DeleteAction).GetDeleteOptions()
				require.NotNil(t, opts.Preconditions)
				require.EqualValues(t, "uid-original", *opts.Preconditions.UID)
				require.Equal(t, "17", *opts.Preconditions.ResourceVersion)
				return true, nil, k8serrors.NewConflict(schema.GroupResource{Resource: "pods"}, "stuck", assert.AnError)
			})
			require.Error(t, rm.DeleteResourceIfUID(context.Background(), podGVK, "ns", "stuck", "uid-original", "17", force))
			for _, action := range client.Actions() {
				require.NotEqual(t, "patch", action.GetVerb())
			}
		})
	}
	t.Run("force cannot affect a replacement", func(t *testing.T) {
		rm, client := newTestResourceManager(t, nil, testPod("stuck", true))
		require.Error(t, rm.DeleteResourceIfUID(context.Background(), podGVK, "ns", "stuck", "previous-uid", "17", true))
		for _, action := range client.Actions() {
			require.Equal(t, "get", action.GetVerb())
		}
	})
	t.Run("UID is mandatory", func(t *testing.T) {
		rm, client := newTestResourceManager(t, nil, testPod("stuck", true))
		require.Error(t, rm.DeleteResourceIfUID(context.Background(), podGVK, "ns", "stuck", "", "", false))
		require.Empty(t, client.Actions())
	})
}

// A name holds one object at a time: after the grace-0 DELETE pinned to the
// forced object's UID succeeded, an object of another UID under that name (a
// StatefulSet's recreated Pod) proves the forced one is gone. The forced
// delete succeeded; the replacement is never touched (criterion 8).
func TestForceDeleteReplacementCountsAsSuccess(t *testing.T) {
	rm, client := newTestResourceManager(t, nil, testPod("web-0", true))
	replacement := testPod("web-0", false)
	replacement.SetUID("uid-replacement")
	replacement.SetResourceVersion("30")
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "pods"}
	client.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		// The controller recreates web-0 before the agent reads it again.
		require.NoError(t, client.Tracker().Update(gvr, replacement.DeepCopy(), "ns"))
		return true, nil, nil
	})

	require.NoError(t, forceDelete(rm, "web-0"))

	for _, action := range client.Actions() {
		require.NotEqual(t, "patch", action.GetVerb(), "the replacement's finalizers are never patched")
	}
	stored, err := client.Tracker().Get(gvr, "ns", "web-0")
	require.NoError(t, err)
	require.Equal(t, replacement.Object, stored.(*unstructured.Unstructured).Object)
}

// The forced delete's finalizer patch is a patch like any other: it names the
// agent's field manager, so Kubernetes never records it under client-go's
// default manager (docs/specs/kubernetes-writes.md, criterion 29).
func TestForcedDeleteFinalizerPatchNamesFieldManager(t *testing.T) {
	rm, client := newTestResourceManager(t, nil, testPod("stuck", true))
	// A real apiserver keeps a finalizer-held object after the DELETE.
	client.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})

	require.NoError(t, forceDelete(rm, "stuck"))

	patches := 0
	for _, action := range client.Actions() {
		patch, ok := action.(k8stesting.PatchActionImpl)
		if !ok {
			continue
		}
		patches++
		require.Equal(t, fieldManagerName, patch.GetPatchOptions().FieldManager)
		require.Contains(t, string(patch.GetPatch()), `"path":"/metadata/finalizers"`)
	}
	require.Equal(t, 1, patches, "one finalizer patch")
}

// Spec: rados-namespaces-and-subvolume-groups criterion 72 (defence in depth): the guarded delete of
// a ceph.rook.io object reads the live object and refuses one that carries the force annotation.
func TestGuardedDeleteOfARookObjectRefusesTheLiveForceAnnotation(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephBlockPoolRadosNamespace"}
	mapper := func(schema.GroupVersionKind) (*meta.RESTMapping, error) {
		return &meta.RESTMapping{Resource: schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephblockpoolradosnamespaces"}, Scope: meta.RESTScopeNamespace}, nil
	}
	object := func(value any) *unstructured.Unstructured {
		md := map[string]interface{}{"name": "tenant", "namespace": "rook-ceph", "uid": "u1", "resourceVersion": "5"}
		if value != nil {
			md["annotations"] = map[string]interface{}{"rook.io/force-deletion": value}
		}
		return &unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "ceph.rook.io/v1", "kind": "CephBlockPoolRadosNamespace", "metadata": md}}
	}
	deletes := func(client *fake.FakeDynamicClient) (n int) {
		for _, a := range client.Actions() {
			if a.GetVerb() == "delete" {
				n++
			}
		}
		return n
	}
	for _, value := range []any{"true", "True", " TRUE "} {
		rm, client := newTestResourceManager(t, mapper, object(value))
		err := rm.DeleteResourceIfUID(context.Background(), gvk, "rook-ceph", "tenant", "u1", "", false)
		require.Error(t, err, value)
		assert.True(t, k8serrors.IsConflict(err), value)
		assert.Zero(t, deletes(client), "nothing is deleted")
	}
	rm, client := newTestResourceManager(t, mapper, object("false"))
	require.NoError(t, rm.DeleteResourceIfUID(context.Background(), gvk, "rook-ceph", "tenant", "u1", "", false))
	assert.Equal(t, 1, deletes(client))
	rm, client = newTestResourceManager(t, mapper, object(nil))
	require.NoError(t, rm.DeleteResourceIfUID(context.Background(), gvk, "rook-ceph", "tenant", "u1", "", false))
	assert.Equal(t, 1, deletes(client))
	action := client.Actions()[len(client.Actions())-1].(k8stesting.DeleteAction)
	version := action.GetDeleteOptions().Preconditions.ResourceVersion
	require.NotNil(t, version)
	require.Equal(t, "5", *version)

	t.Run("force rechecks the version read by the annotation guard", func(t *testing.T) {
		target := object(nil)
		now := metav1.Now()
		target.SetDeletionTimestamp(&now)
		rm, client := newTestResourceManager(t, mapper, target)
		reads := 0
		client.PrependReactor("get", "cephblockpoolradosnamespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
			reads++
			reply := target.DeepCopy()
			if reads == 2 {
				reply.SetResourceVersion("6")
			}
			return true, reply, nil
		})
		err := rm.DeleteResourceIfUID(context.Background(), gvk, "rook-ceph", "tenant", "u1", "", true)
		require.True(t, k8serrors.IsConflict(err), "%v", err)
		require.Equal(t, 2, reads)
		require.Zero(t, deletes(client))
	})

	for _, tc := range []struct {
		name, live, expected string
	}{
		{"version missing", "", ""},
		{"caller's version changed", "5", "4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := object(nil)
			target.SetResourceVersion(tc.live)
			rm, client := newTestResourceManager(t, mapper, target)
			err := rm.DeleteResourceIfUID(context.Background(), gvk, "rook-ceph", "tenant", "u1", tc.expected, false)
			require.True(t, k8serrors.IsConflict(err), "%v", err)
			require.Zero(t, deletes(client))
		})
	}
}

func TestGuardedPodDeleteWithoutAResourceVersionOnlyPinsTheUID(t *testing.T) {
	rm, client := newTestResourceManager(t, nil, testPod("web", false))
	require.NoError(t, rm.DeleteResourceIfUID(context.Background(), podGVK, "ns", "web", "uid-original", "", false))
	require.Len(t, client.Actions(), 1)
	action := client.Actions()[0].(k8stesting.DeleteAction)
	require.EqualValues(t, "uid-original", *action.GetDeleteOptions().Preconditions.UID)
	require.Nil(t, action.GetDeleteOptions().Preconditions.ResourceVersion)
}
