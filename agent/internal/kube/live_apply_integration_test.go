//go:build integration

package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/stretchr/testify/require"
	"io"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"
)

// This opt-in integration test only mutates disposable ConfigMaps in an
// explicitly named audit namespace. It never uses the current context implicitly.
func TestLiveSSAOwnershipAndPreflight(t *testing.T) {
	ns := os.Getenv("LIVE_TEST_NAMESPACE")
	path := os.Getenv("LIVE_KUBECONFIG")
	if ns == "" || path == "" {
		t.Skip("explicit live test namespace and kubeconfig required")
	}
	require.True(t, strings.HasPrefix(ns, "cefiro-storage-agent-ensayo-"), "refusing a non-ensayo namespace")
	cfg, err := clientcmd.BuildConfigFromFlags("", path)
	require.NoError(t, err)
	client, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	ri := client.Resource(gvr).Namespace(ns)
	rm := &ResourceManager{dynamicClient: client, logger: slog.New(slog.NewTextHandler(io.Discard, nil)), restMapper: func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		if gvk.Kind != "ConfigMap" {
			return nil, fmt.Errorf("test only allows ConfigMaps")
		}
		return &meta.RESTMapping{Resource: gvr, GroupVersionKind: gvk, Scope: meta.RESTScopeNamespace}, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := fmt.Sprintf("ssa-%d", time.Now().UnixNano())
	owner, err := ri.Create(ctx, &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]interface{}{"name": name + "-owner", "namespace": ns},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)
	defer func() { _ = ri.Delete(context.Background(), owner.GetName(), metav1.DeleteOptions{}) }()
	defer func() {
		_, _ = ri.Patch(context.Background(), name, types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		_ = ri.Delete(context.Background(), name, metav1.DeleteOptions{})
	}()
	refs := []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: owner.GetName(), UID: owner.GetUID()}}
	ownerJSON, err := json.Marshal(refs)
	require.NoError(t, err)
	controller := fmt.Sprintf(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":%q,"namespace":%q,"finalizers":["cefiro.test/keep"],"ownerReferences":%s},"data":{"external":"controller"}}`, name, ns, ownerJSON)
	_, err = ri.Patch(ctx, name, types.ApplyPatchType, []byte(controller), metav1.PatchOptions{FieldManager: "ensayo-controller"})
	require.NoError(t, err)
	manifest := func(data string) *unstructured.Unstructured {
		obj := &unstructured.Unstructured{}
		require.NoError(t, obj.UnmarshalJSON([]byte(fmt.Sprintf(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":%q,"namespace":%q},"data":%s}`, name, ns, data))))
		return obj
	}
	desired := manifest(`{"owned":"v1","obsolete":"remove-me"}`)
	require.NoError(t, rm.dryRunObject(ctx, desired, nil, nil, featureApply))
	before, err := ri.Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotContains(t, before.Object["data"], "owned", "dry run wrote data")
	_, err = rm.applyObject(ctx, desired, fieldManagerName)
	require.NoError(t, err)
	_, err = rm.applyObject(ctx, manifest(`{"owned":"v2"}`), fieldManagerName)
	require.NoError(t, err)
	got, err := ri.Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, map[string]interface{}{"external": "controller", "owned": "v2"}, got.Object["data"])
	require.Equal(t, []string{"cefiro.test/keep"}, got.GetFinalizers())
	require.Equal(t, refs, got.GetOwnerReferences())
	conflict := manifest(`{"external":"steal"}`)
	require.True(t, apierrors.IsConflict(rm.dryRunObject(ctx, conflict, nil, nil, featureApply)))
	_, err = rm.applyObject(ctx, conflict, fieldManagerName)
	require.True(t, apierrors.IsConflict(err), "%v", err)
	after, err := ri.Get(ctx, name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, got.GetResourceVersion(), after.GetResourceVersion(), "conflict changed live state")
	t.Logf("live SSA verified: namespace=%s owned fields removed, controller finalizer preserved, dry-run no writes, conflict no force", ns)
}
