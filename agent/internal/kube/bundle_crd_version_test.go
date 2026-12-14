package kube

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery/cached/memory"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/restmapper"
	k8stesting "k8s.io/client-go/testing"
)

// Properties of docs/specs/kubernetes-writes.md, criteria 4, 31 and 55: a
// bundle's custom resources are written at the version they declare, after
// discovery serves it.

// switchingDiscovery serves the discovery document its serve function returns
// at the time of each call, so a test can make the cluster start serving a
// kind or a version when (or some time after) the bundle's CRD is applied.
type switchingDiscovery struct {
	*fakediscovery.FakeDiscovery
	serve func() []*metav1.APIResourceList
}

func (d *switchingDiscovery) now() *fakediscovery.FakeDiscovery {
	return &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{Resources: d.serve()}}
}

func (d *switchingDiscovery) ServerGroups() (*metav1.APIGroupList, error) {
	return d.now().ServerGroups()
}

func (d *switchingDiscovery) ServerGroupsWithContext(ctx context.Context) (*metav1.APIGroupList, error) {
	return d.now().ServerGroupsWithContext(ctx)
}

func (d *switchingDiscovery) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	return d.now().ServerResourcesForGroupVersion(gv)
}

func (d *switchingDiscovery) ServerResourcesForGroupVersionWithContext(ctx context.Context, gv string) (*metav1.APIResourceList, error) {
	return d.now().ServerResourcesForGroupVersionWithContext(ctx, gv)
}

func (d *switchingDiscovery) ServerGroupsAndResources() ([]*metav1.APIGroup, []*metav1.APIResourceList, error) {
	return d.now().ServerGroupsAndResources()
}

func (d *switchingDiscovery) ServerGroupsAndResourcesWithContext(ctx context.Context) ([]*metav1.APIGroup, []*metav1.APIResourceList, error) {
	return d.now().ServerGroupsAndResourcesWithContext(ctx)
}

func widgetResources(versions ...string) []*metav1.APIResourceList {
	lists := []*metav1.APIResourceList{
		{GroupVersion: "v1", APIResources: []metav1.APIResource{
			{Name: "namespaces", SingularName: "namespace", Kind: "Namespace", Verbs: []string{"get", "patch"}},
			{Name: "configmaps", SingularName: "configmap", Namespaced: true, Kind: "ConfigMap", Verbs: []string{"get", "patch"}},
		}},
		{GroupVersion: "apiextensions.k8s.io/v1", APIResources: []metav1.APIResource{
			{Name: "customresourcedefinitions", SingularName: "customresourcedefinition", Kind: "CustomResourceDefinition", Verbs: []string{"get", "patch"}},
		}},
	}
	for _, v := range versions {
		lists = append(lists, &metav1.APIResourceList{GroupVersion: "example.com/" + v, APIResources: []metav1.APIResource{
			{Name: "widgets", SingularName: "widget", Namespaced: true, Kind: "Widget", Verbs: []string{"get", "patch"}},
		}})
	}
	return lists
}

// widgetCluster is a ResourceManager wired to a real Mapper, as in production,
// over a discovery that serves Widget at before until the bundle's CRD is
// applied, and at after from lag later on.
func widgetCluster(t *testing.T, before, after []string, lag time.Duration) (*ResourceManager, *Mapper, func() []k8stesting.PatchActionImpl) {
	t.Helper()
	var appliedAt atomic.Pointer[time.Time]
	disc := &switchingDiscovery{FakeDiscovery: &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}, serve: func() []*metav1.APIResourceList {
		if at := appliedAt.Load(); at != nil && time.Since(*at) >= lag {
			return widgetResources(after...)
		}
		return widgetResources(before...)
	}}
	cached := memory.NewMemCacheClient(disc)
	mapper := newMapper(restmapper.NewDeferredDiscoveryRESTMapper(cached), cached, slog.New(slog.NewTextHandler(io.Discard, nil)))
	rm, client := newTestResourceManager(t, mapper.RESTMapping)
	wireMapper(rm, mapper)
	client.PrependReactor("patch", "customresourcedefinitions", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if len(action.(k8stesting.PatchActionImpl).GetPatchOptions().DryRun) == 0 {
			now := time.Now()
			appliedAt.CompareAndSwap(nil, &now)
		}
		return false, nil, nil
	})
	var mu sync.Mutex
	var widgetPatches []k8stesting.PatchActionImpl
	client.PrependReactor("patch", "widgets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		widgetPatches = append(widgetPatches, action.(k8stesting.PatchActionImpl))
		mu.Unlock()
		return false, nil, nil
	})
	return rm, mapper, func() []k8stesting.PatchActionImpl {
		mu.Lock()
		defer mu.Unlock()
		return append([]k8stesting.PatchActionImpl(nil), widgetPatches...)
	}
}

// wireMapper wires a ResourceManager to its Mapper as agent.go does.
func wireMapper(rm *ResourceManager, mapper *Mapper) {
	rm.SetDiscoveryReset(mapper.ForceReset)
	rm.SetFallbackForget(mapper.ForgetFallbacks)
}

const widgetBundle = `
apiVersion: v1
kind: Namespace
metadata:
  name: rook-ceph
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.example.com
spec:
  group: example.com
  names:
    kind: Widget
    plural: widgets
  scope: Namespaced
  versions:
  - name: v2
    served: true
    storage: true
  - name: v1
    served: true
    storage: false
---
apiVersion: example.com/v2
kind: Widget
metadata:
  name: w1
  namespace: rook-ceph
spec:
  onlyInV2: true
`

// A bundle that adds v2 to an existing CRD and declares a Widget at v2: the
// pre-flight resolves v2 to the served v1 (the Mapper's fallback), and the
// Widget used to be rewritten to v1 in place and applied there, where the
// structural schema prunes the v2-only field, while the result said "applied".
func TestBundleCRAtNewCRDVersionIsAppliedAtThatVersion(t *testing.T) {
	rm, mapper, widgetPatches := widgetCluster(t, []string{"v1"}, []string{"v2", "v1"}, 0)

	results, err := rm.ApplyManifest(context.Background(), []byte(widgetBundle))
	require.NoError(t, err)
	require.Len(t, results, 3)
	for _, r := range results {
		require.Emptyf(t, r.Error, "%s/%s", r.Kind, r.Name)
	}
	assert.Equal(t, "v2", results[2].Version)

	var applied []k8stesting.PatchActionImpl
	for _, p := range widgetPatches() {
		if p.GetPatchType() == types.ApplyPatchType && len(p.GetPatchOptions().DryRun) == 0 {
			applied = append(applied, p)
		}
	}
	require.Len(t, applied, 1, "the Widget is applied once")
	assert.Equal(t, "v2", applied[0].GetResource().Version, "written at the version it declares")
	assert.Contains(t, string(applied[0].GetPatch()), `"apiVersion":"example.com/v2"`)

	mapping, err := mapper.RESTMapping(schema.GroupVersionKind{Group: "example.com", Version: "v2", Kind: "Widget"})
	require.NoError(t, err)
	assert.Equal(t, "v2", mapping.GroupVersionKind.Version, "the version fallback for the bundle's kind is forgotten")
}

// The pre-flight validates copies: the documents the apply writes are the
// documents as declared (criterion 4).
func TestPreflightDoesNotMutateDocuments(t *testing.T) {
	served := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		switch gvk.Kind {
		case "StorageClass":
			return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"}, Scope: meta.RESTScopeRoot}, nil
		case "Widget": // served only at v1, the Mapper's fallback for v2
			v1 := schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}
			return &meta.RESTMapping{GroupVersionKind: v1, Resource: schema.GroupVersionResource{Group: "example.com", Version: "v1", Resource: "widgets"}, Scope: meta.RESTScopeNamespace}, nil
		}
		return applyBundleMapper(gvk)
	}
	rm, _ := newTestResourceManager(t, served)
	docs, decodeErrs := decodeManifestDocuments(context.Background(), []byte(widgetBundle+`
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: fast
  namespace: ignored-on-a-cluster-scoped-kind
provisioner: example.com
`))
	require.Empty(t, decodeErrs)
	declared := make([]*unstructured.Unstructured, len(docs))
	for i := range docs {
		declared[i] = docs[i].DeepCopy()
	}
	bundleNS, bundleCRD, _ := rm.bundleScopeHints(docs)

	failures, migrated, _ := rm.preflightManifestTyped(context.Background(), docs, bundleNS, bundleCRD, featureApply)
	require.Empty(t, failures)
	require.False(t, migrated)
	assert.Equal(t, declared, docs)
}

// Established does not mean discovery lists the kind: the apiextensions
// discovery controller adds it asynchronously. The bundle's custom resources
// wait for it (criterion 31) instead of failing as unknown kinds, a miss the
// agent then remembered for 30 s.
func TestInBundleCRWaitsForDiscoveryLag(t *testing.T) {
	rm, _, widgetPatches := widgetCluster(t, nil, []string{"v2", "v1"}, 150*time.Millisecond)

	results, err := rm.ApplyManifest(context.Background(), []byte(widgetBundle))
	require.NoError(t, err)
	require.Len(t, results, 3)
	for _, r := range results {
		require.Emptyf(t, r.Error, "%s/%s", r.Kind, r.Name)
	}
	var applied int
	for _, p := range widgetPatches() {
		if len(p.GetPatchOptions().DryRun) == 0 {
			applied++
			assert.Equal(t, "v2", p.GetResource().Version)
		}
	}
	assert.Equal(t, 1, applied)
}

// A manifest document at a version the cluster does not serve for its kind
// is refused before any request, as not started, instead of being rewritten
// to the served version without converting its body (criterion 55).
func TestUnservedVersionWriteIsNotStarted(t *testing.T) {
	rm, mapper, widgetPatches := widgetCluster(t, []string{"v1"}, []string{"v1"}, 0)
	manifest := `
apiVersion: example.com/v2
kind: Widget
metadata:
  name: w1
  namespace: rook-ceph
`
	for name, write := range map[string]func(context.Context, []byte) ([]AppliedResource, error){
		"apply":  rm.ApplyManifest,
		"create": rm.CreateManifest,
		"editor": rm.ApplyEditorManifest,
	} {
		t.Run(name, func(t *testing.T) {
			results, err := write(context.Background(), []byte(manifest))
			require.Error(t, err)
			assert.Nil(t, results)
			assert.Contains(t, err.Error(), "version not served")
			assert.Empty(t, widgetPatches(), "nothing is sent, not even a dry-run")
		})
	}

	// The apply phase refuses it too, for a document that got past a
	// pre-flight (a CRD of the bundle that did not add the version).
	doc, _ := decodeManifestDocuments(context.Background(), []byte(manifest))
	require.Len(t, doc, 1)
	_, err := mapper.RESTMapping(doc[0].GroupVersionKind()) // memoizes v2 -> v1
	require.NoError(t, err)
	for name, write := range map[string]func() error{
		"apply":  func() error { _, err := rm.applyObject(context.Background(), doc[0], fieldManagerName); return err },
		"create": func() error { _, err := rm.createObject(context.Background(), doc[0]); return err },
	} {
		t.Run(name+" phase", func(t *testing.T) {
			err := write()
			var notServed *VersionNotServedError
			require.ErrorAs(t, err, &notServed)
			assert.True(t, notServed.MutationNotStarted())
			var evidence interface{ MutationNotStarted() bool }
			require.True(t, errors.As(err, &evidence) && evidence.MutationNotStarted())
			assert.Empty(t, widgetPatches())
			assert.Equal(t, "example.com/v2", doc[0].GetAPIVersion(), "the document is never relabeled")
		})
	}
}
