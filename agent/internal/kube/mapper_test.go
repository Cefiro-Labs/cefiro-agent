package kube

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	k8stesting "k8s.io/client-go/testing"
)

// newTestMapper creates a Mapper by injecting a fake discovery client,
// which lets us control which resources "exist" in the simulated cluster.
func newTestMapper(t *testing.T, fakeDiscovery *fakediscovery.FakeDiscovery) *Mapper {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// We use the real in-memory cache implementation, but feed it with our fake discovery.
	cachedDiscoveryClient := memory.NewMemCacheClient(fakeDiscovery)

	return newMapper(restmapper.NewDeferredDiscoveryRESTMapper(cachedDiscoveryClient), cachedDiscoveryClient, logger)
}

// stubMapper is a Mapper over a scripted REST mapper and a discovery that
// serves nothing and fails no group. A nil logger discards.
func stubMapper(t *testing.T, mapper meta.ResettableRESTMapper, logger *slog.Logger) *Mapper {
	t.Helper()
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return newMapper(mapper, memory.NewMemCacheClient(&fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}), logger)
}

func TestMapper(t *testing.T) {

	// Define the resources our fake cluster "knows"
	staleResources := []*metav1.APIResourceList{
		{
			GroupVersion: "v1",
			APIResources: []metav1.APIResource{
				{Name: "pods", SingularName: "pod", Namespaced: true, Kind: "Pod", Verbs: []string{"get", "list"}},
				{Name: "services", SingularName: "service", Namespaced: true, Kind: "Service", Verbs: []string{"get", "list"}},
			},
		},
	}

	deploymentResource := &metav1.APIResourceList{
		GroupVersion: "apps/v1",
		APIResources: []metav1.APIResource{
			{Name: "deployments", SingularName: "deployment", Namespaced: true, Kind: "Deployment", Verbs: []string{"get", "list"}, Group: "apps"},
		},
	}

	podGVK := schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}
	deploymentGVK := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}

	t.Run("should find mapping for a known resource", func(t *testing.T) {
		// Arrange
		fakeDiscovery := &fakediscovery.FakeDiscovery{
			Fake: &k8stesting.Fake{},
		}
		fakeDiscovery.Resources = staleResources
		mapper := newTestMapper(t, fakeDiscovery)

		// Act
		mapping, err := mapper.RESTMapping(podGVK)

		// Assert
		require.NoError(t, err)
		require.NotNil(t, mapping)
		assert.Equal(t, "pods", mapping.Resource.Resource)
	})

	t.Run("should retry and find mapping after cache invalidation", func(t *testing.T) {
		// Arrange: at first the cluster serves Pods and Services only
		fakeDiscovery := &fakediscovery.FakeDiscovery{
			Fake: &k8stesting.Fake{},
		}
		fakeDiscovery.Resources = staleResources
		mapper := newTestMapper(t, fakeDiscovery)

		// Act 1: try to look up a Deployment, which should fail
		_, err := mapper.RESTMapping(deploymentGVK)

		// Assert 1: it fails as a missing kind
		require.Error(t, err)
		require.True(t, meta.IsNoMatchError(err))

		// Arrange 2: "install" the Deployment CRD in our fake cluster
		fakeDiscovery.Resources = append(fakeDiscovery.Resources, deploymentResource)
		// Force cache invalidation, as the ticker would in the real app
		mapper.refreshCachedDiscoveryClient()

		// Act 2: try again
		mapping, err := mapper.RESTMapping(deploymentGVK)

		// Assert 2: now it should succeed
		require.NoError(t, err)
		require.NotNil(t, mapping)
		assert.Equal(t, "deployments", mapping.Resource.Resource)
		assert.Equal(t, "apps", mapping.Resource.Group)
	})

	// CRD API groups rev versions out from under pinned callers: the agent pins
	// groupsnapshot.storage.k8s.io/v1beta1, but clusters running a newer
	// external-snapshotter serve only v1beta2. The mapper must fall back to the
	// served version instead of reporting the kind as an uninstalled CRD.
	t.Run("should fall back to the served version when the pinned one is gone", func(t *testing.T) {
		fakeDiscovery := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}
		fakeDiscovery.Resources = []*metav1.APIResourceList{
			{
				GroupVersion: "groupsnapshot.storage.k8s.io/v1beta2",
				APIResources: []metav1.APIResource{
					{Name: "volumegroupsnapshots", SingularName: "volumegroupsnapshot", Namespaced: true, Kind: "VolumeGroupSnapshot", Verbs: []string{"get", "list"}, Group: "groupsnapshot.storage.k8s.io", Version: "v1beta2"},
				},
			},
		}
		mapper := newTestMapper(t, fakeDiscovery)

		mapping, err := mapper.RESTMapping(schema.GroupVersionKind{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta1", Kind: "VolumeGroupSnapshot"})

		require.NoError(t, err)
		require.NotNil(t, mapping)
		assert.Equal(t, "v1beta2", mapping.GroupVersionKind.Version)
		assert.Equal(t, "volumegroupsnapshots", mapping.Resource.Resource)
	})

	// The fallback is memoized so a permanently-unserved pin doesn't invalidate
	// the discovery cache on every scan lookup, and the memo is dropped on
	// refresh so a newly-served exact version wins again within one cycle.
	t.Run("memoizes the fallback and forgets it on refresh", func(t *testing.T) {
		fakeDiscovery := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}
		v1beta2Only := []*metav1.APIResourceList{{
			GroupVersion: "groupsnapshot.storage.k8s.io/v1beta2",
			APIResources: []metav1.APIResource{
				{Name: "volumegroupsnapshots", SingularName: "volumegroupsnapshot", Namespaced: true, Kind: "VolumeGroupSnapshot", Verbs: []string{"get", "list"}, Group: "groupsnapshot.storage.k8s.io", Version: "v1beta2"},
			},
		}}
		fakeDiscovery.Resources = v1beta2Only
		mapper := newTestMapper(t, fakeDiscovery)
		pinned := schema.GroupVersionKind{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta1", Kind: "VolumeGroupSnapshot"}

		first, err := mapper.RESTMapping(pinned)
		require.NoError(t, err)
		require.Len(t, mapper.fallbackMappings, 1)

		// Second lookup is served from the memo (same mapping, no re-resolve).
		second, err := mapper.RESTMapping(pinned)
		require.NoError(t, err)
		assert.Same(t, first, second)

		// The cluster starts serving the pinned version; after the (periodic)
		// refresh the memo is gone and the exact version wins again.
		fakeDiscovery.Resources = append(v1beta2Only, &metav1.APIResourceList{
			GroupVersion: "groupsnapshot.storage.k8s.io/v1beta1",
			APIResources: []metav1.APIResource{
				{Name: "volumegroupsnapshots", SingularName: "volumegroupsnapshot", Namespaced: true, Kind: "VolumeGroupSnapshot", Verbs: []string{"get", "list"}, Group: "groupsnapshot.storage.k8s.io", Version: "v1beta1"},
			},
		})
		mapper.refreshCachedDiscoveryClient()
		require.Empty(t, mapper.fallbackMappings)
		refreshed, err := mapper.RESTMapping(pinned)
		require.NoError(t, err)
		assert.Equal(t, "v1beta1", refreshed.GroupVersionKind.Version)
	})

	// The periodic refresh must drop the REST mapper's delegate, not just
	// invalidate the discovery cache. DeferredDiscoveryRESTMapper only resets
	// itself when a lookup FAILS, so a lookup that SUCCEEDS against stale data
	// (a version the cluster has since retired) would keep resolving to a dead
	// GVR until the pod restarts — the apiserver answers 404, which is not a
	// NoMatchError, so even the version fallback never runs.
	t.Run("refresh re-resolves a version the cluster stopped serving", func(t *testing.T) {
		fakeDiscovery := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}
		vgs := func(version string) []*metav1.APIResourceList {
			return []*metav1.APIResourceList{{
				GroupVersion: "groupsnapshot.storage.k8s.io/" + version,
				APIResources: []metav1.APIResource{
					{Name: "volumegroupsnapshots", SingularName: "volumegroupsnapshot", Namespaced: true, Kind: "VolumeGroupSnapshot", Verbs: []string{"get", "list"}, Group: "groupsnapshot.storage.k8s.io", Version: version},
				},
			}}
		}
		fakeDiscovery.Resources = vgs("v1beta1")
		mapper := newTestMapper(t, fakeDiscovery)
		pinned := schema.GroupVersionKind{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta1", Kind: "VolumeGroupSnapshot"}

		first, err := mapper.RESTMapping(pinned)
		require.NoError(t, err)
		require.Equal(t, "v1beta1", first.GroupVersionKind.Version)

		// The cluster upgrades and retires v1beta1.
		fakeDiscovery.Resources = vgs("v1beta2")
		mapper.refreshCachedDiscoveryClient()

		after, err := mapper.RESTMapping(pinned)
		require.NoError(t, err)
		assert.Equal(t, "v1beta2", after.GroupVersionKind.Version,
			"a stale delegate would still resolve v1beta1 and every request would 404")
	})

	t.Run("a genuinely absent CRD still reports no match", func(t *testing.T) {
		fakeDiscovery := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}}
		fakeDiscovery.Resources = staleResources
		mapper := newTestMapper(t, fakeDiscovery)

		_, err := mapper.RESTMapping(schema.GroupVersionKind{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta1", Kind: "VolumeGroupSnapshot"})

		require.Error(t, err)
		require.True(t, meta.IsNoMatchError(err))
	})
}

// Retain compatibility for APIs predating structured resource query errors.
func TestCRDNotFoundErrorLegacyTextCompatibility(t *testing.T) {
	err := &CRDNotFoundError{
		GVK: schema.GroupVersionKind{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta1", Kind: "VolumeGroupSnapshot"},
		Err: assert.AnError,
	}
	assert.Contains(t, strings.ToLower(err.Error()), "crd for gvk")
}

func TestMapper_RESTMapping_RetryAfterInvalidate(t *testing.T) {
	calls := 0
	rm := &scriptedRESTMapper{mapping: func(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
		calls++
		if calls == 1 {
			return nil, &meta.NoKindMatchError{GroupKind: gk, SearchedVersions: versions}
		}
		return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "pods"}, Scope: meta.RESTScopeNamespace}, nil
	}}
	// The discovery cache serves Pods, so the delegate's miss is stale.
	m := servingMapper(t, rm, &metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}}})
	got, err := m.RESTMapping(schema.GroupVersionKind{Version: "v1", Kind: "Pod"})
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, 2, calls)
	assert.EqualValues(t, 1, rm.resets.Load(), "the miss reset discovery once before the retry")
}

// A panic in one refresh must not end the refresh loop: with the recover on
// the function instead of the tick body, the first panic silently stopped
// discovery refreshes for the whole life of the process while logging
// "recovered". Counting refreshes is the part that pins it — surviving the
// panic is not the same as surviving the loop.
func TestMapperRefreshPeriodicallySurvivesAPanickingRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Every discovery reset, which each refresh runs, panics.
		panicking := &scriptedRESTMapper{onReset: func() { panic("refresh boom") }}
		m := stubMapper(t, panicking, nil)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- m.RefreshPeriodically(ctx) }()
		time.Sleep(3*discoveryRefreshInterval + time.Millisecond)
		cancel()
		require.NoError(t, <-done, "the loop returns once its context ends")
		assert.EqualValues(t, 3, panicking.resets.Load(), "one refresh per interval, none at start, each surviving the last panic")
	})
}

// NewMapper starts no goroutine: the periodic refresh is a loop its owner
// runs (the agent's lifecycle), and RESTMapping works without it.
func TestNewMapperStartsNoGoroutine(t *testing.T) {
	m, err := NewMapper(&rest.Config{Host: "https://127.0.0.1:6443"}, nil)
	require.NoError(t, err)
	require.NotNil(t, m)
	buf := make([]byte, 1<<20)
	stacks := string(buf[:runtime.Stack(buf, true)])
	require.NotContains(t, stacks, "created by agent/internal/kube.NewMapper", "NewMapper left a goroutine running")
}

func TestNewMapper_NilLogger(t *testing.T) {
	ts := httptest.NewServer(discoveryHandler([]*metav1.APIResourceList{{
		GroupVersion: "v1",
		APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true}},
	}}))
	defer ts.Close()

	m, err := NewMapper(&rest.Config{Host: ts.URL}, nil)
	require.NoError(t, err)
	require.NotNil(t, m)
}

func TestNewMapper_InvalidConfig(t *testing.T) {
	_, err := NewMapper(&rest.Config{Host: "://bad"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.Error(t, err)
}

func TestMapper_RESTMapping_NonNoMatchError(t *testing.T) {
	m := stubMapper(t, &scriptedRESTMapper{mapping: func(schema.GroupKind, ...string) (*meta.RESTMapping, error) {
		return nil, errors.New("lookup failed")
	}}, nil)
	_, err := m.RESTMapping(schema.GroupVersionKind{Version: "v1", Kind: "Pod"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "error looking up mapping")
}

// A group whose discovery fetch FAILS must not be reported as a missing CRD:
// restmapper drops ErrGroupDiscoveryFailed and builds a mapper without the
// group, so the lookup looks exactly like an uninstalled CRD and the API turns
// that into "this cluster does not serve that API".
func TestMapper_RESTMapping_GroupDiscoveryFailureIsNotAMissingCRD(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api":
			_ = json.NewEncoder(w).Encode(metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1":
			_ = json.NewEncoder(w).Encode(metav1.APIResourceList{
				GroupVersion: "v1",
				APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true, Verbs: []string{"get", "list"}}},
			})
		case "/apis":
			_ = json.NewEncoder(w).Encode(metav1.APIGroupList{Groups: []metav1.APIGroup{{
				Name:             "snapshot.storage.k8s.io",
				Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "snapshot.storage.k8s.io/v1", Version: "v1"}},
				PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "snapshot.storage.k8s.io/v1", Version: "v1"},
			}}})
		default: // /apis/snapshot.storage.k8s.io/v1 — the apiserver is rolling
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer ts.Close()

	m, err := NewMapper(&rest.Config{Host: ts.URL}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)

	_, err = m.RESTMapping(schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshot"})

	require.Error(t, err)
	require.False(t, meta.IsNoMatchError(err), "a no-match becomes CRDNotFoundError, i.e. transient reported as absent")
	require.True(t, discovery.IsGroupDiscoveryFailedError(err))
}

func discoveryHandler(resources []*metav1.APIResourceList) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1", "/apis":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(metav1.APIVersions{Versions: []string{"v1"}})
		case "/api/v1/":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resources[0])
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

// scriptedRESTMapper is the REST mapper under a stubMapper: mapping answers
// RESTMapping, the only lookup the Mapper makes, and resets counts discovery
// resets, running onReset when set. The other meta.RESTMapper methods belong
// to the nil embedded interface and are never called.
type scriptedRESTMapper struct {
	meta.RESTMapper
	mapping func(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error)
	resets  atomic.Int32
	onReset func()
	// lastKind is the kind of the last mapping RESTMapping returned.
	lastKind atomic.Value
}

func (s *scriptedRESTMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	mapping, err := s.mapping(gk, versions...)
	if err == nil {
		s.lastKind.Store(mapping.GroupVersionKind.Kind)
	}
	return mapping, err
}

// KindFor answers the canonical kind of the mapping last returned, the
// spelling these scripted mappings carry.
func (s *scriptedRESTMapper) KindFor(resource schema.GroupVersionResource) (schema.GroupVersionKind, error) {
	kind, _ := s.lastKind.Load().(string)
	return schema.GroupVersionKind{Group: resource.Group, Version: resource.Version, Kind: kind}, nil
}

func (s *scriptedRESTMapper) Reset() {
	s.resets.Add(1)
	if s.onReset != nil {
		s.onReset()
	}
}
