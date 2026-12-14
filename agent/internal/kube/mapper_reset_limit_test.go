package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

// missingKinds never knows any kind; it counts discovery resets.
func missingKinds() *scriptedRESTMapper {
	return &scriptedRESTMapper{mapping: func(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
		return nil, &meta.NoKindMatchError{GroupKind: gk, SearchedVersions: versions}
	}}
}

// servingMapper is a stubMapper whose discovery cache serves resources: a
// scripted REST mapper that misses one of them stands for a stale or partial
// delegate.
func servingMapper(t *testing.T, mapper meta.ResettableRESTMapper, resources ...*metav1.APIResourceList) *Mapper {
	t.Helper()
	m := newMapper(mapper, memory.NewMemCacheClient(&fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{Resources: resources}}), slog.New(slog.NewTextHandler(io.Discard, nil)))
	return m
}

func snapshotResources() *metav1.APIResourceList {
	list := &metav1.APIResourceList{GroupVersion: "snapshot.storage.k8s.io/v1"}
	for _, kind := range []string{"VolumeSnapshot", "VolumeSnapshotClass", "VolumeSnapshotContent"} {
		plural := strings.ToLower(kind) + "s"
		list.APIResources = append(list.APIResources, metav1.APIResource{Name: plural, SingularName: strings.ToLower(kind), Kind: kind, Verbs: []string{"get", "list"}})
	}
	return list
}

// A miss rediscovers the API only on evidence that the REST mapper's delegate
// is stale or partial: the discovery cache it was built from serves the kind,
// or discovery failed for the kind's group. Such resets still run at most once
// per window, concurrent misses share one, and an explicit ForceReset (CRDs
// just applied) is never limited. A kind the cache does not serve never resets.
func TestMapper_EvidenceResetsAreRateLimited(t *testing.T) {
	gvk := func(kind string) schema.GroupVersionKind {
		return schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: kind}
	}

	t.Run("a kind discovery does not serve never resets", func(t *testing.T) {
		fake := missingKinds()
		m := stubMapper(t, fake, nil)
		for range 3 {
			for _, kind := range []string{"VolumeSnapshot", "VolumeSnapshotClass", "VolumeSnapshotContent"} {
				_, err := m.RESTMapping(gvk(kind))
				require.True(t, meta.IsNoMatchError(err), "a miss stays a miss")
			}
		}
		assert.Zero(t, fake.resets.Load())
	})

	fake := missingKinds()
	now := time.Unix(1_000, 0)
	var clockMu sync.Mutex
	m := servingMapper(t, fake, snapshotResources())
	m.now = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	for _, kind := range []string{"VolumeSnapshot", "VolumeSnapshotClass", "VolumeSnapshotContent", "VolumeSnapshot"} {
		_, err := m.RESTMapping(gvk(kind))
		require.True(t, meta.IsNoMatchError(err), "a miss stays a miss")
	}
	assert.EqualValues(t, 1, fake.resets.Load(), "misses within the window share one reset")

	advance(minMissResetInterval - time.Second)
	_, _ = m.RESTMapping(gvk("VolumeSnapshot"))
	assert.EqualValues(t, 1, fake.resets.Load())

	advance(2 * time.Second)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = m.RESTMapping(gvk("VolumeSnapshot"))
		}()
	}
	wg.Wait()
	assert.EqualValues(t, 2, fake.resets.Load(), "concurrent misses after the window share one reset")

	m.ForceReset()
	assert.EqualValues(t, 3, fake.resets.Load(), "a forced reset is not rate-limited")
	_, _ = m.RESTMapping(gvk("VolumeSnapshot"))
	assert.EqualValues(t, 3, fake.resets.Load(), "a forced reset opens a new window")
}

// Most clusters lack some CRD the agent scans or watches: the groupsnapshot
// kinds (beta upstream), often the snapshot CRDs, and ceph-csi kinds an older
// operator does not serve. Watchers retry those kinds every minute and every
// scan looks them up, and each miss used to rediscover the whole API once per
// 30 s window, about 120 times an hour, with every other lookup blocked behind
// the rebuild. Ten minutes of such lookups now rediscover only on the
// periodic refresh: once to build the mapper, once after the 5-minute refresh.
func TestAbsentOptionalCRDLookupsDoNotResetDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resource := func(group, version, kind string) metav1.APIResource {
			lower := strings.ToLower(kind)
			return metav1.APIResource{Name: lower + "s", SingularName: lower, Namespaced: true, Kind: kind, Group: group, Version: version, Verbs: []string{"get", "list", "watch"}}
		}
		disc := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{Resources: []*metav1.APIResourceList{
			{GroupVersion: "v1", APIResources: []metav1.APIResource{resource("", "v1", "Pod")}},
			{GroupVersion: "ceph.rook.io/v1", APIResources: []metav1.APIResource{resource("ceph.rook.io", "v1", "CephCluster")}},
			{GroupVersion: "csi.ceph.io/v1", APIResources: []metav1.APIResource{resource("csi.ceph.io", "v1", "Driver")}},
		}}}
		cached := memory.NewMemCacheClient(disc)
		m := newMapper(restmapper.NewDeferredDiscoveryRESTMapper(cached), cached, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ctx, cancel := context.WithCancel(t.Context())
		refreshDone := make(chan struct{})
		go func() {
			defer close(refreshDone)
			_ = m.RefreshPeriodically(ctx)
		}()

		absent := []schema.GroupVersionKind{
			{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta2", Kind: "VolumeGroupSnapshot"},
			{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta2", Kind: "VolumeGroupSnapshotClass"},
			{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta2", Kind: "VolumeGroupSnapshotContent"},
			{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshot"},
			{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotClass"},
			{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotContent"},
			// A kind of a served group that this cluster's operator lacks.
			{Group: "csi.ceph.io", Version: "v1", Kind: "ClientProfile"},
		}
		served := []schema.GroupVersionKind{
			{Version: "v1", Kind: "Pod"},
			{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"},
			{Group: "csi.ceph.io", Version: "v1", Kind: "Driver"},
		}
		start := time.Now()
		for time.Since(start) < 9*time.Minute+30*time.Second {
			for _, gvk := range absent {
				_, err := m.RESTMapping(gvk)
				require.Truef(t, meta.IsNoMatchError(err), "%s stays absent: %v", gvk, err)
			}
			for _, gvk := range served {
				_, err := m.RESTMapping(gvk)
				require.NoErrorf(t, err, "%s", gvk)
			}
			time.Sleep(10 * time.Second)
		}
		cancel()
		<-refreshDone

		var discoveries int
		for _, action := range disc.Actions() {
			if action.GetVerb() == "get" && action.GetResource().Resource == "group" {
				discoveries++
			}
		}
		assert.Equal(t, 2, discoveries, "the API is rediscovered only to build the mapper and after the periodic refresh")
	})
}

// A delegate built while discovery failed for a group lacks that group. Once
// the group is served again the delegate is stale against its own discovery
// cache, which is evidence enough: the next lookup past the rate limit
// rediscovers and resolves the kind instead of reporting it absent.
func TestMapperRecoversAGroupWhoseDiscoveryFailed(t *testing.T) {
	var failing atomic.Bool
	failing.Store(true)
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
		case "/apis/snapshot.storage.k8s.io/v1":
			if failing.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(snapshotResources())
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	dc, err := discovery.NewDiscoveryClientForConfig(&rest.Config{Host: ts.URL})
	require.NoError(t, err)
	cached := memory.NewMemCacheClient(dc)
	m := newMapper(restmapper.NewDeferredDiscoveryRESTMapper(cached), cached, slog.New(slog.NewTextHandler(io.Discard, nil)))
	now := time.Unix(1_000, 0)
	m.now = func() time.Time { return now }
	volumeSnapshot := schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshot"}

	_, err = m.RESTMapping(volumeSnapshot)
	require.True(t, discovery.IsGroupDiscoveryFailedError(err), "a failing group is a discovery failure, not an absence: %v", err)

	failing.Store(false)
	now = now.Add(minMissResetInterval)
	mapping, err := m.RESTMapping(volumeSnapshot)
	require.NoError(t, err)
	assert.Equal(t, "volumesnapshots", mapping.Resource.Resource)
}

// An optional CRD that is not installed (the groupsnapshot kinds on most
// clusters) is a normal miss: the Mapper cannot tell it from a real problem,
// and its callers already log it at their own level (Info in the watchers,
// Info once the scan confirms the absence). It used to log every uncached miss
// at Warn and again at Error, about two lines a minute per absent kind for the
// life of the pod, which defeats alerting on agent Error lines. The miss now
// logs at Debug, and it no longer rediscovers the API.
func TestNoMatchIsLoggedAtDebug(t *testing.T) {
	var buf bytes.Buffer
	m := stubMapper(t, missingKinds(), slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))

	_, err := m.RESTMapping(schema.GroupVersionKind{Group: "groupsnapshot.storage.k8s.io", Version: "v1beta2", Kind: "VolumeGroupSnapshot"})

	require.True(t, meta.IsNoMatchError(err), "the miss is still returned to the caller")
	out := buf.String()
	assert.NotContains(t, out, "level=WARN")
	assert.NotContains(t, out, "level=ERROR")
	var misses int
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if strings.Contains(line, "VolumeGroupSnapshot") {
			misses++
			assert.Contains(t, line, "level=DEBUG", "the miss is logged at Debug")
		}
	}
	assert.Positive(t, misses, "the miss is still logged, at Debug")
}
