package kube

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Every mapping miss makes the Mapper reset its discovery cache and rediscover
// the whole API, blocking every other RESTMapping caller meanwhile. Absent CRDs
// are looked up constantly (each watcher retries, every scan lists them), so a
// miss is remembered for mappingMissTTL and answered from memory.
func TestMappingMissIsCachedForTTL(t *testing.T) {
	var calls atomic.Int32
	absent := schema.GroupVersionKind{Group: "absent.example.com", Version: "v1", Kind: "Gadget"}
	rm, _ := newTestResourceManager(t, func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		calls.Add(1)
		return nil, &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
	})
	now := time.Unix(1_700_000_000, 0)
	rm.now = func() time.Time { return now }

	for i := 0; i < 10; i++ {
		_, err := rm.ListResources(context.Background(), absent, ListOptions{})
		var crdErr *CRDNotFoundError
		require.ErrorAs(t, err, &crdErr, "a cached miss still reads as an absent kind")
	}
	assert.EqualValues(t, 1, calls.Load(), "repeated misses within the TTL must not reach the mapper")

	now = now.Add(mappingMissTTL + time.Second)
	_, _ = rm.ListResources(context.Background(), absent, ListOptions{})
	assert.EqualValues(t, 2, calls.Load(), "an expired miss is looked up again")
}

// Only "no such kind" is remembered. A transient mapping failure (discovery for
// the group failed) must be retried on the next call, and a hit is never
// cached here: the Mapper owns positive caching.
func TestMappingMissCacheKeepsOnlyNoMatch(t *testing.T) {
	var calls atomic.Int32
	rm, _ := newTestResourceManager(t, func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		calls.Add(1)
		if gvk.Kind == "Flaky" {
			return nil, errors.New("discovery failed for group")
		}
		return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, Scope: meta.RESTScopeNamespace}, nil
	})
	for i := 0; i < 3; i++ {
		_, _ = rm.ListResources(context.Background(), schema.GroupVersionKind{Version: "v1", Kind: "Flaky"}, ListOptions{})
	}
	assert.EqualValues(t, 3, calls.Load())
	for i := 0; i < 3; i++ {
		_, err := rm.ListResources(context.Background(), schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}, ListOptions{})
		require.NoError(t, err)
	}
	assert.EqualValues(t, 6, calls.Load())
}

// A caller polling for a CRD to appear asks with FreshMapping: every attempt
// reaches discovery, so a remembered miss can never stand in for an
// observation (the Ceph connection manager's CRD wait counts attempts).
func TestFreshMappingBypassesTheMissCache(t *testing.T) {
	var calls atomic.Int32
	absent := schema.GroupVersionKind{Group: "absent.example.com", Version: "v1", Kind: "Gadget"}
	rm, _ := newTestResourceManager(t, func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		calls.Add(1)
		return nil, &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
	})
	now := time.Unix(1_700_000_000, 0)
	rm.now = func() time.Time { return now }
	var resets atomic.Int32
	rm.SetDiscoveryReset(func() { resets.Add(1) })

	for i := 0; i < 5; i++ {
		_, err := rm.ListResources(context.Background(), absent, ListOptions{FreshMapping: true})
		var crdErr *CRDNotFoundError
		require.ErrorAs(t, err, &crdErr)
	}
	assert.EqualValues(t, 5, calls.Load(), "every fresh lookup must reach the mapper")
	assert.EqualValues(t, 5, resets.Load(), "every fresh lookup rediscovers past the Mapper's miss rate limit")
}
