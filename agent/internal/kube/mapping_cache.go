package kube

import (
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// mappingMissTTL is how long a "no such kind" answer is reused. Absent CRDs are
// asked for constantly — each of ~10 watchers retries its kind, and every scan
// lists every optional kind — and each miss that reaches the Mapper reads its
// discovery cache for evidence of a stale delegate (Mapper.staleDelegate),
// logs, and tries the version fallback. The Mapper rediscovers the API only on
// that evidence, so a CRD installed by someone else is seen at the Mapper's
// periodic refresh, or when ConfirmKindAbsent's direct read finds it (which
// also drops this memo for the kind). A CRD the agent applies itself is
// visible at once: applyManifestDocuments forgets every remembered miss after
// its CRDs are applied, and a FreshMapping read skips the memo.
const mappingMissTTL = 30 * time.Second

type mappingMiss struct {
	err   error
	until time.Time
}

// mappingMissCache remembers no-match mapping errors per GVK. Hits are never
// cached here (the Mapper owns positive caching), nor are other errors (a
// failed discovery for a group must be retried, never read as an absence).
type mappingMissCache struct {
	mu     sync.Mutex
	misses map[schema.GroupVersionKind]mappingMiss
}

// mapping resolves gvk through the REST mapper, answering a recent no-match
// from memory.
func (rm *ResourceManager) mapping(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
	now := rm.clock()
	rm.missCache.mu.Lock()
	if miss, ok := rm.missCache.misses[gvk]; ok {
		if now.Before(miss.until) {
			rm.missCache.mu.Unlock()
			return nil, miss.err
		}
		delete(rm.missCache.misses, gvk)
	}
	rm.missCache.mu.Unlock()

	mapping, err := rm.restMapper(gvk)
	if err != nil && meta.IsNoMatchError(err) {
		rm.missCache.mu.Lock()
		if rm.missCache.misses == nil {
			rm.missCache.misses = map[schema.GroupVersionKind]mappingMiss{}
		}
		rm.missCache.misses[gvk] = mappingMiss{err: err, until: now.Add(mappingMissTTL)}
		rm.missCache.mu.Unlock()
	}
	return mapping, err
}

// forgetMappingMisses drops every remembered miss, so kinds whose CRD was just
// installed resolve on their next lookup.
func (rm *ResourceManager) forgetMappingMisses() {
	rm.missCache.mu.Lock()
	rm.missCache.misses = nil
	rm.missCache.mu.Unlock()
}

// forgetMappingMiss drops the remembered miss for one kind.
func (rm *ResourceManager) forgetMappingMiss(gvk schema.GroupVersionKind) {
	rm.missCache.mu.Lock()
	delete(rm.missCache.misses, gvk)
	rm.missCache.mu.Unlock()
}

func (rm *ResourceManager) clock() time.Time {
	if rm.now != nil {
		return rm.now()
	}
	return time.Now()
}
