package kube

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

// Mapper provides a way to map GVKs to GVRs using the Discovery API.
// It implements a cache and periodic refresh to avoid overloading the API server.
type Mapper struct {
	mapper                meta.ResettableRESTMapper
	mu                    sync.RWMutex
	cachedDiscoveryClient discovery.CachedDiscoveryInterface
	logger                *slog.Logger
	// fallbackMappings memoizes version-fallback results (pinned version not
	// served → the group's preferred version) so a permanently-unserved pin
	// (e.g. groupsnapshot v1beta1 on a v1beta2-only cluster) skips the
	// fallback lookup on every scan. Positive results only: genuine misses are
	// remembered by the ResourceManager (mappingMissTTL), which every
	// FreshMapping read and every CRD apply bypasses. Cleared by the PERIODIC
	// refresh, so staleness is bounded by that interval, and per kind by
	// ForgetFallbacks once the agent applies that kind's CRD. Guarded by mu.
	fallbackMappings map[schema.GroupVersionKind]*meta.RESTMapping
	// resetMu serializes discovery resets; lastReset is when the last one ran.
	// A lookup miss with evidence of a stale delegate (staleDelegate) resets
	// at most once per minMissResetInterval, and misses that arrive while a
	// reset runs wait for it and retry against its result.
	resetMu   sync.Mutex
	lastReset time.Time
	// now is the clock (tests); nil = time.Now.
	now func() time.Time
}

// minMissResetInterval bounds how often lookup misses rediscover the API. Only
// a miss with evidence of a stale or partial delegate resets (staleDelegate),
// and a group whose discovery keeps failing would otherwise rediscover the
// whole API on every lookup, blocking every RESTMapping caller each time. A
// CRD the agent applies itself is made visible at once by ForceReset.
const minMissResetInterval = 30 * time.Second

func (m *Mapper) clock() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}

// resetAfterMiss resets discovery for a lookup miss unless a reset ran within
// minMissResetInterval. A miss that waited for a concurrent reset finds it
// recent and retries against the fresh delegate instead of resetting again.
func (m *Mapper) resetAfterMiss() {
	m.resetMu.Lock()
	defer m.resetMu.Unlock()
	if !m.lastReset.IsZero() && m.clock().Sub(m.lastReset) < minMissResetInterval {
		return
	}
	m.resetMapper()
	m.lastReset = m.clock()
}

// ForceReset rediscovers the API now, whatever the rate limit: for a caller
// that knows discovery changed (CRDs it just applied, a CRD wait that needs a
// real observation).
func (m *Mapper) ForceReset() {
	m.resetMu.Lock()
	defer m.resetMu.Unlock()
	m.resetMapper()
	m.lastReset = m.clock()
}

// ForgetFallbacks drops the version fallbacks memoized for kinds, so a version
// their CRD now serves is looked up again instead of being routed to the
// version served before. The agent calls it for the kinds of the CRDs it has
// just applied. ForceReset keeps the memo: a CRD wait resets often, and
// clearing the whole memo there would cancel its purpose.
func (m *Mapper) ForgetFallbacks(kinds ...schema.GroupKind) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for gvk := range m.fallbackMappings {
		if slices.Contains(kinds, gvk.GroupKind()) {
			delete(m.fallbackMappings, gvk)
		}
	}
}

// NewMapper creates and initializes a new Mapper.
func NewMapper(config *rest.Config, logger *slog.Logger) (*Mapper, error) {
	if logger == nil {
		logger = slog.Default()
	}

	// NewDiscoveryClientForConfig (not ...AndClient): discovery's own
	// setDiscoveryDefaults installs a 32s request timeout when the config has
	// none. A hand-built rest.HTTPClientFor client TAKES PRECEDENCE over the
	// config's transport settings, so passing one made every discovery request
	// deadline-less — and an apiserver that accepts the connection but never
	// answers /apis hangs inside DeferredDiscoveryRESTMapper.getDelegate(), which
	// holds initMu for the whole call and blocks EVERY RESTMapping in the process
	// (full scan, watcher startup, command handlers, Ceph conn manager).
	dc, err := discovery.NewDiscoveryClientForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("error creating base discovery client for mapper: %w", err)
	}
	cachedDiscoveryClient := memory.NewMemCacheClient(dc)
	m := newMapper(restmapper.NewDeferredDiscoveryRESTMapper(cachedDiscoveryClient), cachedDiscoveryClient, logging.Component(logger, "mapper"))

	m.logger.Info("Kubernetes resource mapper initialized.")
	return m, nil
}

// newMapper builds a Mapper over mapper and the discovery cache it reads.
func newMapper(mapper meta.ResettableRESTMapper, dc discovery.CachedDiscoveryInterface, logger *slog.Logger) *Mapper {
	return &Mapper{
		mapper:                mapper,
		cachedDiscoveryClient: dc,
		logger:                logger,
		fallbackMappings:      map[schema.GroupVersionKind]*meta.RESTMapping{},
	}
}

func (m *Mapper) refreshCachedDiscoveryClient() {
	m.mu.Lock()
	// Fresh discovery may serve versions the memoized fallbacks were routing
	// around — drop them so the exact pins get another chance. Only the PERIODIC
	// refresh does this: a miss-driven refresh (a different, absent kind) used to
	// clear the memo too, which cancelled it out — one absent kind per scan sent
	// every memoized fallback back through the full invalidate-and-retry path.
	// Staleness stays bounded by the periodic refresh, exactly as documented on
	// the field.
	m.fallbackMappings = map[schema.GroupVersionKind]*meta.RESTMapping{}
	m.mu.Unlock()
	m.ForceReset()
}

// resetMapper drops the REST mapper's delegate and the discovery cache without
// touching the fallback memo.
func (m *Mapper) resetMapper() {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Invalidating the discovery cache alone is NOT enough: a
	// DeferredDiscoveryRESTMapper keeps the delegate it built from the old data —
	// getDelegate() returns it without consulting Fresh(), and only a FAILING
	// lookup triggers Reset(). So a lookup that succeeds against stale discovery
	// (a version the cluster no longer serves) keeps resolving to a dead GVR
	// forever; the apiserver answers 404, which is not a NoMatchError, so even the
	// version fallback in RESTMapping never runs. Reset() drops the delegate and
	// invalidates the cache in one go.
	m.logger.Info("Resetting Kubernetes REST mapper and discovery cache...")
	m.mapper.Reset()
	m.logger.Info("Kubernetes REST mapper reset.")
}

// discoveryRefreshInterval is how often RefreshPeriodically rediscovers the
// API; it also bounds how long a memoized version fallback is kept.
const discoveryRefreshInterval = 5 * time.Minute

// RefreshPeriodically rediscovers the API and drops the memoized version
// fallbacks every discoveryRefreshInterval until ctx ends. A refresh that
// panics is recovered and counted (kube/discovery_refresh), and the next one
// runs. The agent runs it as a lifecycle loop component; RESTMapping does not
// need it to run.
func (m *Mapper) RefreshPeriodically(ctx context.Context) error {
	background.Every(ctx, discoveryRefreshInterval, false, m.logger, "kube", "discovery_refresh", func(context.Context) {
		m.refreshCachedDiscoveryClient()
	})
	m.logger.Info("Stopping periodic refresh of discovery client cache.")
	return nil
}

// staleDelegate reports what the discovery cache the REST mapper's delegate
// was built from says about a kind the delegate does not map: stale is true
// when the cache serves gvk's kind at gvk's version, and groupErr is the
// discovery failure for gvk's group, if the cache has one. Either is evidence
// that the delegate is stale or partial, and only evidence rediscovers the
// API. A kind the cache does not serve is answered as absent without
// rediscovering: one optional CRD that is not installed (the groupsnapshot
// kinds on most clusters) used to rediscover the whole API every 30 s for the
// life of the agent. A CRD installed since is seen at the periodic refresh,
// or at once when ConfirmKindAbsent's direct read finds it (the full scan);
// one the agent applies, by ForceReset.
//
// The answer comes from memory, except that the cache refetches a group
// version whose last fetch failed transiently (a 5xx, a refused connection):
// that is how a group that failed while the delegate was built is seen to
// recover.
//
// The group failure matters on its own too: memCacheClient stores a failed
// GroupVersion as a cache ENTRY and still sets cacheValid, so Fresh() never
// reports staleness; restmapper.GetAPIGroupResources then drops
// ErrGroupDiscoveryFailed on the floor (upstream does not track those errors)
// and builds a mapper simply MISSING that group. The lookup comes back as a
// NoKindMatchError, ListResources wraps it in CRDNotFoundError, and the API
// reads that string as "this cluster does not serve that API" — so a rolling
// apiserver restart that 500s /apis/snapshot.storage.k8s.io/v1 for 30s would
// report an absent CRD on a cluster where it is installed and healthy
// (transient→absence, the forbidden pattern). RESTMapping reports groupErr
// instead of the miss.
func (m *Mapper) staleDelegate(gvk schema.GroupVersionKind) (stale bool, groupErr error) {
	m.mu.RLock()
	dc := m.cachedDiscoveryClient
	m.mu.RUnlock()
	_, lists, err := dc.ServerGroupsAndResources()
	var failed *discovery.ErrGroupDiscoveryFailed
	if errors.As(err, &failed) {
		for gv := range failed.Groups {
			if gv.Group == gvk.Group {
				groupErr = err
				break
			}
		}
	}
	groupVersion := gvk.GroupVersion().String()
	for _, list := range lists {
		if list == nil || list.GroupVersion != groupVersion {
			continue
		}
		for _, r := range list.APIResources {
			// A subresource ("pods/status") carries its parent's kind.
			if r.Kind == gvk.Kind && !strings.Contains(r.Name, "/") {
				return true, groupErr
			}
		}
	}
	return false, groupErr
}

// RESTMapping finds the mapping for a given GVK. The returned
// GroupVersionKind always carries the resource's canonical kind: client-go's
// mapper answers a lowercase kind ("cephcluster") with the spelling that was
// asked for, which would make a canonical-kind comparison always pass. A
// resource whose canonical kind cannot be read is refused (fail closed).
func (m *Mapper) RESTMapping(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
	mapping, err := m.restMapping(gvk)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	currentMapper := m.mapper
	m.mu.RUnlock()
	canonical, err := currentMapper.KindFor(mapping.Resource)
	if err != nil {
		return nil, fmt.Errorf("error reading the canonical kind of %s: %w", mapping.Resource.String(), err)
	}
	if canonical.Kind == mapping.GroupVersionKind.Kind {
		return mapping, nil
	}
	fixed := *mapping
	fixed.GroupVersionKind.Kind = canonical.Kind
	return &fixed, nil
}

func (m *Mapper) restMapping(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
	m.mu.RLock()
	currentMapper := m.mapper
	cachedFallback := m.fallbackMappings[gvk]
	m.mu.RUnlock()

	if cachedFallback != nil {
		return cachedFallback, nil
	}

	mapping, err := currentMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err == nil {
		return mapping, nil
	}
	if !meta.IsNoMatchError(err) {
		return nil, fmt.Errorf("error looking up mapping for GVK %s: %w", gvk.String(), err)
	}
	// A miss is normal for an optional CRD that is not installed, and only the
	// caller knows whether it expected the kind (watchers and the scan log the
	// absence at their own level): Debug here.
	stale, groupErr := m.staleDelegate(gvk)
	if stale || groupErr != nil {
		m.logger.Debug("No match found for GVK that discovery serves or failed to list; rediscovering (rate-limited) and retrying once.", "gvk", gvk.String())
		m.resetAfterMiss()
		mapping, err = currentMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		if err == nil {
			m.logger.Info("Successfully mapped GVK after discovery cache invalidation.", "gvk", gvk.String())
			return mapping, nil
		}
		if !meta.IsNoMatchError(err) {
			return nil, fmt.Errorf("error looking up mapping for GVK %s: %w", gvk.String(), err)
		}
		_, groupErr = m.staleDelegate(gvk)
	}
	// The requested version is not served, but the GroupKind may be served at
	// another version — CRD API groups rev versions out from under pinned
	// callers (groupsnapshot.storage.k8s.io shipped as v1beta1 and v1beta2).
	// Fall back to the cluster's preferred served version so the kind stays
	// reachable instead of reading as an uninstalled CRD. A genuinely absent
	// CRD fails this too and keeps the original no-match error.
	if fallback, ferr := currentMapper.RESTMapping(gvk.GroupKind()); ferr == nil {
		m.logger.Info("Requested GVK version not served; using the cluster's preferred version.",
			"gvk", gvk.String(), "served", fallback.GroupVersionKind.String())
		m.mu.Lock()
		m.fallbackMappings[gvk] = fallback
		m.mu.Unlock()
		return fallback, nil
	}
	// Last check before the caller reads this as "the CRD is not installed":
	// discovery itself may simply have failed for this group.
	if groupErr != nil {
		m.logger.Warn("Discovery failed for the GVK's API group; reporting the discovery failure, not a missing CRD.",
			"gvk", gvk.String(), "error", groupErr)
		return nil, groupErr
	}
	m.logger.Debug("No match found for GVK; discovery does not serve it.", "gvk", gvk.String(), "error", err)
	return nil, err
}
