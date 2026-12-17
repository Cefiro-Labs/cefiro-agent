package ceph

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

const rookCephAPIGroup = "ceph.rook.io"

// errCRDPermanentlyAbsent is returned by waitForCephCRD when the CRD is
// consistently not found after the maximum number of attempts, indicating
// that Rook/Ceph is not installed on this cluster.
var errCRDPermanentlyAbsent = errors.New("CephCluster CRD not present on this cluster")

// CephConnManagerOption allows optional configuration such as metrics
type CephConnManagerOption func(*CephConnManager)

// WithCephMetricsCollector wires the agent's metrics collector: parse errors
// of the connection material, its updates and the active watchers. Without
// one the manager records nothing.
func WithCephMetricsCollector(mc *metrics.Collector) CephConnManagerOption {
	return func(m *CephConnManager) { m.mc = mc }
}

// CephConnManager watches Rook/Ceph resources (CephCluster, rook-ceph-mon Secret,
// rook-ceph-mon-endpoints ConfigMap, and the Ceph daemon Pods, whose changes
// nudge a re-collect) and maintains per-namespace connection info.
// It is the material source of the AdminExecutor and the state collector,
// and the bus of the re-collect nudges; the collector owns the cached
// connections.
type CephConnManager struct {
	dependencies *managerDependencies
	logger       *slog.Logger
	rm           kube.ResourceObserver
	mu           sync.RWMutex
	started      bool
	// shutdown is set by Stop and never cleared: it fences watcher admission
	// and notifications, and refuses a later Start (the manager is
	// single-use).
	shutdown bool
	// run owns the manager's one run: the bootstrap, then the wait for every
	// watcher goroutine (wg). A Stop whose context expires first returns
	// early; a repeated Stop joins the same run.
	run background.Runner
	// runCtx is the run's context, from which each namespace's watchers
	// derive theirs. Set by the run under mu; nil before it.
	runCtx context.Context
	wg     sync.WaitGroup

	// namespace -> info
	conns map[string]*CephConnInfo
	// namespace -> control of watcher goroutine
	nsWatchers map[string]*nsWatch
	// Track CephCluster presence per namespace as a SET of cluster identities
	// (UID, falling back to name). A raw dynamic watch replays ADDED for every
	// existing CephCluster on each (re)connect, so a plain counter would only ever
	// climb and the teardown on the last Deleted would never fire. A set makes the
	// replays idempotent. ns -> set of cluster keys.
	nsCephClusters map[string]map[string]struct{}

	// pendingUpdates are the namespaces nudged for a re-collect that the
	// collector has not taken yet (takeUpdates); updateSignal (capacity 1)
	// wakes it, one pending signal for any number of nudges. A nudge for a
	// namespace already pending coalesces into it. Guarded by updateMu, which
	// notifyUpdate takes with or without m.mu held: m.mu is never taken under
	// it.
	updateMu       sync.Mutex
	pendingUpdates map[string]struct{}
	updateSignal   chan struct{}

	// namespace -> pending debounce timer coalescing pod-event nudges
	podNudges            map[string]*namespaceNudge
	podNudgeDelay        time.Duration
	pendingNotifications map[*time.Timer]context.Context

	// optional metrics collector
	mc *metrics.Collector
}

type nsWatch struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func NewCephConnManager(rm kube.ResourceObserver, logger *slog.Logger, opts ...CephConnManagerOption) *CephConnManager {
	if logger == nil {
		logger = slog.Default()
	}
	baseLogger := logging.Component(logger, "ceph_conn_manager")
	m := &CephConnManager{
		dependencies:   newManagerDependencies(),
		logger:         baseLogger,
		rm:             rm,
		conns:          make(map[string]*CephConnInfo),
		nsWatchers:     make(map[string]*nsWatch),
		nsCephClusters: make(map[string]map[string]struct{}),
		pendingUpdates: make(map[string]struct{}),
		updateSignal:   make(chan struct{}, 1),
		podNudges:      make(map[string]*namespaceNudge),
		podNudgeDelay:  2 * time.Second,
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// errStopped refuses a Start after Stop. The Ceph services are single-use:
// the agent's Ceph component group starts them once and stops them only in
// the ordered shutdown; a restart goes through process exit.
var errStopped = errors.New("ceph service stopped; it cannot be restarted")

// Name is the manager's name as a component of the agent's Ceph group.
func (m *CephConnManager) Name() string { return "ceph_conn_manager" }

// Start starts the manager once. A repeated Start while it runs is a no-op;
// a Start after Stop returns errStopped.
func (m *CephConnManager) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shutdown {
		return errStopped
	}
	if m.started {
		return nil
	}
	m.logger.Info("starting CephConnManager")
	if err := m.run.Start(ctx, m.runOnce); err != nil {
		return err
	}
	m.started = true
	return nil
}

// runOnce is the manager's run. Every watcher goroutine is admitted with
// wg.Add before the final Wait (by the bootstrap) or from inside a live
// watcher, so the Wait cannot race an Add from zero.
func (m *CephConnManager) runOnce(ctx context.Context) error {
	m.mu.Lock()
	m.runCtx = ctx
	m.mu.Unlock()
	// Gate startup until the CephCluster CRD is present in the apiserver discovery.
	m.bootstrap(ctx)
	<-ctx.Done()
	m.wg.Wait()
	return nil
}

// bootstrap waits until the CephCluster CRD is discoverable, then starts the
// global CephCluster watch. Its re-list prunes and its replay of ADDED adds
// every existing CephCluster's namespace, at start as on each reconnect, so
// bootstrap seeds nothing itself.
func (m *CephConnManager) bootstrap(ctx context.Context) {
	gvk := cephClusterGVK

	m.logger.Debug("waiting for CephCluster CRD to become available")
	for {
		err := m.waitForCephCRD(ctx, gvk)
		if err == nil {
			break
		}
		if !errors.Is(err, errCRDPermanentlyAbsent) {
			m.logger.Info("bootstrap aborted while waiting for CephCluster CRD", "error", err)
			return
		}
		// Rook may well be installed LATER — from Cefiro's own operator install
		// wizard, minutes after the agent came up. Giving up here left the agent
		// blind to Ceph for the life of the pod, and agents cannot redeploy
		// themselves. Recheck on a slow cadence; only cancellation ends this.
		m.logger.Info("Rook/Ceph CRDs not installed on this cluster; will re-check",
			"recheck_in", crdRecheckInterval)
		m.sleepOrExit(ctx, crdRecheckInterval)
		if ctx.Err() != nil {
			return
		}
	}
	m.logger.Info("CephCluster CRD detected; starting the global CephCluster watcher")
	m.mu.Lock()
	if !m.shutdown {
		m.wg.Add(1)
		m.mu.Unlock()
		go m.watchCephClusters(ctx)
	} else {
		m.mu.Unlock()
	}
}

// maxCRDWaitAttempts is how many consecutive CRDNotFoundErrors waitForCephCRD
// takes before it reports the CRD permanently absent.
const maxCRDWaitAttempts = 5

// crdRecheckInterval paces bootstrap's re-check after the CephCluster CRD looked
// permanently absent, so a Rook installed later is still picked up.
// ponytail: fixed 5m poll; a CRD watch would be tighter but needs extra RBAC.
const crdRecheckInterval = 5 * time.Minute

// waitForCephCRD polls the apiserver until the CephCluster CRD is
// discoverable or ctx ends, backing off between attempts. After
// maxCRDWaitAttempts consecutive CRDNotFoundErrors it returns
// errCRDPermanentlyAbsent so the caller can skip Ceph entirely.
func (m *CephConnManager) waitForCephCRD(ctx context.Context, gvk schema.GroupVersionKind) error {
	policy := m.reconnectBackoff()
	backoff := policy.First()
	attempt := 0

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		// FreshMapping: each attempt must be a real discovery observation. A
		// remembered miss would let the 30s mapping cache answer several
		// attempts and declare Rook absent after one or two real checks.
		_, err := m.rm.ListResources(attemptCtx, gvk, kube.ListOptions{Namespace: "", FreshMapping: true})
		cancel()
		if err == nil {
			return nil
		}

		// Only a CRDNotFound is evidence that Rook is absent. A transient failure
		// (apiserver blip, timeout, RBAC hiccup) says nothing either way, so it
		// resets the streak — counting it let a handful of blips during startup
		// push a later, single CRDNotFound over the threshold and park the manager
		// idle for the life of the pod on a cluster that DOES run Rook.
		var crdErr *kube.CRDNotFoundError
		if !errors.As(err, &crdErr) {
			attempt = 0
		} else if attempt++; attempt >= maxCRDWaitAttempts {
			m.logger.Info("CephCluster CRD not found after max attempts; Rook/Ceph is likely not installed on this cluster",
				"attempts", attempt)
			return errCRDPermanentlyAbsent
		}

		m.logger.Debug("CephCluster CRD not available yet; retrying", "backoff", backoff, "attempt", attempt)
		m.backoffWait(ctx, backoff)
		backoff = policy.Next(backoff)
	}
}

// Stop cancels the run and waits, within ctx, for its goroutines. A repeated
// Stop joins the same run; a Stop before Start returns nil. Either way the
// manager cannot start again.
func (m *CephConnManager) Stop(ctx context.Context) error {
	m.mu.Lock()
	first := !m.shutdown
	m.shutdown = true
	m.stopNotificationsLocked()
	started, active := m.started, len(m.nsWatchers)
	m.mu.Unlock()
	if !started {
		return nil
	}
	if first {
		m.logger.Info("stopping CephConnManager", "active_namespaces", active)
	}
	if err := m.run.Stop(ctx); err != nil {
		m.logger.Warn("CephConnManager stop timed out", "error", err)
		return err
	}
	m.logger.Info("CephConnManager stopped successfully")
	return nil
}

// msgCephClusterCRDRemoved is logged, once, when the CephCluster CRD turns out
// to be removed while the manager runs.
const msgCephClusterCRDRemoved = "CephCluster CRD removed; dropped every Ceph namespace, will re-check"

func (m *CephConnManager) watchCephClusters(ctx context.Context) {
	defer m.wg.Done()
	crdRemoved := false
	m.watchLoop(ctx, watchSession{
		kind: cephClusterGVK.Kind,
		open: func(ctx context.Context) (watch.Interface, error) {
			watcher, err := m.rm.WatchResources(ctx, cephClusterGVK, kube.ListOptions{Namespace: ""})
			if err == nil {
				crdRemoved = false
			}
			return watcher, err
		},
		consume: m.consumeCephClusterWatch,
		openFailed: func(ctx context.Context, err error) bool {
			if !m.cephClusterCRDRemoved(ctx, cephClusterGVK, err) {
				return false
			}
			// Rook's CRDs were uninstalled: no CephCluster can exist, so no
			// namespace keeps its watchers, presence or connection material
			// (the collector and checker stopped dialing dead mons only after a
			// prune that never came). Re-check on bootstrap's slow cadence; a
			// Rook installed again is picked up by the next watch.
			if !crdRemoved {
				crdRemoved = true
				m.logger.Info(msgCephClusterCRDRemoved, "recheck_in", crdRecheckInterval)
			} else {
				m.logger.Debug("CephCluster CRD still absent; will re-check", "recheck_in", crdRecheckInterval)
			}
			m.keepNamespaces(nil)
			m.sleepOrExit(ctx, crdRecheckInterval)
			return true
		},
	})
}

// watchSession is a watch the manager keeps open: open starts a session and
// consume reads it until it ends. openFailed, when set, may take a failed open
// over and report that it did (the CephCluster watch's CRD removal); any
// other failure waits the backoff.
type watchSession struct {
	kind       string
	namespace  string // "" for a cluster-wide watch
	open       func(context.Context) (watch.Interface, error)
	consume    func(context.Context, watch.Interface)
	openFailed func(context.Context, error) bool
}

// watchLoop keeps one watch open until ctx ends. A failed open, or a session
// that ended sooner than the first backoff step (the apiserver rejecting or
// closing it at once), waits the jittered backoff, which doubles from 2 s up
// to 60 s. A longer session, which the apiserver closed on its own timeout
// (minutes to an hour, routinely), reconnects at once and resets it: growing
// the backoff on those made every reconnect pay a 60 s blind window within
// hours.
func (m *CephConnManager) watchLoop(ctx context.Context, s watchSession) {
	policy := m.reconnectBackoff()
	backoff := policy.First()
	for ctx.Err() == nil {
		watcher, err := s.open(ctx)
		if err != nil {
			if s.openFailed != nil && s.openFailed(ctx, err) {
				backoff = policy.First()
				continue
			}
			m.logger.Warn("failed to start "+s.kind+" watch; retrying", "namespace", s.namespace, "backoff", backoff, "error", err)
			m.backoffWait(ctx, backoff)
			backoff = policy.Next(backoff)
			continue
		}
		started := time.Now()
		s.consume(ctx, watcher)
		watcher.Stop()
		session := time.Since(started)
		switch {
		case ctx.Err() != nil:
			return
		case session < policy.First():
			m.logger.Warn(s.kind+" watch ended quickly; restarting after backoff", "namespace", s.namespace, "backoff", backoff)
			m.backoffWait(ctx, backoff)
			backoff = policy.Next(backoff)
		default:
			m.logger.Debug(s.kind+" watch session ended; reconnecting", "namespace", s.namespace, "session", session.String())
			backoff = policy.First()
		}
	}
}

// cephClusterCRDRemoved reports whether a failed CephCluster watch means its
// CRD is gone: the kind is unknown to discovery (CRDNotFoundError) and
// kube.ConfirmAbsent confirms the CRD absent. Discovery alone can briefly miss
// the group during an HA apiserver restart, so an unconfirmed miss stays a
// transient watch error and the namespaces are kept.
func (m *CephConnManager) cephClusterCRDRemoved(ctx context.Context, gvk schema.GroupVersionKind, err error) bool {
	var crdErr *kube.CRDNotFoundError
	if !errors.As(err, &crdErr) {
		return false
	}
	if cerr := kube.ConfirmAbsent(ctx, m.rm, gvk); cerr != nil {
		m.logger.Debug("CephCluster unknown to discovery but its CRD is not confirmed absent", "error", cerr)
		return false
	}
	return true
}

func (m *CephConnManager) consumeCephClusterWatch(ctx context.Context, watcher watch.Interface) {
	m.logger.Info("watching CephCluster resources across all namespaces")
	m.pruneNamespaces(ctx)
	m.consumeWatch(ctx, "", cephClusterGVK.Kind, "", watcher, func(t watch.EventType, object *unstructured.Unstructured) {
		m.handleCephClusterEvent(ctx, t, object)
	})
}

func (m *CephConnManager) handleCephClusterEvent(ctx context.Context, eventType watch.EventType, object *unstructured.Unstructured) {
	namespace := object.GetNamespace()
	m.logger.Debug("received CephCluster event", "type", eventType, "namespace", namespace)
	// watch.Modified carries no connection material: metadata.name is
	// immutable and ADDED (replayed on every reconnect) already recorded it.
	// Rook rewrites status on every health check, so acting on Modified only
	// logged noise and, with two CephClusters in a namespace, flipped
	// ClusterName and redialed the cached connection each time.
	switch eventType {
	case watch.Added:
		m.addCephClusterPresence(namespace, cephClusterKey(object))
		m.updateClusterNameFromObject(ctx, namespace, object)
		m.ensureNamespaceWatchers(namespace) //nolint:contextcheck // the namespace's watchers live as long as the manager, not as this event
	case watch.Deleted:
		if m.removeCephClusterPresence(namespace, cephClusterKey(object)) {
			m.stopNamespaceWatchers(namespace)
			m.mu.Lock()
			delete(m.conns, namespace)
			m.mu.Unlock()
		}
	}
}

func (m *CephConnManager) updateClusterNameFromObject(ctx context.Context, namespace string, object *unstructured.Unstructured) {
	if clusterName := parseCephClusterName(object); clusterName != "" {
		m.updateClusterName(ctx, namespace, clusterName)
	}
}

func (m *CephConnManager) removeCephClusterPresence(namespace, key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	set := m.nsCephClusters[namespace]
	if set != nil {
		delete(set, key)
	}
	if len(set) != 0 {
		return false
	}
	delete(m.nsCephClusters, namespace)
	return true
}

// pruneNamespaces re-lists CephClusters and reconciles the presence set against
// reality, tearing down namespaces that no longer host one (watchers + cached
// connection material). A list failure changes nothing: an unreadable apiserver
// is not evidence of absence.
func (m *CephConnManager) pruneNamespaces(ctx context.Context) {
	gvk := cephClusterGVK
	list, err := m.rm.ListResources(ctx, gvk, kube.ListOptions{Namespace: ""})
	if err != nil {
		m.logger.Warn("could not re-list CephClusters after watch (re)connect; skipping prune", "error", err)
		return
	}

	live := make(map[string]map[string]struct{}, len(list.Items))
	for i := range list.Items {
		item := &list.Items[i]
		ns := item.GetNamespace()
		set := live[ns]
		if set == nil {
			set = make(map[string]struct{})
			live[ns] = set
		}
		set[cephClusterKey(item)] = struct{}{}
	}
	m.keepNamespaces(live)
}

// keepNamespaces reconciles the presence set and the cached connection
// material with live (namespace -> CephCluster identities), tearing down every
// namespace not in it: watchers, presence and connection material. nil tears
// down every namespace.
func (m *CephConnManager) keepNamespaces(live map[string]map[string]struct{}) {
	var gone []string
	m.mu.Lock()
	for ns := range m.nsCephClusters {
		if set, ok := live[ns]; ok {
			m.nsCephClusters[ns] = set // drop dead cluster identities within the ns
			continue
		}
		gone = append(gone, ns)
		delete(m.nsCephClusters, ns)
		delete(m.conns, ns)
	}
	// Connection material is cached only for a namespace with presence
	// (updateConnInfo), so the loop above already drops it. Reconcile m.conns
	// too, so no path that left material without presence can hand a dead
	// namespace to the collector and the checker forever.
	for ns := range m.conns {
		if _, ok := live[ns]; ok {
			continue
		}
		gone = append(gone, ns)
		delete(m.conns, ns)
	}
	m.mu.Unlock()

	for _, ns := range gone {
		m.logger.Info("pruning Ceph namespace: no CephCluster left in it", "namespace", ns)
		m.stopNamespaceWatchers(ns)
	}
}

func (m *CephConnManager) ensureNamespaceWatchers(ns string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shutdown {
		return
	}
	if _, ok := m.nsWatchers[ns]; ok {
		return
	}
	// Create a per-namespace context so we can stop and avoid auto-reconnect when no clusters remain
	nsCtx, cancel := context.WithCancel(m.runCtx)
	m.nsWatchers[ns] = &nsWatch{ctx: nsCtx, cancel: cancel}
	m.logger.Info("starting namespace Ceph watchers", "namespace", ns)
	m.wg.Add(1)
	go m.runNamespaceWatchers(nsCtx, ns)
	// NOTE: Do not notify here. We wait until the namespace has full connection material (hosts+creds) before notifying.
}

// namespaceWatch is one of the watches the manager keeps on a Rook namespace:
// what it watches, with which options (the namespace added), and what reads
// it.
type namespaceWatch struct {
	gvk      schema.GroupVersionKind
	opts     kube.ListOptions
	read     func(*CephConnManager, context.Context, string, watch.Interface)
	name     string
	material func(*CephConnManager, context.Context, string, *unstructured.Unstructured)
}

// namespaceWatches are a namespace's watches. The Secret and the ConfigMap are
// field-selected by name, mirroring the discoverer's rook-ceph-operator-config
// watch (a namespace-wide watch streamed every Secret and ConfigMap of the
// namespace only to filter them). Each reconnect applies a complete list and
// watches from that list's version. Rook labels every daemon Pod with rook_cluster:
// Pod churn nudges the collector, so daemon up/down transitions reach the API
// in seconds instead of on the periodic tick. That watch only nudges, and the
// periodic collect covers what it misses, so it starts from now instead of
// replaying every daemon Pod on each (re)connect.
var namespaceWatches = []namespaceWatch{
	{gvk: secretGVK, name: monSecretName, opts: kube.ListOptions{FieldSelector: monSecretSelector}, read: (*CephConnManager).runSecretEvents, material: (*CephConnManager).applyMonSecret},
	{gvk: configMapGVK, name: monEndpointsName, opts: kube.ListOptions{FieldSelector: monEndpointsSelector}, read: (*CephConnManager).runConfigMapEvents, material: (*CephConnManager).applyMonEndpoints},
	{gvk: podGVK, opts: kube.ListOptions{LabelSelector: daemonPodSelector, StartFromNow: true}, read: (*CephConnManager).runPodEvents},
}

// runNamespaceWatchers keeps each of the namespace's watches open until ctx
// ends, each in its own watchLoop: one ending or failing to open never
// restarts or holds back another, so the end of the Pod watch does not replay
// the Secret and the ConfigMap. Each watch is read on its loop's goroutine, so
// a session's events are handled before the next session opens. ctx is
// cancelled under m.mu (stopNamespaceWatchers), and every handler checks it
// under m.mu before it changes anything, so no event read late changes a
// torn-down namespace.
func (m *CephConnManager) runNamespaceWatchers(ctx context.Context, ns string) {
	defer m.wg.Done()
	var loops sync.WaitGroup
	for _, nw := range namespaceWatches {
		opts := nw.opts
		opts.Namespace = ns
		kind := strings.ToLower(nw.gvk.Kind)
		loops.Go(func() {
			m.watchLoop(ctx, watchSession{
				kind:      nw.gvk.Kind,
				namespace: ns,
				open: func(ctx context.Context) (watch.Interface, error) {
					if nw.material == nil {
						return m.rm.WatchResources(ctx, nw.gvk, opts)
					}
					list, err := m.rm.ListResources(ctx, nw.gvk, opts)
					if err != nil {
						return nil, err
					}
					if list == nil || list.GetResourceVersion() == "" || len(list.Items) > 1 {
						return nil, errors.New("incomplete named Ceph material listing")
					}
					var obj *unstructured.Unstructured
					if len(list.Items) == 1 {
						obj = &list.Items[0]
						if obj.GetNamespace() != ns || obj.GetName() != nw.name {
							return nil, errors.New("unexpected object in named Ceph material listing")
						}
					}
					nw.material(m, ctx, ns, obj)
					watchOpts := opts
					watchOpts.ResourceVersion = list.GetResourceVersion()
					return m.rm.WatchResources(ctx, nw.gvk, watchOpts)
				},
				consume: func(ctx context.Context, watcher watch.Interface) {
					if m.mc != nil {
						m.mc.RecordCephWatcherActive(ctx, ns, kind, 1)
						defer m.mc.RecordCephWatcherActive(ctx, ns, kind, -1)
					}
					nw.read(m, ctx, ns, watcher)
				},
			})
		})
	}
	loops.Wait()
	m.logger.Info("namespace watchers stopped", "namespace", ns)
}

// Note: sleepOrExit is defined in conn_helpers.go

// cephClusterKey returns a stable identity for a CephCluster: its UID when
// present (real objects always have one), else its name. Used to make the
// presence set idempotent against the dynamic watch's ADDED replays.
func cephClusterKey(obj *unstructured.Unstructured) string {
	if uid := string(obj.GetUID()); uid != "" {
		return uid
	}
	return obj.GetName()
}

// addCephClusterPresence records a CephCluster identity in the namespace's
// presence set, creating the set on first sight. Idempotent per key.
func (m *CephConnManager) addCephClusterPresence(ns, key string) {
	m.mu.Lock()
	set := m.nsCephClusters[ns]
	if set == nil {
		set = make(map[string]struct{})
		m.nsCephClusters[ns] = set
	}
	set[key] = struct{}{}
	m.mu.Unlock()
}

func (m *CephConnManager) stopNamespaceWatchers(ns string) {
	m.mu.Lock()
	w, ok := m.nsWatchers[ns]
	if ok {
		if w.cancel != nil {
			w.cancel()
		}
		delete(m.nsWatchers, ns)
	}
	if nudge := m.podNudges[ns]; nudge != nil {
		nudge.timer.Stop()
		delete(m.podNudges, ns)
	}
	if ok {
		for timer, owner := range m.pendingNotifications {
			if owner == w.ctx {
				timer.Stop()
				delete(m.pendingNotifications, timer)
			}
		}
	}
	m.mu.Unlock()
	if ok {
		m.logger.Info("stopping namespace Ceph watchers", "namespace", ns)
	}
}

// GetConnInfo returns a copy of the connection info for the given namespace.
func (m *CephConnManager) GetConnInfo(ns string) (CephConnInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	info := m.conns[ns]
	if info == nil {
		return CephConnInfo{}, false
	}
	cpy := *info
	cpy.MonHosts = slices.Clone(info.MonHosts)
	return cpy, true
}

// Namespaces returns the namespaces that host a CephCluster, whatever their
// connection material: readiness, logtail and diagnostics want this set. An
// entry can hold only the cluster name (ADDED arrives before the Secret and
// ConfigMap) or material that was cleared.
func (m *CephConnManager) Namespaces() []string {
	return m.namespacesWhere(func(*CephConnInfo) bool { return true })
}

// CollectableNamespaces returns the namespaces whose connection material is
// usable (CephConnInfo.Ready), the ones the collector can dial. The others
// would only fail every cycle with "no Ceph connection material".
func (m *CephConnManager) CollectableNamespaces() []string {
	return m.namespacesWhere((*CephConnInfo).Ready)
}

func (m *CephConnManager) namespacesWhere(keep func(*CephConnInfo) bool) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res := make([]string, 0, len(m.conns))
	for ns, info := range m.conns {
		if info != nil && keep(info) {
			res = append(res, ns)
		}
	}
	return res
}

// Updates signals that namespaces were nudged for a re-collect; takeUpdates
// returns them.
func (m *CephConnManager) Updates() <-chan struct{} { return m.updateSignal }

// takeUpdates returns the namespaces nudged since the last call, sorted, and
// clears them: a nudge that arrives afterwards, during their collect, makes
// its namespace pending again.
func (m *CephConnManager) takeUpdates() []string {
	m.updateMu.Lock()
	defer m.updateMu.Unlock()
	names := slices.Sorted(maps.Keys(m.pendingUpdates))
	clear(m.pendingUpdates)
	return names
}

// RefreshAfterMutation re-collects a namespace after a successful mutation
// made outside the admin executor: a Rook CR patch (pool quota, size or
// compression, filesystem data pools, cluster ratios...), which the operator
// reconciles into Ceph asynchronously. It is the command dispatcher's
// CollectNudger port, and gives the patch an admin mon or mgr command's
// spread, owned by the namespace (SettleNudges).
func (m *CephConnManager) RefreshAfterMutation(namespace string) {
	m.SettleNudges(m.NotificationContext(namespace), namespace)
}

// SettleNudges re-collects a namespace at once and after each settle delay
// (notifyDelays: 3, 10 and 30 s), so the persisted daemon and health view the
// UI reads shows a mutation within seconds instead of at the next periodic
// collect (30 s by default).
//
// The immediate nudge alone is not enough for a mutation that settles
// asynchronously: an MDS or MGR failover promotes its standby over several
// seconds (replay, reconnect, rejoin, active), so a collect fired the instant
// the monitor accepts the command captures the pre-settle roles and the swap
// looks like it did nothing; a Rook CR patch reaches Ceph only once the
// operator reconciles it. The spread covers a warm standby-replay (near
// instant) through a cold-standby journal replay (up to about 30 s), after
// which the periodic collect takes over. Reacting to the real change would
// be more precise, but detecting the settle needs a second, self-owned Ceph
// connection plus per-map epoch parsing: too much for a rare manual action
// whose backstop is the periodic collect.
//
// owner is the namespace's watch context, or the manager's run
// (NotificationContext): removing the namespace or stopping the manager
// cancels the delayed nudges not yet due. Nudges never block; one for a
// namespace already pending coalesces into it (notifyUpdate).
func (m *CephConnManager) SettleNudges(owner context.Context, namespace string) {
	m.NotifyForContext(owner, namespace)
	for _, d := range m.dependencies.notifyDelays {
		m.scheduleNamespaceUpdate(owner, namespace, d)
	}
}

// notifyUpdate marks a namespace for a re-collect without blocking. A nudge
// for a namespace already pending is coalesced into it and counted: the
// pending collect covers it.
func (m *CephConnManager) notifyUpdate(ns string) {
	m.updateMu.Lock()
	_, pending := m.pendingUpdates[ns]
	m.pendingUpdates[ns] = struct{}{}
	m.updateMu.Unlock()
	if pending {
		metrics.CountDrop(metrics.DropCeph, "update_coalesced")
		m.logger.Debug("ceph namespace re-collect already pending; nudge coalesced", "namespace", ns)
		return
	}
	m.logger.Debug("notifying ceph collectors of namespace update", "namespace", ns)
	select {
	case m.updateSignal <- struct{}{}:
	default: // a signal is pending already; its take includes ns
	}
}
