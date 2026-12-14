package ceph

import (
	"context"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
)

// consumeWatch reads one of the manager's watches until it ends, ctx ends or
// it delivers an error event, and hands handle each event about an object it
// selects: in namespace ns ("" for any) and, when name is set, with that
// name. A watch.Error payload is a *metav1.Status, not an object, and can
// arrive on a dead watch the server never closed (410 Gone; see the
// discoverer's service_watcher.go): consumeWatch returns, and its watchLoop
// reconnects.
func (m *CephConnManager) consumeWatch(ctx context.Context, ns, kind, name string, w watch.Interface, handle func(watch.EventType, *unstructured.Unstructured)) {
	for {
		ev, ok := nextWatchEvent(ctx, w)
		if !ok {
			return
		}
		if ev.Type == watch.Error {
			m.logger.Warn(kind+" watch error event; reconnecting", "namespace", ns, "object", ev.Object)
			return
		}
		obj, ok := ev.Object.(*unstructured.Unstructured)
		if !ok || obj == nil || (ns != "" && obj.GetNamespace() != ns) || (name != "" && obj.GetName() != name) {
			continue
		}
		handle(ev.Type, obj)
	}
}

// nextWatchEvent returns the watch's next event, or false once ctx ends or
// the watch closes.
func nextWatchEvent(ctx context.Context, watcher watch.Interface) (watch.Event, bool) {
	select {
	case <-ctx.Done():
		return watch.Event{}, false
	case event, ok := <-watcher.ResultChan():
		return event, ok
	}
}

func (m *CephConnManager) runSecretEvents(ctx context.Context, ns string, w watch.Interface) {
	m.consumeWatch(ctx, ns, "Secret", monSecretName, w, func(t watch.EventType, obj *unstructured.Unstructured) {
		switch t {
		case watch.Deleted:
			m.applyMonSecret(ctx, ns, nil)
		case watch.Added, watch.Modified:
			m.applyMonSecret(ctx, ns, obj)
		}
	})
}

func (m *CephConnManager) applyMonSecret(ctx context.Context, ns string, obj *unstructured.Unstructured) {
	if obj == nil {
		m.updateCreds(ctx, ns, "", "")
		return
	}
	user, key, err := parseMonSecret(obj)
	if err != nil {
		m.logger.Warn("failed to parse rook mon Secret", "namespace", ns, "name", obj.GetName(), "error", err)
		if m.mc != nil {
			m.mc.RecordCephParseError(ctx, "secret", ns, "parse_failed")
		}
		m.updateCreds(ctx, ns, "", "")
		return
	}
	m.logger.Debug("read Ceph credentials from Secret", "namespace", ns, "name", obj.GetName(), "username", user)
	m.updateCreds(ctx, ns, user, key)
}

func (m *CephConnManager) runConfigMapEvents(ctx context.Context, ns string, w watch.Interface) {
	m.consumeWatch(ctx, ns, "ConfigMap", monEndpointsName, w, func(t watch.EventType, obj *unstructured.Unstructured) {
		switch t {
		case watch.Deleted:
			m.applyMonEndpoints(ctx, ns, nil)
		case watch.Added, watch.Modified:
			m.applyMonEndpoints(ctx, ns, obj)
		}
	})
}

func (m *CephConnManager) applyMonEndpoints(ctx context.Context, ns string, obj *unstructured.Unstructured) {
	if obj == nil {
		m.updateMonHosts(ctx, ns, nil)
		return
	}
	hosts := parseMonEndpoints(obj)
	if len(hosts) == 0 && m.mc != nil {
		m.mc.RecordCephParseError(ctx, "configmap", ns, "empty_mon_endpoints")
	}
	m.logger.Debug("read Ceph monitor endpoints from ConfigMap", "namespace", ns, "name", obj.GetName(), "count", len(hosts))
	m.updateMonHosts(ctx, ns, hosts)
}

// runPodEvents nudges the Ceph collector whenever a daemon pod changes so the
// API sees daemon transitions (crash, restart, new OSD, failover) within
// seconds instead of waiting for the periodic collection tick.
func (m *CephConnManager) runPodEvents(ctx context.Context, ns string, w watch.Interface) {
	m.consumeWatch(ctx, ns, "Pod", "", w, func(t watch.EventType, _ *unstructured.Unstructured) {
		switch t {
		case watch.Added, watch.Modified, watch.Deleted:
			m.nudgeCollect(ctx, ns)
		}
	})
}

// nudgeCollect coalesces bursts of pod events (rolling restarts, watch replays
// on reconnect, recovery churn) into at most one collector notify per window.
// ponytail: trailing 2s debounce; a pod's later lifecycle transitions re-arm
// it, and the periodic tick remains the backstop.
type namespaceNudge struct {
	timer *time.Timer
	ctx   context.Context
}

func (m *CephConnManager) nudgeCollect(ctx context.Context, ns string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shutdown || ctx.Err() != nil {
		return
	}
	if previous := m.podNudges[ns]; previous != nil {
		if previous.ctx.Err() == nil {
			return
		}
		previous.timer.Stop()
	}
	nudge := &namespaceNudge{ctx: ctx}
	m.podNudges[ns] = nudge
	nudge.timer = time.AfterFunc(m.podNudgeDelay, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.podNudges[ns] != nudge {
			return
		}
		delete(m.podNudges, ns)
		if m.shutdown || ctx.Err() != nil {
			return
		}
		// Publish under the same lock as cancellation/removal, so a retired
		// debounce cannot notify after a replacement episode has taken over.
		m.notifyUpdate(ns)
	})
}

// updateConnInfo applies mutate to the per-namespace CephConnInfo under the
// lock, then emits metrics and a readiness-gated notify outside the lock (to
// avoid deadlocks). Readiness requires both mon hosts and credentials.
func (m *CephConnManager) updateConnInfo(ctx context.Context, ns string, mutate func(*CephConnInfo)) {
	now := time.Now()
	m.mu.Lock()
	if ctx.Err() != nil {
		m.mu.Unlock()
		return
	}
	info := m.conns[ns]
	if info == nil {
		// Only ever create material for a namespace we still believe hosts a
		// CephCluster. Teardown (last Deleted event, or the prune on watch
		// reconnect) cancels the namespace watchers asynchronously and deletes
		// m.conns[ns]; a Secret/ConfigMap event already queued behind that would
		// otherwise resurrect the entry, and Namespaces() would keep feeding the
		// dead namespace to the collector forever.
		if _, live := m.nsCephClusters[ns]; !live {
			m.mu.Unlock()
			m.logger.Debug("ignoring Ceph connection material for a namespace with no CephCluster", "namespace", ns)
			return
		}
		info = &CephConnInfo{Namespace: ns}
		m.conns[ns] = info
	}
	// Skip metrics + notify when the mutation is a no-op. Every watch
	// (re)connect replays ADDED for the mon Secret and endpoints ConfigMap;
	// notifying on those replays drove a redundant full collect (~23 mon
	// commands + a fresh librados connect) against the customer's mons per
	// reconnect, for connection material that didn't change. SameMaterial is
	// also the collector's redial rule, so the two cannot disagree.
	prev := *info
	prev.MonHosts = slices.Clone(info.MonHosts)
	mutate(info)
	if info.SameMaterial(prev) {
		m.mu.Unlock()
		m.logger.Debug("ceph connection material unchanged; skipping notify", "namespace", ns)
		return
	}
	haveHosts := len(info.MonHosts) > 0
	haveCreds := info.Username != "" && info.SecretKey != ""
	notify := info.Ready()
	clusterName, username, hostCount := info.ClusterName, info.Username, len(info.MonHosts)
	m.mu.Unlock()

	// The only Info line for connection material: watch replays and status
	// updates that change nothing return above at Debug.
	m.logger.Info("Ceph connection material changed", "namespace", ns,
		"cluster_name", clusterName, "username", username, "mon_hosts", hostCount,
		"have_hosts", haveHosts, "have_creds", haveCreds)

	if m.mc != nil {
		m.mc.RecordCephConnInfoUpdate(ctx, ns)
		m.mc.RecordCephLastUpdate(ctx, ns, float64(now.Unix()))
	}
	if notify {
		m.NotifyForContext(ctx, ns)
	} else {
		m.logger.Debug("ceph namespace not ready yet; skipping notify", "namespace", ns, "have_hosts", haveHosts, "have_creds", haveCreds)
	}
}

func (m *CephConnManager) updateCreds(ctx context.Context, ns, user, key string) {
	m.updateConnInfo(ctx, ns, func(info *CephConnInfo) {
		info.Username = user
		info.SecretKey = key
	})
}

func (m *CephConnManager) updateMonHosts(ctx context.Context, ns string, hosts []string) {
	m.updateConnInfo(ctx, ns, func(info *CephConnInfo) {
		info.MonHosts = slices.Clone(hosts)
	})
}

func (m *CephConnManager) updateClusterName(ctx context.Context, ns, clusterName string) {
	m.updateConnInfo(ctx, ns, func(info *CephConnInfo) {
		info.ClusterName = clusterName
	})
}

// NotificationContext selects the lifecycle owner of post-command rescan nudges.
// The command context expires after the response, while this owner is cancelled
// on namespace removal or manager shutdown before a replacement is installed.
func (m *CephConnManager) NotificationContext(namespace string) context.Context {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if watcher := m.nsWatchers[namespace]; watcher != nil {
		return watcher.ctx
	}
	if m.runCtx != nil {
		return m.runCtx
	}
	return context.Background()
}

// NotifyForContext nudges one re-collect of the namespace, unless its owner
// ended or the manager stopped.
func (m *CephConnManager) NotifyForContext(ctx context.Context, namespace string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shutdown || ctx.Err() != nil {
		return
	}
	m.notifyUpdate(namespace)
}

func (m *CephConnManager) scheduleNamespaceUpdate(ctx context.Context, namespace string, delay time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shutdown || ctx.Err() != nil {
		return
	}
	if m.pendingNotifications == nil {
		m.pendingNotifications = make(map[*time.Timer]context.Context)
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if _, owned := m.pendingNotifications[timer]; !owned {
			return
		}
		delete(m.pendingNotifications, timer)
		if m.shutdown || ctx.Err() != nil {
			return
		}
		m.notifyUpdate(namespace)
	})
	m.pendingNotifications[timer] = ctx
}

// Called under mu. Removing ownership fences callbacks already waiting on mu.
func (m *CephConnManager) stopNotificationsLocked() {
	for ns, nudge := range m.podNudges {
		nudge.timer.Stop()
		delete(m.podNudges, ns)
	}
	for timer := range m.pendingNotifications {
		timer.Stop()
		delete(m.pendingNotifications, timer)
	}
}
