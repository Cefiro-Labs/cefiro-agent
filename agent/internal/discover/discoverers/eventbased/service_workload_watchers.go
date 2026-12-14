package eventbased

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// workloadWatchGVKs are the per-namespace workload watchers run for every
// tracked (Rook/CSI operator) namespace: they keep the workload read model
// shipped by scanWorkloads fresh between full scans. Pod events are the ones
// users actually watch during rollouts; Deployment/DaemonSet events keep the
// owner rows' status (ready counts) current without waiting for a scan.
var workloadWatchGVKs = []schema.GroupVersionKind{
	{Group: "", Version: "v1", Kind: "Pod"},
	{Group: "apps", Version: "v1", Kind: "Deployment"},
	{Group: "apps", Version: "v1", Kind: "DaemonSet"},
}

// ensureWorkloadWatchers reconciles the per-namespace workload watchers with
// the namespace set the latest full scan published: new namespaces get a
// watcher per workloadWatchGVKs under a per-namespace child context, removed
// namespaces get theirs cancelled (their rows are reconciled away by the scan's
// stale sweep). Namespaces are only known after a scan — that's why these are
// dynamic rather than part of startWatchers' static set. Safe to call after
// every scan; no-ops when the set is unchanged.
func (d *EventBasedCephDiscoverer) ensureWorkloadWatchers(ctx context.Context) {
	current := make(map[string]struct{})
	for _, ns := range d.getRookNamespaces() {
		current[ns] = struct{}{}
	}

	d.workloadWatchMu.Lock()
	defer d.workloadWatchMu.Unlock()
	if d.workloadWatchCancels == nil {
		d.workloadWatchCancels = make(map[string]context.CancelFunc)
	}
	for ns, cancel := range d.workloadWatchCancels {
		if _, keep := current[ns]; !keep {
			d.logger.Info("Stopping workload watchers for untracked namespace", "namespace", ns)
			cancel()
			delete(d.workloadWatchCancels, ns)
		}
	}
	d.forgetWorkloadListings(current)
	for ns := range current {
		if _, running := d.workloadWatchCancels[ns]; running {
			continue
		}
		d.logger.Info("Starting workload watchers", "namespace", ns)
		nsCtx, cancel := context.WithCancel(ctx)
		d.workloadWatchCancels[ns] = cancel
		for _, gvk := range workloadWatchGVKs {
			d.wg.Add(1)
			go d.startResourceWatcher(nsCtx, gvk, ns, "", "")
		}
	}
}

// forgetWorkloadListings drops the listing versions of the per-namespace
// workload collections (Pod, Deployment, DaemonSet) of namespaces that are no
// longer watched: nothing resumes from them, and a namespace that returns
// starts from a fresh scan listing. Cluster-wide and other kinds' keys stay.
func (d *EventBasedCephDiscoverer) forgetWorkloadListings(current map[string]struct{}) {
	d.listingMu.Lock()
	defer d.listingMu.Unlock()
	for k := range d.listingVersions {
		if k.namespace == "" {
			continue
		}
		if _, active := current[k.namespace]; active {
			continue
		}
		for _, gvk := range workloadWatchGVKs {
			if k.group == gvk.Group && k.kind == gvk.Kind {
				delete(d.listingVersions, k)
				break
			}
		}
	}
}
