// Package cephstack tells the workloads of the Rook/Ceph stack from the other
// workloads that share their namespaces. It is the one predicate for what the
// agent reads and reports about workloads: logtail ships only these pods'
// logs, and discovery reports only these Pods, Deployments and DaemonSets
// (docs/specs/agent-data-scope.md).
package cephstack

import "strings"

// Workload reports whether a Pod, Deployment or DaemonSet with this name and
// these labels belongs to the Rook/Ceph stack. It matches by label with a
// name fallback, robust across Rook versions, which use three label schemes:
//   - rook_cluster: all Ceph daemons (mon/mgr/mds/osd/osd-prepare/rgw/nfs/
//     nvmeof/crashcollector/exporter)
//   - app.kubernetes.io/part-of: operator + CSI (newer scheme)
//   - app=rook-ceph-* / csi-{rbd,cephfs,nfs}plugin*: operator + Ceph CSI
//     drivers (classic scheme; CSI pods are created at runtime and carry no
//     rook_cluster label)
//
// Other CSI drivers (hostpath, NFS, cloud disks, snapshotter) can share the
// namespace; "csi-" alone does not make a workload part of Ceph.
func Workload(name string, labels map[string]string) bool {
	if _, ok := labels["rook_cluster"]; ok {
		return true
	}
	switch labels["app.kubernetes.io/part-of"] {
	case "rook-ceph", "rook-ceph-operator", "ceph-csi":
		return true
	}
	app := labels["app"]
	if strings.HasPrefix(app, "rook-ceph") || isCephCSIName(app) {
		return true
	}
	// Fallback: some CSI/runtime workloads label inconsistently but keep the
	// name. ".csi.ceph.com" covers the standalone ceph-csi-operator driver
	// workloads ("<type>.csi.ceph.com-{ctrl,node}plugin…"), whose only labels
	// are app=<driver-id>-… and a template hash.
	return strings.HasPrefix(name, "rook-ceph-") || isCephCSIName(name) ||
		strings.HasPrefix(name, "ceph-csi-") || strings.Contains(name, ".csi.ceph.com")
}

// isCephCSIName matches the Rook-deployed Ceph CSI plugins and provisioners.
func isCephCSIName(name string) bool {
	for _, plugin := range []string{"csi-rbdplugin", "csi-cephfsplugin", "csi-nfsplugin"} {
		if strings.Contains(name, plugin) {
			return true
		}
	}
	return false
}
