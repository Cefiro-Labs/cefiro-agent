package cephcontract

import "context"

// CephReader is the connection and inventory port used by collectors. A
// client is built from one CephConnInfo, whose Ready its callers check
// first. MonCommand carries typed JSON built by the native adapter; it is not
// an authorization boundary.
type CephReader interface {
	// Connect establishes the connection against the RADOS cluster
	Connect(ctx context.Context) error
	// Close drains native work before shutdown; cancellation defers cleanup.
	Close(ctx context.Context) error
	// MonCommand sends a JSON command to a monitor. A command a manager module
	// serves goes this way too: the monitor forwards it to the active manager.
	// There is deliberately no general librados mgr_command path: it leaves a
	// timed-out command queued with pointers into its caller's stack, and a
	// late reply writes through them. A timed-out mon command is dropped by
	// the client.
	MonCommand(ctx context.Context, args []byte) ([]byte, string, error)
	// RBDPerfImageStats reads one `rbd perf image stats` report sorted by
	// sortBy, as JSON. It is the one read that goes to the manager itself,
	// because a monitor refuses to forward it, on a handle that never returns
	// before the reply. One read at a time: while the previous one has not
	// returned, the next is refused as not started.
	RBDPerfImageStats(ctx context.Context, sortBy string) ([]byte, error)
	// RBDPoolInventory reads the pool-level QoS limits via librbd.
	RBDPoolInventory(ctx context.Context, poolName string) (*RBDPoolInventory, error)
	// RBDNamespaces lists a pool's RBD namespaces via librbd
	// (rbd_namespace_list), sorted, the default namespace "" always first. A
	// pool that no longer exists answers ENOENT.
	RBDNamespaces(ctx context.Context, poolName string) ([]string, error)
	// RBDNamespaceStats reads what `rbd pool stats --namespace` prints for one
	// namespace of a pool ("" is the default one), opened in that namespace.
	RBDNamespaceStats(ctx context.Context, poolName, namespace string) (RBDNamespaceStats, error)
	// RBDSnapshotImages lists the CSI snapshot images (`csi-snap-*`) of a pool
	// namespace ("" is the default one) via librbd, sorted by name, so a
	// snapshot walk can resume after the last image it read.
	RBDSnapshotImages(ctx context.Context, poolName, namespace string) ([]string, error)
	// RBDSnapshotImage reads one CSI snapshot image of a pool namespace via
	// librbd: its size, create time and source image. Each call is its own
	// bounded native call, so a walk is bounded per image and can stop
	// between two of them.
	RBDSnapshotImage(ctx context.Context, poolName, namespace, image string) (RBDSnapEntry, error)
}

// CephAdminClient adds explicit native mutations to the read port.
// Mon commands remain allow-listed by ExecuteBoundAdminCommand.
type CephAdminClient interface {
	CephReader
	// RBDTrashPurge permanently removes the expired, user-trashed images in a
	// pool namespace ("" is the default one, never every namespace) via
	// librbd. Per-image failures and skips are reported in the result;
	// an error means the trash could not be evaluated (or the sweep was
	// interrupted, leaving its outcome unknown).
	RBDTrashPurge(ctx context.Context, poolName, namespace string) (RBDTrashPurgeResult, error)
	// RBDSnapshotRemove deletes one CSI RBD snapshot (a `csi-snap-*` clone image
	// plus its parent snap, or a direct snap on the volume image) of a pool
	// namespace ("" is the default one) via librbd, resolving the image there.
	RBDSnapshotRemove(ctx context.Context, poolName, namespace, name, kind, source string) error
	// RBDQoSSet sets a pool-level RBD QoS limit (conf_rbd_<key>) via librbd.
	RBDQoSSet(ctx context.Context, poolName, key, val string) error
	// ManagerCommand sends one JSON command whose prefix is in
	// ManagerCommandPrefixes to the active manager, on the manager handle
	// RBDPerfImageStats uses: it never returns before the reply, so a late
	// answer writes through nothing released. Any other prefix is refused as
	// not started; this is not a general mgr_command path. Like the manager
	// read, one command at a time: while the previous one has not returned,
	// the next is refused as not started.
	ManagerCommand(ctx context.Context, args []byte) ([]byte, string, error)
}

// ManagerCommandPrefixes are the commands a monitor does not forward and only
// the active manager runs: on Ceph 20.2.5 a monitor answers `osd destroy` and
// `osd purge` with -22 (EINVAL) while the manager accepts the same JSON (lab
// trial 2026-12-10). ManagerCommand carries these and nothing else.
var ManagerCommandPrefixes = map[string]bool{"osd destroy": true, "osd purge": true}

// RBDTrashPurgeResult reports one `rbd_trash_purge` sweep. Purged counts the
// images removed; Skipped lists entries deliberately left alone (moved to the
// trash by live migration or mirroring rather than by a user, or still parents
// of clones); Failed lists entries whose removal Ceph refused.
type RBDTrashPurgeResult struct {
	Purged  int                 `json:"purged"`
	Failed  []RBDTrashPurgeItem `json:"failed"`
	Skipped []RBDTrashPurgeItem `json:"skipped"`
}

// RBDTrashPurgeItem names one trash entry and why it was not removed.
type RBDTrashPurgeItem struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Reason string `json:"reason"`
}

// RBDNamespaceStats is what librbd's pool stats report for one namespace of an
// RBD pool: the numbers `rbd pool stats --namespace` prints, and Rook's own
// emptiness test for a RADOS namespace (checkForImagesInRadosNamespace).
type RBDNamespaceStats struct {
	Images           uint64
	Snapshots        uint64
	ProvisionedBytes uint64
	TrashImages      uint64
}
