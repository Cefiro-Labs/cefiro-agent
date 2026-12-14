package cephcontract

import (
	"slices"
	"time"
)

// CSISnapPrefix / CSIVolPrefix are the name prefixes Ceph-CSI gives its objects.
// A snapshot object's trailing <uuid> is the correlation key back to the
// VolumeSnapshotContent handle; a volume image (`csi-vol-<uuid>`) is the PVC's
// backing image, which is the SOURCE a snapshot ultimately belongs to.
const (
	CSISnapPrefix = "csi-snap-"
	CSIVolPrefix  = "csi-vol-"
)

// Snapshot kinds (RBDSnapEntry.Kind). Ceph-CSI's usual RBD flow does NOT
// snapshot the PVC's image directly: it snapshots the image and clones that
// snapshot into an independent `csi-snap-<uuid>` child image ("clone"). The
// child's parent is the PVC's `csi-vol-<uuid>` image, so the snapshot really
// belongs to that parent volume. Occasionally a snapshot lives straight on the
// volume image ("direct"): the inventory no longer looks for those (it would
// open every volume image), but rbd_snap_rm still removes one.
const (
	RBDSnapKindClone  = "clone"
	RBDSnapKindDirect = "direct"
)

// RBDQoSKeys are the RBD pool-level QoS limits (RBDPoolInventory.QoS), stored
// as pool metadata under `conf_rbd_<key>`. 0/absent means unlimited.
var RBDQoSKeys = []string{
	"qos_iops_limit",
	"qos_bps_limit",
	"qos_read_iops_limit",
	"qos_write_iops_limit",
	"qos_read_bps_limit",
	"qos_write_bps_limit",
}

// IsRBDQoSKey reports whether key is one of the allow-listed pool QoS limits.
func IsRBDQoSKey(key string) bool {
	return slices.Contains(RBDQoSKeys, key)
}

// RBDPoolInventory carries a pool's RBD QoS limits. (Formerly also held the
// image/snapshot/trash/mirror inventory; that was dropped.)
type RBDPoolInventory struct {
	Pool string `json:"pool"`
	// Pool-level RBD QoS limits (short key → value); absent/0 means unlimited.
	QoS map[string]string `json:"qos,omitempty"`
}

// RBDSnapEntry describes one CSI RBD snapshot. Size/CreatedAt/SourceImage/
// SourceVolume are best-effort (SizeBytes nil, the rest zero-valued, when the
// per-image read failed — an unread size is unknown, never 0 bytes).
// SourceImage is the immediate parent; SourceVolume is the `csi-vol-<uuid>` the
// snapshot ultimately belongs to (the PVC's image). Kind is "clone" or "direct".
type RBDSnapEntry struct {
	Name         string    `json:"name"`
	SizeBytes    *uint64   `json:"size_bytes"`
	CreatedAt    time.Time `json:"created_at"`
	SourceImage  string    `json:"source_image"`
	SourceVolume string    `json:"source_volume"`
	Kind         string    `json:"kind"`
}
