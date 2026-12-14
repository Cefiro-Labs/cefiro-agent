// Package cephcontract defines native-independent Ceph data and client ports.
package cephcontract

import (
	"encoding/json"
	"time"
)

// CephStateSnapshot holds the raw (JSON) payloads of the requested resources.
// A field tagged `rados:"<name>"` holds the resource of that name in
// agentwire's RADOS resource table (see Field).
type CephStateSnapshot struct {
	CapacityInventory json.RawMessage `json:"capacity_inventory" rados:"ceph_capacity_inventory"`
	Namespace         string          `json:"namespace"`
	CollectedAt       time.Time       `json:"collected_at"`
	ClusterStatus     json.RawMessage `json:"cluster_status" rados:"cluster_status"`
	MONs              json.RawMessage `json:"mons" rados:"mon_dump"`
	MGRs              json.RawMessage `json:"mgrs" rados:"mgr_dump"`
	OSDs              json.RawMessage `json:"osds" rados:"osd_dump"`
	Pools             json.RawMessage `json:"pools" rados:"osd_pools"`
	Filesystems       json.RawMessage `json:"filesystems" rados:"fs_dump"`
	CRUSHMap          json.RawMessage `json:"crush_map" rados:"osd_crush_dump"`
	CRUSHRules        json.RawMessage `json:"crush_rules" rados:"osd_crush_rule_dump"`
	// Component metadata
	MonMetadata json.RawMessage `json:"mon_metadata" rados:"mon_metadata"`
	MgrMetadata json.RawMessage `json:"mgr_metadata" rados:"mgr_metadata"`
	OsdMetadata json.RawMessage `json:"osd_metadata" rados:"osd_metadata"`
	MdsMetadata json.RawMessage `json:"mds_metadata" rados:"mds_metadata"`
	// Storage usage statistics
	DfDetail json.RawMessage `json:"df_detail" rados:"df_detail"`
	// Cluster health (actionable checks) and placement group state breakdown
	HealthDetail json.RawMessage `json:"health_detail" rados:"health_detail"`
	PgStat       json.RawMessage `json:"pg_stat" rados:"pg_stat"`
	PGInventory  json.RawMessage `json:"pg_inventory" rados:"pg_inventory"`
	// Per-OSD utilization (`ceph osd df`)
	OsdDf json.RawMessage `json:"osd_df" rados:"osd_df"`
	// Balancer module status (`ceph balancer status`) — active bool + mode string
	BalancerStatus json.RawMessage `json:"balancer_status" rados:"balancer_status"`
	// Problem PGs from `ceph pg dump_stuck` — pgid + state pairs for operator action
	PgDumpStuck json.RawMessage `json:"pg_dump_stuck" rados:"pg_dump_stuck"`
	// PG-autoscaler advisory (`ceph osd pool autoscale-status`) — per-pool
	// recommended pg_num / bias, merged into each pool's native view.
	PoolAutoscaleStatus json.RawMessage `json:"pool_autoscale_status" rados:"pool_autoscale_status"`
	// Live per-pool client + recovery I/O rates (`ceph osd pool stats`).
	PoolStats json.RawMessage `json:"pool_stats" rados:"pool_stats"`
	// In-flight progress events from the `progress` mgr module
	// (`ceph progress json`): {"events":[…],"completed":[…]}. Each in-flight
	// event carries a 0..1 `progress` ratio — the only source in the whole
	// collection for "how far through this recovery are we".
	ProgressEvents json.RawMessage `json:"progress_events" rados:"progress_events"`
	// Per-RBD-pool QoS limits read from librbd pool metadata (the image,
	// snapshot, trash and mirror inventory it once held was dropped).
	RBDInventory json.RawMessage `json:"rbd_inventory" rados:"rbd_inventory"`
	// CSI snapshot inventory — the real Ceph-side RBD images + CephFS subvolume
	// snapshots (`csi-snap-*`) the API correlates against VolumeSnapshot CRs.
	// A `{"snapshots":[...]}` blob, full-overwrite each collect (like device_health).
	SnapshotInventory json.RawMessage `json:"snapshot_inventory" rados:"snapshot_inventory"`
	// Per-RBD-pool RADOS namespaces with their librbd pool stats, the default
	// namespace included (`{"pools":[...]}`).
	RBDNamespaces json.RawMessage `json:"rbd_namespaces" rados:"rbd_namespaces"`
	// Per-filesystem CephFS subvolume groups with their usage, read by the
	// snapshot walk (`{"filesystems":[...]}`), reported with its inventory.
	FSSubvolumeGroups json.RawMessage `json:"fs_subvolume_groups" rados:"fs_subvolume_groups"`
	// The mirroring observation (`mirroring.Observation`): RBD mirror peers,
	// summary and per-image status, on its own cadence; every collect reports
	// the last one.
	CephMirroring json.RawMessage `json:"ceph_mirroring" rados:"ceph_mirroring"`
	// Per-drive health/life-expectancy (`ceph device ls`) — devid, host/dev
	// location, backing daemons, and predicted life expectancy when the
	// devicehealth mgr module has scraped SMART. Fanned into CephOsd docs API-side.
	DeviceHealth json.RawMessage `json:"device_health" rados:"device_health"`
	// `ceph service dump` (manager): every service registered with the manager;
	// the API keeps the rgw daemons for the object store pages. Verbatim, optional.
	ServiceDump json.RawMessage `json:"service_dump" rados:"service_dump"`
	// MissingRequired names the required reads that failed this collect (their
	// fields are nil). A full scan with any of them missing is partial: it
	// sends what it read and each missing read goes out once read again. Never
	// a reported resource.
	MissingRequired []string `json:"missing_required,omitempty"`
}

// CephResourceChange represents a granular per-Ceph-resource change. It
// carries no batch marker or sequence: no API reads them on a RADOS set, so
// the reported metadata has IsFinalBatch false and SequenceNum 0.
// It travels over a Go channel and is never marshalled, so it has no JSON tags.
type CephResourceChange struct {
	Namespace   string
	CollectedAt time.Time
	Resource    string
	Payload     json.RawMessage
	Digest      string
	ChangeType  string // always agentwire.ChangeUpdated; the collector never deletes
	ScanType    string // "full_ceph" or "incremental"; "full_ceph_refresh" for an unchanged resource a full scan resends
	MessageID   string // UUID for deduplication
}
