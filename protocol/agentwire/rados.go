package agentwire

import (
	"slices"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
)

// RadosShape is how the agent's converter turns one collector payload into
// ResourceChanges.
type RadosShape uint8

const (
	// RadosVerbatim is one change of Kind carrying the payload as collected.
	RadosVerbatim RadosShape = iota
	// RadosWrapped is one change of Kind carrying {WrapKey: payload}: the
	// command returns a bare array, and a protobuf Struct needs an object.
	RadosWrapped
	// RadosPerPool is one change of Kind per pool of the payload array.
	RadosPerPool
	// RadosDaemonDump is the dump as one change of Kind, and no change per
	// daemon: the API's dump processors write the daemon rows from it
	// (docs/specs/agent-kinds-and-outbox.md, criteria 6 and 47). The agent
	// refuses, before sending it, a dump ValidateDaemonDump refuses. The
	// daemon dumps are emitted first, since other resources merge into the
	// rows they create.
	RadosDaemonDump
	// RadosComponentMetadata is one change per array entry under the single
	// FanoutKinds entry, named by the entry's IDField. An empty array yields
	// no ChangeSet.
	RadosComponentMetadata
)

// RadosRead is how the agent's collector obtains a resource.
type RadosRead uint8

const (
	// RadosCommand is a plain command whose output is the payload, read by
	// the collector's table loop in table order.
	RadosCommand RadosRead = iota
	// RadosBespoke is read by dedicated collector code: validation, fallbacks,
	// librbd walks or the Kubernetes capacity census.
	RadosBespoke
)

// RadosPGInventory is the placement-group inventory resource. The collector
// reads it with the table but emits it apart from the snapshot resources,
// split into bounded parts.
const RadosPGInventory = "pg_inventory"

// RadosResource describes one resource of the agent's native Ceph collector,
// from the command that reads it to the kinds it reaches the API under.
type RadosResource struct {
	// Name is the collector's resource name (CephResourceChange.Resource) and
	// the snapshot field's `rados` tag.
	Name string
	// Command is the human Ceph command, for logs.
	Command string
	// Prefix and Args are the command's JSON arguments besides "format".
	Prefix string
	Args   map[string]any
	// Mgr marks a command a manager module serves: its logical destination.
	// The agent still sends it to a monitor, which forwards it to the active
	// manager; librados' own mgr_command path is unsafe on timeout.
	Mgr bool
	// Optional reads may fail without making a full scan partial. A failed
	// required read is reported in the snapshot's MissingRequired.
	Optional bool
	Read     RadosRead
	// Separate resources are emitted apart from the snapshot table.
	Separate bool

	// Kind is the wire kind of the resource's own change; empty when the
	// resource only fans out.
	Kind  string
	Shape RadosShape
	// WrapKey is the object key a RadosWrapped payload goes under.
	WrapKey string
	// FanoutKinds are the per-component kinds derived from the payload of
	// component metadata.
	FanoutKinds []string
	// IDField names a component in a RadosComponentMetadata entry.
	IDField string
	// LegacyKinds are names earlier agents sent this resource under. No
	// agent sends them now; only the e2e stub's replay still sends
	// CephRadosPool, under the kind a capture stored. The API still routes
	// them like PrimaryKind. The unprefixed names (mon_dump, osd_pools…) are
	// retired: no agent the API serves sends them
	// (docs/specs/agent-kinds-and-outbox.md, criterion 49).
	LegacyKinds []string
}

// PrimaryKind is the kind the API routes the resource's legacy names to: its
// own Kind, or its only fan-out kind for component metadata.
func (r RadosResource) PrimaryKind() string {
	if r.Kind != "" || len(r.FanoutKinds) == 0 {
		return r.Kind
	}
	return r.FanoutKinds[0]
}

// WireKinds are the current kinds the converter produces for the resource.
func (r RadosResource) WireKinds() []string {
	var kinds []string
	if r.Kind != "" {
		kinds = append(kinds, r.Kind)
	}
	return append(kinds, r.FanoutKinds...)
}

// radosResources is the collector's resource table. RadosCommand entries are
// read in this order. Adding a resource: add its entry here, a snapshot field
// tagged `rados:"<name>"` in agent/internal/cephcontract, and the API
// processor for its kind (api/internal/grpcserver: registry and dispatch).
var radosResources = []RadosResource{
	{Name: "cluster_status", Command: "status", Prefix: "status",
		Kind: "ceph_cluster_status"},
	{Name: "mon_dump", Command: "mon dump", Prefix: "mon dump",
		Kind: radosMonDumpKind, Shape: RadosDaemonDump},
	// 'ceph mgr dump' is a monitor command despite the name.
	{Name: "mgr_dump", Command: "mgr dump", Prefix: "mgr dump",
		Kind: radosMgrDumpKind, Shape: RadosDaemonDump},
	{Name: "osd_dump", Command: "osd dump", Prefix: "osd dump",
		Kind: radosOSDDumpKind, Shape: RadosDaemonDump},
	// The MDS state comes from the raw dump, and the CephFilesystem document
	// belongs to Kubernetes discovery.
	{Name: "fs_dump", Command: "fs dump", Prefix: "fs dump",
		Kind: "ceph_fs_dump", Shape: RadosDaemonDump},
	{Name: "osd_crush_dump", Command: "osd crush dump", Prefix: "osd crush dump",
		Kind: "ceph_crush_map_dump"},
	{Name: "osd_crush_rule_dump", Command: "osd crush rule dump", Prefix: "osd crush rule dump",
		Kind: "ceph_crush_rule_dump"},
	{Name: "mon_metadata", Command: "mon metadata", Prefix: "mon metadata",
		Shape: RadosComponentMetadata, FanoutKinds: []string{"CephMonMetadata"}, IDField: "name"},
	{Name: "mgr_metadata", Command: "mgr metadata", Prefix: "mgr metadata",
		Shape: RadosComponentMetadata, FanoutKinds: []string{"CephMgrMetadata"}, IDField: "name"},
	// OSDs are named by "id", not "name".
	{Name: "osd_metadata", Command: "osd metadata", Prefix: "osd metadata",
		Shape: RadosComponentMetadata, FanoutKinds: []string{"CephOsdMetadata"}, IDField: "id"},
	{Name: "mds_metadata", Command: "mds metadata", Prefix: "mds metadata",
		Shape: RadosComponentMetadata, FanoutKinds: []string{"CephMdsMetadata"}, IDField: "name"},
	{Name: "df_detail", Command: "df detail", Prefix: "df", Args: map[string]any{"detail": "detail"},
		Kind: "ceph_df_dump"},
	{Name: "health_detail", Command: "health detail", Prefix: "health", Args: map[string]any{"detail": "detail"},
		Kind: "ceph_health_detail"},
	{Name: "pg_stat", Command: "pg stat", Prefix: "pg stat",
		Kind: "ceph_pg_stat"},
	{Name: RadosPGInventory, Command: "pg dump pgs_brief", Prefix: "pg dump", Args: map[string]any{"dumpcontents": []string{"pgs_brief"}},
		Optional: true, Separate: true, Kind: "ceph_pg_inventory"},
	// dump_stuck covers every stuckop so active+degraded PGs are surfaced too
	// (an active+degraded PG isn't caught by "unclean" alone). Optional: may
	// return an empty payload on healthy clusters. Its kind keeps the
	// collector name.
	{Name: "pg_dump_stuck", Command: "pg dump_stuck", Prefix: "pg dump_stuck",
		Args:     map[string]any{"stuckops": []string{"inactive", "unclean", "undersized", "degraded", "stale"}},
		Optional: true, Kind: "pg_dump_stuck"},
	// mgr module reads are optional: the module may be disabled or
	// unsupported on older Ceph, and the API keeps the last-known value.
	{Name: "balancer_status", Command: "balancer status", Prefix: "balancer status", Mgr: true, Optional: true,
		Kind: "balancer_status"},
	// Per-pool reads return a bare array; the API merges each entry into
	// its CephRadosPool by pool name.
	{Name: "pool_autoscale_status", Command: "osd pool autoscale-status", Prefix: "osd pool autoscale-status", Mgr: true, Optional: true,
		Kind: "ceph_pool_autoscale_status", Shape: RadosWrapped, WrapKey: "pools"},
	{Name: "pool_stats", Command: "osd pool stats", Prefix: "osd pool stats", Mgr: true, Optional: true,
		Kind: "ceph_pool_io_stats", Shape: RadosWrapped, WrapKey: "pools"},
	// In-flight recovery/backfill jobs with a real completion ratio, from the
	// `progress` mgr module: the only source for "how far through is this".
	//
	// ponytail: an optional read that fails emits nothing, so the API keeps
	// the LAST reported events. For most fields that is a stale fact; for
	// this one it is a progress bar claiming work is happening right now. It
	// only bites if the module is disabled (or its command starts failing)
	// while a recovery is on screen. Upgrade path if that ever shows up: emit
	// an explicit {"events":[]} on failure instead of clearing the field, so
	// the API can tell "nothing in flight" from "not collected".
	{Name: "progress_events", Command: "progress json", Prefix: "progress json", Mgr: true, Optional: true,
		Kind: "progress_events"},
	// `ceph device ls` is a mon command; life_expectancy_* is populated only
	// once the devicehealth mgr module has scraped SMART, so it is optional.
	// The API fans each entry into its CephOsd document by backing daemon.
	// ponytail: verify prefix "device ls" returns the array on the live
	// cluster during redeploy.
	{Name: "device_health", Command: "device ls", Prefix: "device ls", Optional: true,
		Kind: "ceph_device_health", Shape: RadosWrapped, WrapKey: "devices"},
	// `ceph service dump`: every service registered with the manager; the API keeps the rgw daemons
	// (store, zone, zonegroup, realm, frontends) for the object store pages. Optional: the manager
	// may not answer. Verbatim shape; the processor keeps "services.rgw" alone.
	{Name: "service_dump", Command: "service dump", Prefix: "service dump", Mgr: true, Optional: true,
		Kind: "ceph_service_dump"},

	// Bespoke reads, in the order the collector runs them.
	// Validated: only a complete pool list may authorize absence.
	{Name: "osd_pools", Command: "osd pool ls detail", Prefix: "osd pool ls", Args: map[string]any{"detail": "detail"}, Read: RadosBespoke,
		Kind: "ceph_pool_dump", Shape: RadosPerPool},
	// `osd df tree`, falling back to flat `osd df` when the tree form is
	// rejected.
	{Name: "osd_df", Command: "osd df", Prefix: "osd df", Args: map[string]any{"output_method": "tree"}, Read: RadosBespoke,
		Kind: "ceph_osd_df"},
	// Per-RBD-pool QoS limits from librbd pool metadata. Optional.
	{Name: "rbd_inventory", Read: RadosBespoke, Optional: true,
		Kind: "ceph_rbd_inventory", Shape: RadosWrapped, WrapKey: "pools"},
	// One entry per rbd pool, with its namespace listing and one entry per RBD
	// namespace, the default "" included, read inside the namespace
	// (docs/specs/rados-namespaces-and-subvolume-groups.md, criteria 21 to 23).
	// Already an object ({"pools":[...]}), so it needs no wrapping
	// (docs/specs/agent-kinds-and-outbox.md, criterion 67). Optional.
	{Name: "rbd_namespaces", Read: RadosBespoke, Optional: true,
		Kind: "ceph_rbd_namespaces"},
	// Placement census from Kubernetes, published only across a stable OSD map.
	{Name: capacitywire.StorageKind, Read: RadosBespoke, Optional: true,
		Kind: capacitywire.StorageKind},
	// CSI snapshot inventory, already an object ({"snapshots":[...]}), on its
	// own cadence and budget.
	{Name: "snapshot_inventory", Read: RadosBespoke, Optional: true,
		Kind: "ceph_snapshot_inventory"},
	// One entry per filesystem the CephFS walk lists, with one entry per
	// subvolume group, on the walk's cadence and budget
	// (docs/specs/rados-namespaces-and-subvolume-groups.md, criterion 25).
	// Already an object ({"filesystems":[...],"collected_at":...}), so it
	// needs no wrapping (agent-kinds criterion 67). Optional.
	{Name: "fs_subvolume_groups", Read: RadosBespoke, Optional: true,
		Kind: "ceph_fs_subvolume_groups"},
	// The mirroring observation of the cluster's RBD pools and namespaces: peers, summary and
	// per-image status, on its own cadence (mirroring.Cadence) and budget (mirroring.CollectionBudget)
	// (docs/specs/mirroring.md, criterion 2). Already an object (mirroring.Observation), so it
	// needs no wrapping. Optional.
	{Name: mirroring.ObservationKind, Read: RadosBespoke, Optional: true,
		Kind: mirroring.ObservationKind},
}

var radosIndex = func() map[string]RadosResource {
	index := make(map[string]RadosResource, len(radosResources))
	for _, r := range radosResources {
		index[r.Name] = r
	}
	return index
}()

var radosLegacyIndex = func() map[string]string {
	index := map[string]string{}
	for _, r := range radosResources {
		for _, legacy := range r.LegacyKinds {
			index[legacy] = r.PrimaryKind()
		}
	}
	return index
}()

// RadosResources returns the collector's resource table in read order.
func RadosResources() []RadosResource {
	return slices.Clone(radosResources)
}

// LookupRadosResource returns the table entry of a collector resource name.
func LookupRadosResource(name string) (RadosResource, bool) {
	r, ok := radosIndex[name]
	return r, ok
}

// RadosCurrentKind maps a legacy RADOS wire name to the current kind the API
// routes it like. It reports false for any other name.
func RadosCurrentKind(legacy string) (string, bool) {
	kind, ok := radosLegacyIndex[legacy]
	return kind, ok
}

// radosCatalog is the kind catalog's RADOS part, derived from the table:
// every wire kind is durable until ACK, every legacy name is rebuildable.
func radosCatalog() []KindSpec {
	var specs []KindSpec
	for _, r := range radosResources {
		for _, kind := range r.WireKinds() {
			specs = append(specs, KindSpec{kind, SourceRADOS, DurableUntilACK})
		}
	}
	for _, r := range radosResources {
		for _, legacy := range r.LegacyKinds {
			specs = append(specs, KindSpec{legacy, 0, Rebuildable})
		}
	}
	return specs
}
