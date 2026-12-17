package agentwire

import (
	"slices"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"
)

// KubernetesEventKind is the resource kind the agent reports core/v1 Events
// under. The agent's discovery, its durable outbox filter and the API's
// processor registry must agree on it, so all three reference this constant.
const KubernetesEventKind = "KubernetesEvent"

// The Kubernetes kinds of the catalog, by name. Code that names a kind uses these, so a misspelt
// kind does not compile.
const (
	CephClusterKind                  = "CephCluster"
	CephBlockPoolKind                = "CephBlockPool"
	CephFilesystemKind               = "CephFilesystem"
	CephObjectStoreKind              = "CephObjectStore"
	StorageClassKind                 = "StorageClass"
	VolumeSnapshotClassKind          = "VolumeSnapshotClass"
	VolumeSnapshotKind               = "VolumeSnapshot"
	VolumeSnapshotContentKind        = "VolumeSnapshotContent"
	VolumeGroupSnapshotClassKind     = "VolumeGroupSnapshotClass"
	VolumeGroupSnapshotKind          = "VolumeGroupSnapshot"
	VolumeGroupSnapshotContentKind   = "VolumeGroupSnapshotContent"
	PersistentVolumeClaimKind        = "PersistentVolumeClaim"
	ObjectBucketClaimKind            = "ObjectBucketClaim"
	ObjectBucketKind                 = "ObjectBucket"
	CephObjectStoreUserKind          = "CephObjectStoreUser"
	CephBucketTopicKind              = "CephBucketTopic"
	CephBucketNotificationKind       = "CephBucketNotification"
	CephObjectRealmKind              = "CephObjectRealm"
	CephObjectZoneGroupKind          = "CephObjectZoneGroup"
	CephObjectZoneKind               = "CephObjectZone"
	CephObjectStoreAccountKind       = "CephObjectStoreAccount"
	CephCOSIDriverKind               = "CephCOSIDriver"
	BucketClaimKind                  = "BucketClaim"
	BucketKind                       = "Bucket"
	BucketAccessKind                 = "BucketAccess"
	BucketClassKind                  = "BucketClass"
	BucketAccessClassKind            = "BucketAccessClass"
	CephBlockPoolRadosNamespaceKind  = "CephBlockPoolRadosNamespace"
	CephFilesystemSubVolumeGroupKind = "CephFilesystemSubVolumeGroup"
	CephClientKind                   = "CephClient"
	CephRBDMirrorKind                = "CephRBDMirror"
	CephFilesystemMirrorKind         = "CephFilesystemMirror"
	// Mirroring failover (docs/specs/mirroring-failover.md, criterion 1): the
	// CSI-Addons replication and fence kinds and the ceph-csi-operator's mapping.
	VolumeReplicationKind      = "VolumeReplication"
	VolumeReplicationClassKind = "VolumeReplicationClass"
	NetworkFenceKind           = "NetworkFence"
	CSIAddonsNodeKind          = "CSIAddonsNode"
	ClientProfileMappingKind   = "ClientProfileMapping"
	ConfigMapKind              = "ConfigMap"
	CephConnectionKind         = "CephConnection"
	ClientProfileKind          = "ClientProfile"
	CSIDriverKind              = "CSIDriver"
	CSIOperatorConfigKind      = "CSIOperatorConfig"
	RookOperatorKind           = "RookOperator"
	CSIOperatorKind            = "CSIOperator"
	DeploymentKind             = "Deployment"
	DaemonSetKind              = "DaemonSet"
	PodKind                    = "Pod"
	NamespaceKind              = "Namespace"
	NodeKind                   = "Node"
	CephOsdKind                = "CephOsd"
	CephMonKind                = "CephMon"
	CephMgrKind                = "CephMgr"
)

// Source is a bit set of the agent paths that report a kind. A kind with no
// source is a legacy wire name: no current agent sends it, and the API keeps
// accepting it from older agents.
type Source uint8

const (
	// SourceFullScan is the Kubernetes full scan (ScanType "full").
	SourceFullScan Source = 1 << iota
	// SourceWatch is a Kubernetes watch event between scans (ScanType
	// "event"), an upsert or a deletion.
	SourceWatch
	// SourceEvents is the Kubernetes Events timeline scan (ScanType "event").
	SourceEvents
	// SourceRADOS is the native Ceph collector (ScanType "rados:*").
	SourceRADOS
	// SourceCapacity is the capacity census (ScanType "capacity").
	SourceCapacity
)

// Durability says whether a later scan reproduces the reports of a kind. The
// agent keeps no report of either class across a restart: its durable outbox
// was retired (docs/specs/agent-kinds-and-outbox.md, criterion 7).
type Durability uint8

const (
	// Rebuildable state is reproduced by the next scan.
	Rebuildable Durability = iota
	// DurableUntilACK reports are history or point-in-time telemetry that no
	// later scan reproduces: one the API never persists is lost. The API
	// therefore answers a permanently invalid one "rejected" instead of
	// closing the stream.
	DurableUntilACK
)

// KindSpec is one resource kind of the agent → API ReportChanges wire.
type KindSpec struct {
	Kind       string
	Sources    Source
	Durability Durability
}

// Legacy reports whether no current agent produces the kind.
func (k KindSpec) Legacy() bool { return k.Sources == 0 }

const k8s = SourceFullScan | SourceWatch

// kindCatalog is every kind the agent can report and every legacy name the
// API still accepts. The agent's producers, its outbox filter and the API's
// processor registry are checked against it by inventory tests in both
// modules (docs/specs/agent-kinds-and-outbox.md). The RADOS kinds come from
// the collector's resource table (rados.go).
var kindCatalog = append([]KindSpec{
	// Kubernetes inventory: full scan plus watchers.
	{CephClusterKind, k8s, Rebuildable},
	{CephBlockPoolKind, k8s, Rebuildable},
	{CephFilesystemKind, k8s, Rebuildable},
	{CephObjectStoreKind, k8s, Rebuildable},
	{StorageClassKind, k8s, Rebuildable},
	{VolumeSnapshotClassKind, k8s, Rebuildable},
	{VolumeSnapshotKind, k8s, Rebuildable},
	{VolumeSnapshotContentKind, k8s, Rebuildable},
	{VolumeGroupSnapshotClassKind, k8s, Rebuildable},
	{VolumeGroupSnapshotKind, k8s, Rebuildable},
	{VolumeGroupSnapshotContentKind, k8s, Rebuildable},
	{PersistentVolumeClaimKind, k8s, Rebuildable},
	{ObjectBucketClaimKind, k8s, Rebuildable},
	{ObjectBucketKind, k8s, Rebuildable},
	// Object storage wave 2a: identities, notifications, multisite and COSI
	// (docs/specs/object-storage.md, criterion 133). Bucket, BucketClass and
	// BucketAccessClass are cluster-scoped.
	{CephObjectStoreUserKind, k8s, Rebuildable},
	{CephBucketTopicKind, k8s, Rebuildable},
	{CephBucketNotificationKind, k8s, Rebuildable},
	{CephObjectRealmKind, k8s, Rebuildable},
	{CephObjectZoneGroupKind, k8s, Rebuildable},
	{CephObjectZoneKind, k8s, Rebuildable},
	{CephObjectStoreAccountKind, k8s, Rebuildable},
	{CephCOSIDriverKind, k8s, Rebuildable},
	{BucketClaimKind, k8s, Rebuildable},
	{BucketKind, k8s, Rebuildable},
	{BucketAccessKind, k8s, Rebuildable},
	{BucketClassKind, k8s, Rebuildable},
	{BucketAccessClassKind, k8s, Rebuildable},
	// RADOS namespaces, subvolume groups and CephClients
	// (docs/specs/rados-namespaces-and-subvolume-groups.md, criterion 6).
	{CephBlockPoolRadosNamespaceKind, k8s, Rebuildable},
	{CephFilesystemSubVolumeGroupKind, k8s, Rebuildable},
	{CephClientKind, k8s, Rebuildable},
	// The mirror daemons (docs/specs/mirroring.md, criterion 1).
	{CephRBDMirrorKind, k8s, Rebuildable},
	{CephFilesystemMirrorKind, k8s, Rebuildable},
	// Mirroring failover (docs/specs/mirroring-failover.md, criterion 1).
	{VolumeReplicationKind, k8s, Rebuildable},
	{VolumeReplicationClassKind, k8s, Rebuildable},
	{NetworkFenceKind, k8s, Rebuildable},
	{CSIAddonsNodeKind, k8s, Rebuildable},
	{ClientProfileMappingKind, k8s, Rebuildable},
	// The one rook-ceph-operator-config ConfigMap.
	{ConfigMapKind, k8s, Rebuildable},
	// Every Node, reduced to its maintenance fields
	// (docs/specs/node-maintenance.md, criterion 42).
	{NodeKind, k8s, Rebuildable},
	// ceph-csi-operator CRs. Driver and OperatorConfig are re-tagged.
	{CephConnectionKind, k8s, Rebuildable},
	{ClientProfileKind, k8s, Rebuildable},
	{CSIDriverKind, k8s, Rebuildable},
	{CSIOperatorConfigKind, k8s, Rebuildable},
	// Operator Deployments re-tagged as virtual kinds. Watchers only emit
	// their deletions; upserts come from the full scan.
	{RookOperatorKind, k8s, Rebuildable},
	{CSIOperatorKind, k8s, Rebuildable},
	// Workload read model of the tracked namespaces.
	{DeploymentKind, k8s, Rebuildable},
	{DaemonSetKind, k8s, Rebuildable},
	{PodKind, k8s, Rebuildable},

	// Kubernetes Events timeline: append-only history no scan reproduces.
	{KubernetesEventKind, SourceEvents, DurableUntilACK},

	// Capacity census. The API records it before product ingestion.
	{capacitywire.ClusterKind, SourceCapacity, Rebuildable},

	// Legacy names with no current producer. Earlier agents streamed
	// Namespace. The RADOS legacy names are the table's LegacyKinds.
	{"Namespace", 0, Rebuildable},
	// Collected by earlier agents; the API never processed it.
	{"ceph_mds_stat", 0, Rebuildable},
	// Sent by earlier agents beside their daemon dump, one per daemon. The
	// API's dump processors write those rows from the dump itself.
	{"CephOsd", 0, Rebuildable},
	{"CephMon", 0, Rebuildable},
	{"CephMgr", 0, Rebuildable},
}, radosCatalog()...)

var kindIndex = func() map[string]KindSpec {
	index := make(map[string]KindSpec, len(kindCatalog))
	for _, spec := range kindCatalog {
		index[spec.Kind] = spec
	}
	return index
}()

// Kinds returns a copy of the catalog, sorted by kind.
func Kinds() []KindSpec {
	out := slices.Clone(kindCatalog)
	slices.SortFunc(out, func(a, b KindSpec) int { return strings.Compare(a.Kind, b.Kind) })
	return out
}

// LookupKind returns the catalog entry for kind.
func LookupKind(kind string) (KindSpec, bool) {
	spec, ok := kindIndex[kind]
	return spec, ok
}

// IsDurableKind reports whether the catalog classes kind as DurableUntilACK.
// Unknown and legacy kinds are not durable.
func IsDurableKind(kind string) bool {
	spec, ok := kindIndex[kind]
	return ok && !spec.Legacy() && spec.Durability == DurableUntilACK
}
