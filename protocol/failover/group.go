package failover

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
)

// Group states (Group states table). The first that holds is the group's.
const (
	GroupInProgress  = "in_progress"
	GroupFailedOver  = "failed_over"
	GroupSplit       = "split"
	GroupUnknown     = "unknown"
	GroupDegraded    = "degraded"
	GroupPartial     = "partial"
	GroupUnprotected = "unprotected"
	GroupProtected   = "protected"
)

// GroupStates is every state, in the table's order.
var GroupStates = []string{GroupInProgress, GroupFailedOver, GroupSplit, GroupUnknown, GroupDegraded, GroupPartial,
	GroupUnprotected, GroupProtected}

// Sides of a group.
const (
	SideHome = "home"
	SidePeer = "peer"
)

// Other is the side that is not s.
func Other(s string) string {
	if s == SideHome {
		return SidePeer
	}
	return SideHome
}

// Claim coverage (criterion 7).
const (
	CoverageCovered       = "covered"
	CoverageCoverable     = "coverable"
	CoverageNoVolume      = "no_volume"
	CoverageNotRBD        = "not_rbd"
	CoverageNotMirrored   = "not_mirrored"
	CoverageOtherPeer     = "other_peer"
	CoverageOutsideCefiro = "replicated_outside_cefiro"
)

// GroupKey names a group: its home cluster, its namespace and its peer cluster.
type GroupKey struct {
	HomeClusterID string
	Namespace     string
	PeerClusterID string
}

// VisibleID is the group identifier shared by navigation, list cursors and fleet signals.
// A peer outside the caller's scope has a stable opaque suffix.
func (k GroupKey) VisibleID(peerInScope bool) string {
	peer := k.PeerClusterID
	if !peerInScope {
		sum := sha256.Sum256([]byte("cefiro-failover-peer:" + peer))
		peer = "peer-" + hex.EncodeToString(sum[:12])
	}
	return k.HomeClusterID + ":" + k.Namespace + ":" + peer
}

// ClusterRef names a side of a group in a read.
type ClusterRef struct {
	AgentID   string
	ClusterID string
	Name      string
	FSID      string
	ProjectID string
	// UID is the CephCluster's metadata.uid: with the FSID it tells the
	// cluster a run was approved on from one recreated under the same name.
	UID string
}

// ReplacedBy says the stored cluster is no longer the one ref names: its FSID
// or its UID differs (a ref of a run stored before it kept the UID compares
// the FSID only).
func (r ClusterRef) ReplacedBy(c ClusterFacts) bool {
	return (r.FSID != "" && c.FSID != r.FSID) || (r.UID != "" && c.UID != r.UID)
}

// Group is one failover group as the reads show it (criteria 5 to 8).
type Group struct {
	Key       GroupKey
	Label     string
	Namespace string
	Home      ClusterRef
	Peer      ClusterRef
	// Active is the side whose Cefiro replications are primary now; the home
	// when there are none.
	Active string
	State  string
	// Reasons are the facts that make the state hold, English sentences.
	Reasons    []string
	Claims     []ClaimRow
	Covered    int
	NotCovered int
	// OldestSync is the oldest lastSyncTime of the covered claims; WorstLag
	// the largest image lag in seconds.
	OldestSync *time.Time
	WorstLag   *int64
	Stale      bool
	// ReplicationFaults are the replications of the group that are a fault (ReplicationFault); the state, the
	// relocate plan and the alerts all read this one list.
	ReplicationFaults []ReplicationFault
	OpenRun           *Run
	LastRun           *Run
}

// ClaimRow is one claim of a group (criterion 8).
type ClaimRow struct {
	Name             string
	UID              string
	PersistentVolume string
	StorageClass     string
	Pool             string
	RadosNamespace   string
	Image            string
	Coverage         string
	// Replication is the claim's replication on the active side, Standby its
	// replication on the other side (nil when none).
	Replication *ReplicationFacts
	Standby     *ReplicationFacts
	// PrimaryOn is home, peer, both or "" (from the image reports).
	PrimaryOn    string
	LastSyncedAt *time.Time
	LagSeconds   *int64
	Recovery     *RecoveryRecord
}

// ClusterIndex is what group discovery needs of one cluster of the
// organization: its identity and, by namespace, the pools its claims use and
// the group labels of its Cefiro replications.
type ClusterIndex struct {
	ClusterID string
	FSID      string
	// AgentID is the agent that serves the cluster: two clusters of one agent
	// are in one Kubernetes cluster and never form a group.
	AgentID string
	// PulledBy are, by Ceph pool name, the FSIDs of the clusters that pull it.
	PulledBy   map[string][]string
	Namespaces map[string]NamespaceIndex
}

// NamespaceIndex is one namespace of a ClusterIndex.
type NamespaceIndex struct {
	// ClaimPools are the pools of the namespace's claims on an RBD StorageClass.
	ClaimPools []string
	// GroupLabels are the group labels of the namespace's Cefiro replications.
	GroupLabels []string
}
