// Package nodemaint is the wire contract of node maintenance between the agent
// and the API: the actions, the phases, the status the agent answers and the
// Ceph facts its inspection reads (docs/specs/node-maintenance.md).
package nodemaint

import (
	"errors"
	"time"
)

const (
	// Protocol is the version of Status and of the agent's journal.
	Protocol = 1
	// Capability is advertised by an agent whose node maintenance executor is
	// configured (criterion 25); the API sends no command to an agent without
	// it (criterion 33).
	Capability = "node-maintenance-v1"

	// MarkerAnnotation holds the operation ID on the node while Cefiro holds its
	// cordon; SinceAnnotation the RFC 3339 time of the cordon.
	MarkerAnnotation = "cefiro.io/node-maintenance"
	SinceAnnotation  = "cefiro.io/node-maintenance-since"

	// The journal: one per agent identity, in the agent's own namespace.
	JournalConfigMap = "cefiro-node-maintenance"
	JournalKey       = "state.json"
	MaxJournalBytes  = 256 << 10

	// InspectOperation is the read-only admin operation that returns CephFacts.
	InspectOperation = "node_maintenance_inspect"

	MaxEvictionsPerStep = 10
	MaxNodePods         = 2000
	MaxBudgets          = 5000
	ListPageSize        = 500
	// SettleObservations bounds the settling waits (criterion 18).
	SettleObservations = 40
	// ProgressLimit stops cordoning or draining without progress (criterion 17).
	ProgressLimit = 15 * time.Minute
	// HoldWait bounds settling's wait for Rook's hold, timed from the first
	// observation with every OSD of the node down and no placement group
	// inactive (D7, criterion 43). It is six times Rook's 30-second re-check
	// and leaves 7 of Ceph's 10 minutes before the OSDs are marked out.
	HoldWait = 3 * time.Minute
	// MaxListed bounds the names a blocker lists before "and N more".
	MaxListed = 10

	// DefaultPGHealthyRegex is Rook's default for
	// spec.disruptionManagement.pgHealthyRegex.
	DefaultPGHealthyRegex = `^active(\+(clean|deep|scrubbing|snaptrim|snaptrim_wait))+$`
	// DefaultOSDMaintenanceTimeoutMinutes is Rook's default osdMaintenanceTimeout.
	DefaultOSDMaintenanceTimeoutMinutes = 30
)

// Actions of NodeMaintenanceRequest.
const (
	ActionStatus = "status"
	ActionStart  = "start"
	ActionStep   = "step"
	ActionFinish = "finish"
	ActionResume = "resume"
	ActionCancel = "cancel"
)

// Phases. Idle, Blocked and Startable belong to answers without an operation.
const (
	PhaseIdle       = "idle"
	PhaseBlocked    = "blocked"
	PhaseStartable  = "startable"
	PhaseCordoning  = "cordoning"
	PhaseDraining   = "draining"
	PhaseSettling   = "settling"
	PhaseReady      = "ready"
	PhaseRestoring  = "restoring"
	PhaseRecovering = "recovering"
	PhaseComplete   = "complete"
	PhaseCancelling = "cancelling"
	PhaseCancelled  = "cancelled"
)

// Drain groups (docs/specs/node-maintenance.md#drain-groups).
const (
	GroupWorkloads = 1
	GroupServices  = 2
	GroupManagers  = 3
	GroupOSDs      = 4
	GroupMonitors  = 5
)

// Daemon verdicts of the plan.
const (
	VerdictOK     = "ok"
	VerdictBlocks = "blocks"
	VerdictNote   = "note"
)

// ValidAction reports whether action is one the agent executes.
func ValidAction(action string) bool {
	switch action {
	case ActionStatus, ActionStart, ActionStep, ActionFinish, ActionResume, ActionCancel:
		return true
	}
	return false
}

// HasOperation reports whether phase belongs to a journaled operation.
func HasOperation(phase string) bool {
	switch phase {
	case PhaseCordoning, PhaseDraining, PhaseSettling, PhaseReady, PhaseRestoring, PhaseRecovering,
		PhaseComplete, PhaseCancelling, PhaseCancelled:
		return true
	}
	return false
}

// Terminal reports whether phase ends its operation.
func Terminal(phase string) bool { return phase == PhaseComplete || phase == PhaseCancelled }

// Running reports whether phase is an operation that is not over.
func Running(phase string) bool { return HasOperation(phase) && !Terminal(phase) }

// Status is the agent's answer to every action: the plan of a node when no
// operation runs, else the operation. It holds no pod spec and no secret.
type Status struct {
	Protocol        int    `json:"protocol"`
	ClusterUID      string `json:"cluster_uid"`
	OperationID     string `json:"operation_id,omitempty"`
	ResourceVersion string `json:"resource_version,omitempty"`
	Phase           string `json:"phase"`
	// Node is the planned or maintained node; nil for an idle answer.
	Node *NodeState `json:"node,omitempty"`
	// CanStart and ReviewToken belong to a plan (criterion 11).
	CanStart    bool     `json:"can_start"`
	ReviewToken string   `json:"review_token,omitempty"`
	Blockers    []string `json:"blockers"`
	Notes       []string `json:"notes"`
	// Daemons are the Ceph daemons on the node with Ceph's verdict on stopping
	// them.
	Daemons []Daemon `json:"daemons"`
	// Groups are the pods the drain evicts, by group and namespace; Staying
	// the DaemonSet and static pods it leaves.
	Groups  []PodGroup `json:"groups"`
	Staying []PodRef   `json:"staying"`
	Drain   *Drain     `json:"drain,omitempty"`
	Hold    *Hold      `json:"hold,omitempty"`
	// Missing says, while recovering, what is not back yet (criterion 26).
	Missing []string `json:"missing"`
	Message string   `json:"message,omitempty"`
	// Times are RFC 3339, from the agent's clock.
	StartedAt string `json:"started_at,omitempty"`
	ReadyAt   string `json:"ready_at,omitempty"`
	UpdatedAt string `json:"updated_at,omitempty"`
	// LastOperationID and LastPhase name the journal a plan or an idle answer
	// stands in for, so the API can settle that operation's reservation
	// (criterion 30). Never persisted.
	LastOperationID string `json:"last_operation_id,omitempty"`
	LastPhase       string `json:"last_phase,omitempty"`
}

// Normalize turns the lists left null into empty ones, so every answer carries
// arrays. The agent normalizes what it answers and the API what it receives:
// one function, so the two never disagree on which lists those are.
func (s *Status) Normalize() *Status {
	if s.Blockers == nil {
		s.Blockers = []string{}
	}
	if s.Notes == nil {
		s.Notes = []string{}
	}
	if s.Daemons == nil {
		s.Daemons = []Daemon{}
	}
	if s.Groups == nil {
		s.Groups = []PodGroup{}
	}
	if s.Staying == nil {
		s.Staying = []PodRef{}
	}
	if s.Missing == nil {
		s.Missing = []string{}
	}
	if s.Drain != nil && s.Drain.Deferred == nil {
		s.Drain.Deferred = []Deferral{}
	}
	return s
}

// NodeState is the node of a plan or an operation.
type NodeState struct {
	Name   string `json:"name"`
	UID    string `json:"uid"`
	BootID string `json:"boot_id"`
	Ready  bool   `json:"ready"`
	// WasUnschedulable is the node's spec.unschedulable before the cordon,
	// which a restore writes back.
	WasUnschedulable bool `json:"was_unschedulable"`
	// Rebooted: the boot ID differs from the one recorded at the cordon.
	Rebooted      bool   `json:"rebooted"`
	FailureDomain string `json:"failure_domain,omitempty"`
}

// Daemon is one Ceph daemon on the node.
type Daemon struct {
	// Type is osd, mon, mgr, mds or rgw.
	Type    string `json:"type"`
	ID      string `json:"id"`
	Pod     string `json:"pod"`
	Verdict string `json:"verdict"`
	Reason  string `json:"reason,omitempty"`
}

// PodGroup is one drain group of the plan.
type PodGroup struct {
	Group      int             `json:"group"`
	Namespaces []NamespacePods `json:"namespaces"`
}

// NamespacePods counts a group's pods of one namespace; EmptyDir those with an
// emptyDir volume, whose scratch data goes.
type NamespacePods struct {
	Namespace string `json:"namespace"`
	Pods      int    `json:"pods"`
	EmptyDir  int    `json:"empty_dir"`
}

// PodRef names a pod and why it is listed.
type PodRef struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Reason    string `json:"reason,omitempty"`
}

// Drain is the progress of draining.
type Drain struct {
	// Group is the group being evicted (0 before the first eviction).
	Group       int        `json:"group"`
	Evicted     int        `json:"evicted"`
	Remaining   int        `json:"remaining"`
	Terminating int        `json:"terminating"`
	Deferred    []Deferral `json:"deferred"`
}

// Deferral is a pod whose eviction a disruption budget refused (429).
type Deferral struct {
	Pod    string `json:"pod"`
	Budget string `json:"budget,omitempty"`
}

// Hold is Rook's noout on the node's failure domain (D2).
type Hold struct {
	FailureDomain  string `json:"failure_domain,omitempty"`
	Present        bool   `json:"present"`
	TimeoutMinutes int    `json:"timeout_minutes"`
	// ReleasesAt estimates when Rook lifts it: the time the node's first OSD
	// stopped plus TimeoutMinutes.
	ReleasesAt string `json:"releases_at,omitempty"`
}

// Error is the agent's own refusal. NotStarted is set only for a refusal
// proven to precede any write (criterion 24).
type Error struct {
	Message    string
	NotStarted bool
}

func (e *Error) Error() string { return e.Message }

// NotStarted reports whether err is a refusal that preceded any write.
func NotStarted(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.NotStarted
}

// InspectRequest is the argument of InspectOperation: the node's daemons and
// the PG pattern counted as healthy.
type InspectRequest struct {
	OSDs []int    `json:"osds"`
	Mons []string `json:"mons"`
	MDS  []string `json:"mds"`
	// MonitorQuorumOnly inspects one monitor for a Kubernetes disruption. It reads
	// quorum membership and the veto for a voting monitor, without querying unrelated daemons.
	MonitorQuorumOnly bool `json:"monitor_quorum_only,omitempty"`
	// PGHealthyRegex defaults to DefaultPGHealthyRegex.
	PGHealthyRegex string `json:"pg_healthy_regex,omitempty"`
}

// CephFacts is what InspectOperation reads, in one connection.
type CephFacts struct {
	// Health is HEALTH_OK, HEALTH_WARN or HEALTH_ERR; Checks the codes of the
	// unmuted checks.
	Health string   `json:"health"`
	Checks []string `json:"checks"`
	// OSDOkToStop is `osd ok-to-stop` of every requested OSD in one call; nil
	// when none was requested.
	OSDOkToStop *Verdict `json:"osd_ok_to_stop,omitempty"`
	// MonOkToStop is `mon ok-to-stop` of every requested monitor; nil when none.
	MonOkToStop *Verdict `json:"mon_ok_to_stop,omitempty"`
	// MDSOkToStop is `mds ok-to-stop` per requested MDS daemon.
	MDSOkToStop map[string]Verdict `json:"mds_ok_to_stop,omitempty"`
	// OSDs is every OSD of the OSD map.
	OSDs []OSDState `json:"osds"`
	// HoldBuckets are the CRUSH ancestors of the requested OSDs that carry
	// noout in the OSD map's crush_node_flags; HostBucket the CRUSH host of
	// the first requested OSD.
	HoldBuckets []string `json:"hold_buckets"`
	HostBucket  string   `json:"host_bucket,omitempty"`
	// PGs counts every placement group, the inactive ones and the ones whose
	// state does not match the healthy pattern.
	PGs       int `json:"pgs"`
	Inactive  int `json:"inactive"`
	Unhealthy int `json:"unhealthy"`
	// InactivePGs names up to MaxListed inactive PGs.
	InactivePGs []string `json:"inactive_pgs"`
	// MonMap and Quorum name the monitors.
	MonMap []string `json:"mon_map"`
	Quorum []string `json:"quorum"`
	// MgrActive is the active manager; MgrStandbys how many standbys are up.
	MgrActive   string `json:"mgr_active,omitempty"`
	MgrStandbys int    `json:"mgr_standbys"`
}

// Verdict is Ceph's answer to an ok-to-stop question.
type Verdict struct {
	OK bool `json:"ok"`
	// Detail is Ceph's own text when it refused, at most 256 characters.
	Detail string `json:"detail,omitempty"`
	// BadPGs names the PGs `osd ok-to-stop` says would become inactive, at
	// most MaxListed; More counts the rest. Remaining is how many monitors a
	// mon verdict leaves in quorum.
	BadPGs    []string `json:"bad_pgs,omitempty"`
	More      int      `json:"more,omitempty"`
	Remaining int      `json:"remaining,omitempty"`
}

// OSDState is one OSD of the OSD map.
type OSDState struct {
	ID int  `json:"id"`
	Up bool `json:"up"`
	In bool `json:"in"`
}
