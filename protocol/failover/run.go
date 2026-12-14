package failover

import "time"

// Run phases, the column mirroring_failover_runs.phase.
const (
	PhaseRunning = "running"
	PhaseWaiting = "waiting"
	PhaseStopped = "stopped"
	PhaseEnded   = "ended"
)

// Run outcomes.
const (
	RunSucceeded = "succeeded"
	RunFailed    = "failed"
	RunAborted   = "aborted"
)

// Stop codes of a run (criteria 20, 24, 27, 30, 34), each its own.
const (
	StopInUse            = "in_use"
	StopDemotionPending  = "demotion_pending"
	StopPromotionPending = "promotion_pending"
	StopResyncPending    = "resync_pending"
	StopFencePending     = "fence_pending"
	StopFenceRefused     = "fence_refused"
	StopPermissionLost   = "permission_lost"
	StopGitOps           = "gitops_planned"
	StopDisconnected     = "agent_disconnected"
	StopCapability       = "capability_missing"
	StopStepRefused      = "step_refused"
	StopStepFailed       = "step_failed"
	StopStepUncertain    = "step_uncertain"
	StopPeerStillPrimary = "peer_still_primary"
	// StopAgentChanged: a cluster of the run is now served by another agent
	// than the one the run was started, and authorized, on.
	StopAgentChanged = "agent_changed"
	// StopClusterReplaced: a cluster of the run is not the one it was
	// approved on any more (another FSID or CephCluster UID).
	StopClusterReplaced = "cluster_replaced"
)

// Step statuses.
const (
	StepPending   = "pending"
	StepSent      = "sent"
	StepSucceeded = "succeeded"
	StepRefused   = "refused"
	StepFailed    = "failed"
	StepUncertain = "uncertain"
)

// Step is one command a run sends, or one wait, with its outcome (criterion 34).
type Step struct {
	Index int    `json:"index"`
	Name  string `json:"name"`
	Side  string `json:"side"`
	// Action is the agent action a command step sends; "" for a wait.
	Action    string     `json:"action,omitempty"`
	CommandID string     `json:"command_id,omitempty"`
	Status    string     `json:"status"`
	Code      string     `json:"code,omitempty"`
	Message   string     `json:"message,omitempty"`
	Attempts  int        `json:"attempts,omitempty"`
	StartedAt *time.Time `json:"started_at,omitempty"`
	EndedAt   *time.Time `json:"ended_at,omitempty"`
}

// RunClaim is one claim a run acts on, with what the run learnt of it.
type RunClaim struct {
	Name     string          `json:"name"`
	ClaimUID string          `json:"claim_uid,omitempty"`
	Recovery *RecoveryRecord `json:"recovery,omitempty"`
	Spec     *ClaimSpec      `json:"spec,omitempty"`
	// SourceReplicationUID and TargetReplicationUID are the claim's
	// replications on the side giving it up and the side taking it over.
	SourceReplicationUID string `json:"source_replication_uid,omitempty"`
	TargetReplicationUID string `json:"target_replication_uid,omitempty"`
	// Resync says a failback's approval named the claim.
	Resync bool `json:"resync,omitempty"`
	// Promoted says the standby's replication of the claim is already set to
	// primary: the agent answered so to the run's promote, or the stored
	// facts show it after one was sent. A promote sent again leaves it as it
	// is, so the claim's demotion is not read or proven again (criterion 24).
	Promoted bool `json:"promoted,omitempty"`
}

// RunFence is the fence a failover made.
type RunFence struct {
	Side  string   `json:"side"`
	Name  string   `json:"name"`
	UID   string   `json:"uid,omitempty"`
	CIDRs []string `json:"cidrs,omitempty"`
	// Result is the fence's status.result as the agent last answered it.
	Result string `json:"result,omitempty"`
	// Confirmed binds the successful observation to the original Fenced specification.
	Confirmed bool `json:"confirmed,omitempty"`
	// Revoked is permanent for this run: an older inventory read cannot reinstate its fence.
	Revoked bool `json:"revoked,omitempty"`
	// Observed says the stored facts have shown the fence, by name and UID: a fence missing from them after that is
	// gone, before it the inventory has not reported it yet (criterion 27).
	Observed bool `json:"observed,omitempty"`
}

// Run is one action of a group with its steps (D10). Its JSON, without the
// columns, is the state column of mirroring_failover_runs.
type Run struct {
	ID             string     `json:"-"`
	OrganizationID string     `json:"-"`
	Key            GroupKey   `json:"-"`
	Home           ClusterRef `json:"home"`
	Peer           ClusterRef `json:"peer"`
	Action         string     `json:"-"`
	Actor          string     `json:"-"`
	// Approval as the POST carried it, without the review token.
	Approval  Approval `json:"-"`
	Statement string   `json:"-"`
	Interval  string   `json:"interval,omitempty"`
	// ClassHash says protect names the replication class with ClassName: both clusters' agents advertised
	// CapabilityClassHash when the run started. False (and every run stored before it) is LegacyClassName
	// (criterion 17).
	ClassHash bool `json:"class_hash,omitempty"`
	// Source and Target are the plan's (home or peer).
	Source string     `json:"source,omitempty"`
	Target string     `json:"target,omitempty"`
	Claims []RunClaim `json:"claims"`
	Steps  []Step     `json:"steps"`
	Fence  *RunFence  `json:"fence,omitempty"`
	// PromoteSent says a promote reached the target (abort is refused after it).
	PromoteSent bool `json:"promote_sent,omitempty"`
	// Images are the latest live image reads of each side, by claim.
	Images map[string][]ImageState `json:"images,omitempty"`
	// ImagesAt is when each side's read in Images was answered, and
	// ImagesLast the side whose read was answered last: a relocate promotes
	// only on a read of the active side that is recent (criterion 22).
	ImagesAt   map[string]time.Time `json:"images_at,omitempty"`
	ImagesLast string               `json:"images_last,omitempty"`
	Consumers  []Consumer           `json:"consumers,omitempty"`
	WaitSince  *time.Time           `json:"wait_since,omitempty"`
	// PromotedAt is when a failover's promote was answered (the failback's
	// discard window starts there).
	PromotedAt *time.Time `json:"promoted_at,omitempty"`
	Phase      string     `json:"-"`
	Outcome    string     `json:"-"`
	StopCode   string     `json:"-"`
	Message    string     `json:"-"`
	Version    int64      `json:"-"`
	CreatedAt  time.Time  `json:"-"`
	UpdatedAt  time.Time  `json:"-"`
	EndedAt    *time.Time `json:"-"`
}

// Command is what the next step sends: an action of mirror_failover_request to
// one side's agent.
type Command struct {
	Side   string
	Action string
	Input  Input
}

// Decision is what a run does next.
type Decision struct {
	// Step is the index of the step the decision is about.
	Step int
	// Send is the command to send, nil when none.
	Send *Command
	// Wait is how long to wait before the next pass, when the run waits.
	Wait time.Duration
	// Stop stops the run at its step with a code and a message.
	Stop        string
	StopMessage string
	// End ends the run with an outcome.
	End string
	// Advance says the wait at Step is satisfied: Apply marks it succeeded.
	Advance bool
	// Reopen says the wait at Step, which had held, no longer does: Apply
	// opens it again without its reads, and the run goes back to it after
	// Wait (criterion 22).
	Reopen bool
	// CommandID is the ID a send must reuse (a replay after Settle); empty
	// for a first send, when the worker makes one.
	CommandID string
}
