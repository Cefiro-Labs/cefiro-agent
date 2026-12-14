package failover

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Group actions a member may POST (Flow).
const (
	GroupProtect   = "protect"
	GroupUnprotect = "unprotect"
	GroupRelocate  = "relocate"
	GroupFailover  = "failover"
	GroupFailback  = "failback"
	GroupResume    = "resume"
	GroupAbort     = "abort"
)

// GroupActions is every action of the group route.
var GroupActions = []string{GroupProtect, GroupUnprotect, GroupRelocate, GroupFailover, GroupFailback, GroupResume, GroupAbort}

// RunActions are the actions that start a run (resume and abort act on one).
var RunActions = []string{GroupProtect, GroupUnprotect, GroupRelocate, GroupFailover, GroupFailback}

// NeedsConfigure reports whether an action needs configure on both agents
// (D11): failover and failback can discard writes.
func NeedsConfigure(action string) bool { return action == GroupFailover || action == GroupFailback }

// Blocker codes of a plan (criteria 3, 12, 16, 19, 25 and the Flow), each its own.
const (
	BlockCSIAddonsMissing          = "csi_addons_missing"
	BlockSidecarOff                = "csi_addons_sidecar_off"
	BlockOMapGeneratorOff          = "omap_generator_off"
	BlockPoolIDUnknown             = "pool_id_unknown"
	BlockRunOpen                   = "run_open"
	BlockGitOps                    = "gitops_planned"
	BlockPolicyUnreadable          = "management_policy_unreadable"
	BlockAgentDisconnected         = "agent_disconnected"
	BlockCapabilityMissing         = "capability_missing"
	BlockClaimNotCoverable         = "claim_not_coverable"
	BlockTooManyClaims             = "too_many_claims"
	BlockNoClaims                  = "no_claims"
	BlockPoolModeNotImage          = "pool_mode_not_image"
	BlockReverseNotPaired          = "reverse_not_paired"
	BlockNotProtected              = "not_protected"
	BlockStandbyClassMissing       = "standby_class_missing"
	BlockReplicationSecretMismatch = "replication_secret_mismatch" // #nosec G101 -- public plan blocker code for mismatched Secret references.
	// BlockStandbyDriverMismatch is a standby StorageClass of the claim's name that another driver provisions.
	BlockStandbyDriverMismatch = "standby_driver_mismatch"
	BlockStandbyClaim          = "standby_claim_conflict"
	BlockRecoveryMissing       = "recovery_record_missing"
	BlockUseRelocate           = "use_relocate"
	BlockFailoverNotOffered    = "failover_not_offered"
	BlockNotSplit              = "not_split"
	BlockStateForbids          = "state_forbids"
	BlockObservationStale      = "observation_stale"
	BlockNoRun                 = "no_run"
	BlockRunNotStopped         = "run_not_stopped"
	BlockAbortTooLate          = "abort_too_late"
	BlockInterval              = "invalid_interval"
	BlockStepUnsettled         = "step_unsettled"
	BlockUnknownAction         = "unknown_action"
)

// Blocker is one reason an action cannot run.
type Blocker struct {
	Code    string
	Message string
	// Claim names the claim the blocker is about, when it is one claim's.
	Claim string
	// Side names the cluster the blocker is about (home or peer), when one.
	Side string
}

// Approval kinds (criterion 14).
const (
	ApprovalToken     = "token"
	ApprovalNamespace = "namespace"
	ApprovalFailover  = "failover"
	ApprovalFailback  = "failback"
)

// Guards of a failover (D7).
const (
	GuardFence     = "fence"
	GuardStatement = "statement"
)

// ApprovalSpec says what the approval of an action needs.
type ApprovalSpec struct {
	Kind string
	// Expect is the text to type: the namespace, or the active cluster's name.
	Expect string
	// Guards are the guards a failover may choose, fence first when offered.
	Guards []string
	// Statement is the statement of D7, to be typed as shown.
	Statement string
	// Word is failback's word, discard.
	Word string
}

// PlanStep is one step the run would take.
type PlanStep struct {
	Side   string
	Action string
	Detail string
}

// LossWindow is, for one claim, the window of writes an action loses or
// discards (criteria 26 and 29).
type LossWindow struct {
	Claim        string
	LastSyncedAt *time.Time
	// Seconds is the window's length from LastSyncedAt (failover) or from the
	// failover's promote (failback) to now; nil when unknown.
	Seconds *int64
}

// PlanRequest is what a plan read or a POST asks for.
type PlanRequest struct {
	Action string
	// Interval is protect's; DefaultInterval when empty.
	Interval string
}

// Plan is the plan of one action of a group (criterion 10).
type Plan struct {
	Action   string
	CanRun   bool
	Blockers []Blocker
	Notes    []string
	Steps    []PlanStep
	Approval ApprovalSpec
	// Claims are the claims the run would touch; Resync those a failback may
	// resync (their images are split).
	Claims      []string
	Resync      []string
	LossWindows []LossWindow
	Interval    string
	// Source is the side that gives the claims up (relocate, failover) or
	// demotes (failback); Target the side that takes them over.
	Source string
	Target string
	// Supersedes is the open relocate a failover replaces: one stopped at
	// its demotion (criterion 25). Starting the failover ends it as failed.
	Supersedes  string
	ReviewToken string
}

// Approval is what a POST carries (criterion 14).
type Approval struct {
	ReviewToken string
	Typed       string
	Guard       string
	Statement   string
	Word        string
	// Claims are the claims a failback's approval names for resync.
	Claims []string
}

// CheckApproval answers "" when an approval matches its plan, or the 400
// message of criterion 14. The token is checked apart (409, criterion 13).
func CheckApproval(p Plan, a Approval) string {
	sp := p.Approval
	switch sp.Kind {
	case ApprovalToken:
		return ""
	case ApprovalNamespace:
		if sp.Expect == "" || strings.TrimSpace(a.Typed) != sp.Expect {
			return fmt.Sprintf("type the namespace %q to approve", sp.Expect)
		}
		return ""
	case ApprovalFailover:
		return checkFailoverApproval(sp, a)
	case ApprovalFailback:
		return checkFailbackApproval(p, sp, a)
	}
	return "the plan has no approval"
}

// checkFailoverApproval is CheckApproval for a failover.
func checkFailoverApproval(sp ApprovalSpec, a Approval) string {
	if sp.Expect == "" || strings.TrimSpace(a.Typed) != sp.Expect {
		return fmt.Sprintf("type the name of the active cluster %q to approve", sp.Expect)
	}
	if !slices.Contains(sp.Guards, a.Guard) {
		return "choose the fence or the statement of the plan"
	}
	if a.Guard == GuardStatement {
		if len(a.Statement) > MaxStatementBytes || strings.TrimSpace(a.Statement) != sp.Statement {
			return "type the statement exactly as the plan shows it"
		}
	}
	return ""
}

// checkFailbackApproval is CheckApproval for a failback.
func checkFailbackApproval(p Plan, sp ApprovalSpec, a Approval) string {
	if sp.Expect == "" || strings.TrimSpace(a.Typed) != sp.Expect {
		return fmt.Sprintf("type the namespace %q to approve", sp.Expect)
	}
	if strings.TrimSpace(a.Word) != sp.Word {
		return fmt.Sprintf("type the word %q to approve", sp.Word)
	}
	if len(a.Claims) == 0 {
		return "name the claims to resync"
	}
	seen := map[string]bool{}
	for _, c := range a.Claims {
		if seen[c] {
			return fmt.Sprintf("claim %s is named twice", c)
		}
		seen[c] = true
		if !slices.Contains(p.Resync, c) {
			return fmt.Sprintf("claim %s is not one the plan may resync", c)
		}
	}
	if len(seen) != len(p.Resync) {
		// An unnamed split claim would stay primary on the old active
		// cluster, so its fence could never be removed.
		return "name every claim the plan resyncs"
	}
	return ""
}
