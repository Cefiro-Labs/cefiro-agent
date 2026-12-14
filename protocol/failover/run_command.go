package failover

import (
	"fmt"
	"slices"
	"time"
)

// buildCommand is the command a pending step sends. A non-empty why says the
// step is not sent: a hard one stops the run, a soft one waits.
func buildCommand(r Run, f Facts, st Step) (cmd *Command, why string, soft bool) {
	label := f.groupValue()
	src, tgt := r.Source, r.Target
	srcReps, tgtReps := f.side(src).cefiroReps(label), f.side(tgt).cefiroReps(label)
	cmd = &Command{Side: st.Side, Action: st.Action, Input: Input{Protocol: Protocol}}
	switch st.Name {
	case stepPrepareStandby, stepProtect:
		why = cmdProtect(r, f, st, cmd)
	case stepUnprotect, stepUnprotectSide:
		why = cmdUnprotect(r, st, cmd)
	case stepConsumers, stepFence:
		why = cmdConsumers(r, f, st, cmd)
	case stepCheckStandby, stepRecover:
		cmd.Input.DryRun = st.Name == stepCheckStandby
		cmd.Input.Claims = claimInputs(r, f, st.Side, func(rc RunClaim, c *ClaimInput) {
			c.ClaimUID = liveClaimUID(f, tgt, rc.Name, "")
			c.Recovery, c.Spec = rc.Recovery, rc.Spec
		})
	case stepDemote:
		cmd.Input.State = StateSecondary
		cmd.Input.Claims = claimInputs(r, f, src, func(rc RunClaim, c *ClaimInput) {
			c.ClaimUID = liveClaimUID(f, src, rc.Name, rc.ClaimUID)
			c.ReplicationUID = rc.SourceReplicationUID
			if rep, ok := srcReps[rc.Name]; ok && c.ReplicationUID == "" {
				c.ReplicationUID = rep.UID
			}
		})
	case stepPromote:
		why, soft = cmdPromote(r, f, cmd, srcReps, tgtReps)
	case stepRestore:
		why = cmdRestore(r, f, st, cmd)
	case stepResync:
		why = cmdResync(r, f, st, cmd)
	case stepUnfence:
		why, soft = cmdUnfence(r, st, cmd, srcReps)
	default:
		why = "unknown step " + st.Name
	}
	if why != "" {
		return nil, why, soft
	}
	if r.Action == GroupFailback && st.Name == stepDemote {
		cmd.Input.State = StateSecondary
	}
	return cmd, "", false
}

// cmdProtect fills the command of a prepare-standby or protect step; a
// non-empty answer is the reason the step is refused.
func cmdProtect(r Run, f Facts, st Step, cmd *Command) string {
	if r.Action != GroupProtect || st.Side == "" {
		return "protect steps belong to a protect run"
	}
	in, perr := protectInput(r, f, st.Side, st.Name == stepProtect)
	if perr != "" {
		return perr
	}
	cmd.Input = in
	return ""
}

// cmdUnprotect fills the command of an unprotect step: the replications of
// the active side, or the ones left on the standby, each by the UID the run
// recorded at its start.
func cmdUnprotect(r Run, st Step, cmd *Command) string {
	standby := st.Name == stepUnprotectSide
	side := r.Target
	if standby {
		side = r.Source
	}
	if r.Action != GroupUnprotect || st.Side != side {
		return "unprotect belongs to an unprotect run, on the active cluster or on the standby's leftovers"
	}
	for _, rc := range r.Claims {
		uid := unprotectUID(r, rc, standby)
		if uid == "" && !standby && unprotectUID(r, rc, true) == "" {
			return fmt.Sprintf("Claim %s has no recorded replication UID: nothing is deleted without one.", rc.Name)
		}
		if uid != "" {
			cmd.Input.Claims = append(cmd.Input.Claims, ClaimInput{Name: rc.Name, ClaimUID: rc.ClaimUID, ReplicationUID: uid})
		}
	}
	if len(cmd.Input.Claims) == 0 {
		return "No replication is recorded for this step: nothing is deleted without a UID."
	}
	return ""
}

// cmdConsumers fills the command of a consumers or fence step.
func cmdConsumers(r Run, f Facts, st Step, cmd *Command) string {
	if st.Name == stepFence && (r.Action != GroupFailover || st.Side != r.Source || r.Approval.Guard != GuardFence) {
		return "a fence is made only by a failover that chose it, on the old active cluster"
	}
	cmd.Input.Claims = claimInputs(r, f, st.Side, func(rc RunClaim, c *ClaimInput) {
		c.ClaimUID = liveClaimUID(f, st.Side, rc.Name, rc.ClaimUID)
	})
	return ""
}

// fenceObservation is what the source's stored NetworkFences say of the run's own fence before a forced promote
// (criterion 27): "" while they show it, by name and UID, Fenced and Succeeded. The agent's answer can bring
// Succeeded before the inventory reports the fence, so a fence the facts have never shown, or a row of its name with
// another UID reported before the wait ended, can be older inventory. A missing result of the original fence
// may arrive late. Wait until its result is established. A replacement recorded after the wait is contrary
// evidence even if the source disconnected before the worker read it.
func fenceObservation(r Run, f Facts) (gone, soft bool) {
	if r.Fence == nil || r.Fence.UID == "" {
		return true, false
	}
	var waitEnded *time.Time
	if st := r.step(stepWaitFence); st != nil {
		waitEnded = st.EndedAt
	}
	newer := func(fe FenceFacts) bool {
		return fe.ReportedAt != nil && waitEnded != nil && fe.ReportedAt.After(*waitEnded)
	}
	ownSeen, otherNewer := false, false
	for _, fe := range f.side(r.Source).Fences {
		switch {
		case fe.UID == r.Fence.UID:
			ownSeen = true
			if fe.changed() {
				return true, false // unfenced: whoever changed it, the fence no longer holds
			}
			if fe.Confirmed() {
				return false, false
			}
			if newer(fe) {
				// Persistence time cannot order an empty result relative to an agent's live confirmation.
				return true, fe.Result == ""
			}
		case fe.Name == r.Fence.Name && newer(fe):
			otherNewer = true
		}
	}
	switch {
	case otherNewer:
		return true, false // replaced
	case !f.side(r.Source).Agent.Connected:
		return false, false // the offline inventory alone cannot establish absence
	case ownSeen:
		return true, true // its own fence, reported before the wait ended without Succeeded yet
	case r.Fence.Observed:
		return true, false // once observed, now gone
	}
	return true, true // never observed: the inventory has not reported it yet
}

// cmdPromote fills the command of a promote step.
func cmdPromote(r Run, f Facts, cmd *Command, srcReps, tgtReps map[string]ReplicationFacts) (string, bool) {
	if r.Action == GroupRelocate && !demotionHolds(r, f) {
		return "The run's live reads do not show, recently enough, every demotion received.", false
	}
	guarded := (r.Approval.Guard == GuardFence && fenceHeld(r)) || (r.Approval.Guard == GuardStatement && r.Statement != "")
	if r.Action == GroupFailover && !guarded {
		return "A forced promote needs the confirmed fence or the operator's statement; this failover needs a new approval.", false
	}
	if r.Action == GroupFailover && r.Approval.Guard == GuardFence {
		if gone, soft := fenceObservation(r, f); soft {
			return fmt.Sprintf("Waiting for the inventory of %s to report the fence this failover made before the promote.", f.label(r.Source)), true
		} else if gone {
			// The approval rested on the fence: with the source still connected, a fence that is gone or replaced may
			// let it write again, and the operator's earlier word is not a statement for this promote (criterion 27).
			return fmt.Sprintf("The fence this failover made on %s is gone or was replaced before the promote, according to its recorded inventory. Nothing was promoted: a failover needs a new approval.", f.label(r.Source)), false
		}
	}
	if r.Action != GroupRelocate && r.Action != GroupFailover {
		return "only a relocate or a failover promotes the standby", false
	}
	cmd.Input.State = StatePrimary
	cmd.Input.Force = r.Action == GroupFailover
	for _, rc := range r.Claims {
		ci := ClaimInput{Name: rc.Name, ClaimUID: liveClaimUID(f, r.Target, rc.Name, ""), ReplicationUID: rc.TargetReplicationUID, Recovery: rc.Recovery, Create: true}
		if r.Action == GroupRelocate {
			// The agent's guard proves the same demotion the wait did (criterion 22).
			ci.Demotion, _ = sourceDemotion(r, rc.Name)
		}
		if rep, ok := tgtReps[rc.Name]; ok {
			ci.ReplicationUID = rep.UID
			ci.Class = rep.Class
		}
		if ci.Class == "" {
			if rep, ok := srcReps[rc.Name]; ok {
				ci.Class = rep.Class
			}
		}
		if ci.Class == "" {
			return fmt.Sprintf("The replication class of claim %s is not known.", rc.Name), false
		}
		cmd.Input.Claims = append(cmd.Input.Claims, ci)
	}
	return "", false
}

// cmdRestore fills the command of a restore step.
func cmdRestore(r Run, f Facts, st Step, cmd *Command) string {
	if r.Action != GroupRelocate || r.PromoteSent || st.Side != r.Source {
		return "a restore is only for a relocate whose promote was never sent"
	}
	cmd.Input.State, cmd.Input.Restore = StatePrimary, true
	cmd.Input.Claims = claimInputs(r, f, r.Source, func(rc RunClaim, c *ClaimInput) {
		c.ClaimUID = liveClaimUID(f, r.Source, rc.Name, rc.ClaimUID)
		c.ReplicationUID = rc.SourceReplicationUID
	})
	return ""
}

// cmdResync fills the command of a resync step.
func cmdResync(r Run, f Facts, st Step, cmd *Command) string {
	if r.Action != GroupFailback || st.Side != r.Source || r.Source == r.Target {
		return "a resync goes only to the failback's source side"
	}
	cmd.Input.State = StateResync
	for _, rc := range r.Claims {
		if !rc.Resync || !slices.Contains(r.Approval.Claims, rc.Name) {
			continue
		}
		cmd.Input.Claims = append(cmd.Input.Claims, ClaimInput{Name: rc.Name, ClaimUID: liveClaimUID(f, r.Source, rc.Name, rc.ClaimUID), ReplicationUID: rc.SourceReplicationUID})
	}
	if len(cmd.Input.Claims) == 0 {
		return "the approval names no claim to resync"
	}
	return ""
}

// cmdUnfence fills the command of an unfence step; the second answer says the
// refusal is soft (the step waits).
func cmdUnfence(r Run, st Step, cmd *Command, srcReps map[string]ReplicationFacts) (string, bool) {
	if r.Action != GroupFailback || st.Side != r.Source || r.Fence == nil || r.Fence.UID == "" || r.Fence.Name == "" {
		return "unfence needs the fence of the last failover, by name and UID", false
	}
	for _, rep := range srcReps {
		if rep.StatusState != ReplicationStatusSecondary {
			return "The fenced cluster's replications are not all secondary yet.", true
		}
	}
	cmd.Input.FenceName, cmd.Input.FenceUID = r.Fence.Name, r.Fence.UID
	return "", false
}

// protectClassName is the replication class protect gives the group on both sides (criterion 17): the legacy
// cefiro-rbd-<interval> unless the run decided, when it started, that both agents take the hashed name (an agent
// built before it refuses any other name), or when the group's replications on the active side already name it (a
// group protected by an earlier build keeps its class); otherwise the name ClassName derives from the interval, the
// mode and the replication secrets of both sides, so that two groups whose secrets differ never share a class.
func protectClassName(r Run, f Facts, sc, osc StorageClassFacts) string {
	legacy := LegacyClassName(r.Interval)
	if !r.ClassHash {
		return legacy
	}
	if c, ok := f.side(r.Target).Classes[legacy]; ok && c.Cefiro {
		for _, rep := range f.side(r.Target).Replications {
			if rep.Class == legacy && slices.ContainsFunc(r.Claims, func(rc RunClaim) bool { return rc.Name == rep.Name }) {
				return legacy
			}
		}
	}
	return ClassName(r.Interval, MirroringModeSnapshot, SecretRef{sc.SecretNamespace, sc.SecretName}, SecretRef{osc.SecretNamespace, osc.SecretName})
}

// protectInput is the protect command of one side of a group: its replication
// class and client profile mapping, and, on the active side, the claims.
func protectInput(r Run, f Facts, side string, withClaims bool) (Input, string) {
	active := r.Target
	if conflicts := protectSecretBlockers(f, active, r.claimNames()); len(conflicts) > 0 {
		return Input{}, conflicts[0].Message
	}
	other := Other(side)
	s, o := f.side(side), f.side(other)
	label := f.groupValue()
	if label == "" {
		return Input{}, "the group has no label: a cluster has no valid FSID"
	}
	var sc StorageClassFacts
	pools := map[string]bool{}
	for k, rc := range r.Claims {
		c, ok := f.side(active).claim(rc.Name)
		if !ok {
			return Input{}, fmt.Sprintf("Claim %s is gone from the active cluster.", rc.Name)
		}
		asc, ok := f.side(active).StorageClasses[c.StorageClass]
		if !ok {
			return Input{}, fmt.Sprintf("StorageClass %s is gone from the active cluster.", c.StorageClass)
		}
		ssc, ok := s.StorageClasses[c.StorageClass]
		if !ok {
			return Input{}, fmt.Sprintf("%s has no StorageClass %s.", f.labelCap(side), c.StorageClass)
		}
		if k == 0 {
			sc = ssc
		}
		pools[asc.Pool] = true
	}
	if len(r.Claims) == 0 {
		return Input{}, "a protect run has no claim"
	}
	osc, ok := o.StorageClasses[sc.Name]
	if !ok {
		// The other side's class of the first claim's StorageClass name.
		c, _ := f.side(active).claim(r.Claims[0].Name)
		osc, ok = o.StorageClasses[c.StorageClass]
		if !ok {
			return Input{}, fmt.Sprintf("%s has no StorageClass %s.", f.labelCap(other), c.StorageClass)
		}
	}
	if sc.Provisioner == "" || !IsRBDDriver(sc.Provisioner) {
		return Input{}, "the StorageClass of the claims is not an RBD one"
	}
	in := Input{Protocol: Protocol,
		Class: &ClassInput{Name: protectClassName(r, f, sc, osc), Interval: r.Interval, Provisioner: sc.Provisioner,
			SecretName: sc.SecretName, SecretNamespace: sc.SecretNamespace},
		Mapping: &MappingInput{Name: MappingName(label), Namespace: s.Driver.Namespace,
			LocalClientProfile: sc.ClusterID, RemoteClientProfile: osc.ClusterID}}
	for _, pool := range sortedKeys(pools) {
		sp, ok1 := s.Pools[pool]
		op, ok2 := o.Pools[pool]
		if !ok1 || !ok2 || sp.PoolID == nil || op.PoolID == nil {
			return Input{}, fmt.Sprintf("Pool %s has no pool ID on both clusters.", pool)
		}
		in.Mapping.PoolIDs = append(in.Mapping.PoolIDs, [2]int{*sp.PoolID, *op.PoolID})
	}
	if withClaims {
		for _, rc := range r.Claims {
			in.Claims = append(in.Claims, ClaimInput{Name: rc.Name, ClaimUID: rc.ClaimUID})
		}
	}
	return in, ""
}
