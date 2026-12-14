package failover

import "fmt"

// ReplicationFault is one replication of a group that is a fault: the one rule the group's state, the relocate
// plan's `not_protected` refusal and the alert facts all read (criteria 6, 19 and 40).
type ReplicationFault struct {
	// Side is home or peer; Claim the claim it replicates; Name the replication's own name.
	Side, Claim, Name string
	// Reason completes "The replication of claim <Claim> on the <Side> side ...".
	Reason string
}

// replicationReason says why a replication is a fault, "" when it is not.
//
// CSI-Addons sets Degraded (and Resyncing) on every replication it demoted to Secondary, and keeps them there: that is
// its normal reading of a copy, not a fault, so on a Secondary it only counts while Ceph itself does not show the
// copy healthy. On any other replication Degraded is the fault. A resync that was asked for (spec.replicationState
// resync) and is not finished is one too: a copy that is being discarded and rebuilt is not a protection.
//
// img is the claim's image on the replication's own cluster, imgOK false when that cluster reports none. judged false
// says the observation the image comes from predates the group's last finished run, so it cannot tell yet whether
// the copy is healthy: a demoted Secondary is then not counted (the group reads unknown until a fresh observation).
func replicationReason(rep ReplicationFacts, img ImageFacts, imgOK, judged bool) string {
	if rep.Conditions[ReplicationConditionDegraded] {
		if rep.StatusState != ReplicationStatusSecondary {
			return "is degraded"
		}
		if why := copyNotHealthy(img, imgOK); judged && why != "" {
			return "is degraded and " + why
		}
	}
	if rep.State == StateResync && rep.Conditions[ReplicationConditionResyncing] {
		return "is still resyncing"
	}
	return ""
}

// copyNotHealthy says why the image behind a demoted replication is not a healthy copy: it is missing, primary, not
// mirrored, or Ceph does not report it as replaying (stopped, in error, starting, or no status at all). "" when it is.
func copyNotHealthy(img ImageFacts, imgOK bool) string {
	switch {
	case !imgOK:
		return "Ceph reports no image for it"
	case img.Primary:
		return "its image is primary, not a copy"
	case !img.Mirrored:
		return "its image is not mirrored"
	case img.ReplayState != ReplayStateReplaying:
		if img.ReplayState == "" {
			return "Ceph reports no replay status for its copy"
		}
		return fmt.Sprintf("its copy is %s, not replaying", img.ReplayState)
	}
	return ""
}

// replicationFaults are the group's replications that are a fault, the active side's first, each side by claim.
func replicationFaults(f Facts, active string, areps, oreps map[string]ReplicationFacts) []ReplicationFault {
	var out []ReplicationFault
	judged := len(olderThanLastRun(f)) == 0
	for _, p := range []struct {
		side        string
		reps, other map[string]ReplicationFacts
	}{{active, areps, oreps}, {Other(active), oreps, areps}} {
		s := f.side(p.side)
		for _, claim := range sortedKeys(p.reps) {
			rep := p.reps[claim]
			rec := rep.Recovery
			if rec == nil {
				rec = p.other[claim].Recovery
			}
			img, ok := imgOf(s, rec)
			if why := replicationReason(rep, img, ok, judged); why != "" {
				out = append(out, ReplicationFault{Side: p.side, Claim: claim, Name: rep.Name, Reason: why})
			}
		}
	}
	return out
}
