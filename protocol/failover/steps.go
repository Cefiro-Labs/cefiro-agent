package failover

// Step names of a run. A step's name says what it does; Next derives the
// command a step sends from its name and the run's action.
const (
	stepPrepareStandby = "prepare_standby"
	stepProtect        = "protect"
	stepUnprotect      = "unprotect"
	stepUnprotectSide  = "unprotect_standby"
	stepConsumers      = "consumers"
	stepCheckStandby   = "check_standby"
	stepDemote         = "demote"
	stepWaitDemotion   = "wait_demotion"
	stepRecover        = "recover_claims"
	stepPromote        = "promote"
	stepWaitPromotion  = "wait_promotion"
	stepRestore        = "restore"
	stepFence          = "fence"
	stepWaitFence      = "wait_fence"
	stepWaitSecondary  = "wait_secondary"
	stepResync         = "resync"
	stepWaitResync     = "wait_resync"
	stepUnfence        = "unfence"
)

// isWait reports whether a step is a wait (it has no Action).
func isWait(name string) bool {
	switch name {
	case stepWaitDemotion, stepWaitPromotion, stepWaitFence, stepWaitSecondary, stepWaitResync:
		return true
	}
	return false
}

// readsImages reports whether a wait asks an agent for image_state each pass.
func readsImages(name string) bool { return name == stepWaitDemotion || name == stepWaitResync }

type stepSpec struct {
	name, side, action, detail string
}

// stepSpecs are the steps of an action, in order. src and tgt are the run's
// Source and Target; fence says a failover's fence guard is chosen (or
// offered, for a plan), unfence that a failback ends by removing a fence.
func stepSpecs(action, src, tgt string, fence, unfence bool) []stepSpec {
	switch action {
	case GroupProtect:
		return []stepSpec{
			{stepPrepareStandby, src, ActionProtect, "create the replication class and the client profile mapping on the standby cluster, when missing"},
			{stepProtect, tgt, ActionProtect, "create the replication class and mapping on the active cluster, then one primary replication per claim"},
		}
	case GroupUnprotect:
		// The second step is Cefiro's replications left on the standby by an
		// earlier relocate or failback; a plan and a run drop it when there are
		// none or when the standby cannot be written (criterion 18).
		return []stepSpec{
			{stepUnprotect, tgt, ActionUnprotect, "delete Cefiro's replications of the claims on the active cluster, by UID"},
			{stepUnprotectSide, src, ActionUnprotect, "delete Cefiro's replications left on the standby cluster, by UID"},
		}
	case GroupRelocate:
		return []stepSpec{
			{stepConsumers, src, ActionConsumers, "read live who uses the claims on the active cluster"},
			{stepCheckStandby, tgt, ActionRecoverClaims, "dry run of the claim recovery on the standby cluster"},
			{stepDemote, src, ActionSetState, "set the replications of the active cluster to secondary"},
			{stepWaitDemotion, src, "", "wait until the demotion has reached the standby cluster"},
			{stepRecover, tgt, ActionRecoverClaims, "recover the PersistentVolumes and claims on the standby cluster"},
			{stepPromote, tgt, ActionSetState, "set the replications of the standby cluster to primary"},
			{stepWaitPromotion, tgt, "", "wait until the replications report Primary"},
		}
	case GroupFailover:
		var out []stepSpec
		if fence {
			out = append(out,
				stepSpec{stepFence, src, ActionFence, "fence the nodes that use the claims on the old active cluster"},
				stepSpec{stepWaitFence, src, "", "wait until the fence reports Succeeded"})
		}
		return append(out,
			stepSpec{stepRecover, tgt, ActionRecoverClaims, "recover the PersistentVolumes and claims on the standby cluster"},
			stepSpec{stepPromote, tgt, ActionSetState, "force the replications of the standby cluster to primary"},
			stepSpec{stepWaitPromotion, tgt, "", "wait until the replications report Primary"})
	case GroupFailback:
		out := []stepSpec{
			{stepConsumers, src, ActionConsumers, "read live who uses the claims on the old active cluster"},
			{stepDemote, src, ActionSetState, "set the replications of the old active cluster to secondary"},
			{stepWaitSecondary, src, "", "wait until the replications report Secondary"},
			{stepResync, src, ActionSetState, "resync the approved claims on the old active cluster, discarding its copies"},
			{stepWaitResync, src, "", "wait until the resync is done and the images replay"},
		}
		if unfence {
			out = append(out, stepSpec{stepUnfence, src, ActionUnfence, "remove the fence of the failover"})
		}
		return out
	}
	return nil
}

func stepsFor(action, src, tgt string, fence, unfence bool) []Step {
	specs := stepSpecs(action, src, tgt, fence, unfence)
	out := make([]Step, len(specs))
	for i, s := range specs {
		out[i] = Step{Index: i, Name: s.name, Side: s.side, Action: s.action, Status: StepPending}
	}
	return out
}
