package failover

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const (
	// waitPoll is how often a wait polls (criterion 21).
	waitPoll = 15 * time.Second
	// settleReplay is how long a sent mutation whose effect is not shown waits
	// before it is replayed under its command ID (criterion 34).
	settleReplay = 5 * time.Minute
	// maxAttempts bounds the retries of a step the agent refused before any write.
	maxAttempts = 3
	// demotionReadAge is how old the read of the side giving the claims up may
	// be when a relocate's wait holds on it or its promote is sent (criterion
	// 22). It is longer than one command's wait for its answer (90 seconds),
	// so a slow read of the standby never makes it stale, and shorter than
	// every stop, resume or replay, which therefore read that side again.
	demotionReadAge = 2 * time.Minute
)

func cloneRun(r Run) Run {
	out := r
	out.Claims = slices.Clone(r.Claims)
	out.Steps = slices.Clone(r.Steps)
	out.Consumers = slices.Clone(r.Consumers)
	out.Approval.Claims = slices.Clone(r.Approval.Claims)
	if r.Fence != nil {
		fc := *r.Fence
		out.Fence = &fc
	}
	if r.Images != nil {
		out.Images = make(map[string][]ImageState, len(r.Images))
		for k, v := range r.Images {
			out.Images[k] = slices.Clone(v)
		}
	}
	if r.ImagesAt != nil {
		out.ImagesAt = make(map[string]time.Time, len(r.ImagesAt))
		for k, v := range r.ImagesAt {
			out.ImagesAt[k] = v
		}
	}
	return out
}

func (r Run) claimNames() []string {
	out := make([]string, len(r.Claims))
	for i, c := range r.Claims {
		out[i] = c.Name
	}
	return out
}

func (r Run) hasStep(name string) bool {
	return slices.ContainsFunc(r.Steps, func(s Step) bool { return s.Name == name })
}

func (r Run) step(name string) *Step {
	for i := range r.Steps {
		if r.Steps[i].Name == name {
			return &r.Steps[i]
		}
	}
	return nil
}

// NewRun starts the run of a plan that can run, approved (criteria 14, 15).
func NewRun(p Plan, f Facts, g Group, id, actor string, a Approval, now time.Time) (Run, error) {
	if !slices.Contains(RunActions, p.Action) {
		return Run{}, fmt.Errorf("action %q does not start a run", p.Action)
	}
	if !p.CanRun {
		return Run{}, errors.New("the plan has blockers")
	}
	if msg := CheckApproval(p, a); msg != "" {
		return Run{}, errors.New(msg)
	}
	if id == "" {
		return Run{}, errors.New("a run needs an ID")
	}
	approval := a
	approval.ReviewToken = ""
	approval.Claims = slices.Clone(a.Claims)
	r := Run{ID: id, Key: g.Key, Home: g.Home, Peer: g.Peer, Action: p.Action, Actor: actor, Approval: approval,
		Interval: p.Interval, Source: p.Source, Target: p.Target, Images: map[string][]ImageState{},
		Phase: PhaseRunning, CreatedAt: now, UpdatedAt: now}
	if p.Action == GroupFailover && a.Guard == GuardStatement {
		r.Statement = strings.TrimSpace(a.Statement)
	}
	// Both sides of a protect get one class name, decided here and stored with the run: the hashed one only when
	// both agents take it (criterion 17).
	r.ClassHash = p.Action == GroupProtect && hasCapability(f.Home.Agent, CapabilityClassHash) && hasCapability(f.Peer.Agent, CapabilityClassHash)
	// A failback demotes and resyncs the claims its approval names, which are
	// every split one (criteria 14, 30): a claim that is not split is not
	// primary on the old active cluster and needs neither.
	names := p.Claims
	if p.Action == GroupFailback {
		names = slices.Clone(a.Claims)
	}
	r.Claims = append(r.Claims, newRunClaims(p, f, names)...)
	unfence := false
	if p.Action == GroupFailback {
		if lf := lastFailover(f); lf != nil && lf.Fence != nil && lf.Fence.UID != "" {
			fc := *lf.Fence
			r.Fence = &fc
			unfence = true
		}
	}
	r.Steps = stepsFor(p.Action, p.Source, p.Target, p.Action == GroupFailover && a.Guard == GuardFence, unfence)
	if p.Action == GroupUnprotect {
		r.Steps = unprotectSteps(r.Steps, r.Claims)
	}
	return r, nil
}

// unprotectSteps keeps the steps of an unprotect run that have something to
// delete: the active side's step when a claim records its replication, the
// standby's when a claim records one left there.
func unprotectSteps(steps []Step, claims []RunClaim) []Step {
	var out []Step
	for _, st := range steps {
		for _, rc := range claims {
			if (st.Name == stepUnprotectSide && rc.SourceReplicationUID != "") || (st.Name == stepUnprotect && rc.TargetReplicationUID != "") {
				st.Index = len(out)
				out = append(out, st)
				break
			}
		}
	}
	return out
}

// unprotectUID is the UID of the replication an unprotect step deletes for a
// claim: the standby's, recorded as the claim's source replication (the side
// giving it up), or the active side's, recorded as its target replication.
func unprotectUID(r Run, rc RunClaim, standby bool) string {
	if standby {
		return rc.SourceReplicationUID
	}
	if rc.TargetReplicationUID == "" && r.step(stepUnprotectSide) == nil {
		// A run made before the standby step existed recorded the active
		// side's replication as the claim's source replication.
		return rc.SourceReplicationUID
	}
	return rc.TargetReplicationUID
}

// newRunClaims are the claims of a new run of the plan, one per name.
func newRunClaims(p Plan, f Facts, names []string) []RunClaim {
	var out []RunClaim
	switch p.Action {
	case GroupProtect, GroupUnprotect:
		active := f.side(p.Target)
		label := f.groupValue()
		reps := active.cefiroReps(label)
		// The standby's leftovers are recorded only when the plan has the step
		// that deletes them: a standby that cannot be written is not asked to.
		var left map[string]ReplicationFacts
		if p.Action == GroupUnprotect && slices.ContainsFunc(p.Steps, func(s PlanStep) bool { return s.Side == p.Source && s.Action == ActionUnprotect }) {
			left = f.side(p.Source).cefiroReps(label)
		}
		for _, n := range names {
			c, _ := active.claim(n)
			rc := RunClaim{Name: n, ClaimUID: c.UID}
			if p.Action == GroupUnprotect {
				rc.TargetReplicationUID = reps[n].UID
				rc.SourceReplicationUID = left[n].UID
			}
			out = append(out, rc)
		}
	default:
		for _, ci := range claimInfos(f, p.Source, p.Target, names) {
			rc := RunClaim{Name: ci.name, ClaimUID: ci.claim.UID, Recovery: ci.rec}
			if ci.srcRep != nil {
				rc.SourceReplicationUID = ci.srcRep.UID
			}
			if ci.tgtRep != nil {
				rc.TargetReplicationUID = ci.tgtRep.UID
			}
			if p.Action == GroupRelocate || p.Action == GroupFailover {
				rc.Spec = &ClaimSpec{AccessModes: slices.Clone(ci.claim.AccessModes), Storage: ci.claim.Storage,
					StorageClass: ci.claim.StorageClass, VolumeMode: ci.claim.VolumeMode, Labels: cloneLabels(ci.claim.Labels)}
			}
			if p.Action == GroupFailback {
				rc.Resync = true
			}
			out = append(out, rc)
		}
	}
	return out
}

func cloneLabels(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// Supersede ends an open relocate as failed: the failover that replaces it
// starts (criterion 25).
func Supersede(r Run, now time.Time) Run {
	r = cloneRun(r)
	r.Phase, r.Outcome, r.StopCode = PhaseEnded, RunFailed, ""
	r.Message = "Superseded by a failover."
	r.EndedAt, r.UpdatedAt = &now, now
	return r
}

// Apply records a decision on the run: the phase, the stop, the end, a
// satisfied wait and the start of a wait. The worker calls it after every Next.
func Apply(r Run, d Decision, now time.Time) Run {
	r = cloneRun(r)
	r.UpdatedAt = now
	inRange := d.Step >= 0 && d.Step < len(r.Steps)
	switch {
	case d.End != "":
		r.Phase, r.Outcome, r.EndedAt, r.WaitSince = PhaseEnded, d.End, &now, nil
	case d.Stop != "":
		r.Phase, r.StopCode, r.Message = PhaseStopped, d.Stop, d.StopMessage
	case d.Reopen && inRange:
		reopenWait(&r, d.Step)
		r.Phase = PhaseRunning
	case d.Advance && inRange:
		r.Steps[d.Step].Status, r.Steps[d.Step].EndedAt = StepSucceeded, &now
		r.Phase, r.WaitSince = PhaseRunning, nil
	case d.Send != nil:
		r.Phase = PhaseRunning
	case d.Wait > 0:
		r.Phase = PhaseWaiting
		if r.WaitSince == nil && inRange && r.Steps[d.Step].Status == StepPending {
			r.WaitSince = &now
		}
	}
	return r
}

func stopFor(i int, code, msg string) Decision {
	return Decision{Step: i, Stop: code, StopMessage: msg}
}

// gate checks the agent a step talks to: the management policy for a
// mutation, then the connection and the capability, which wait up to
// WaitLimit.
func gate(r Run, f Facts, i int, side string, mutation bool) *Decision {
	s := f.side(side)
	if mutation && (s.Agent.ExecutesVolumes == nil || !*s.Agent.ExecutesVolumes) {
		d := stopFor(i, StopGitOps, fmt.Sprintf("The management policy of %s does not execute volume changes.", f.label(side)))
		return &d
	}
	code, msg := "", ""
	switch {
	case !s.Agent.Connected:
		code, msg = StopDisconnected, fmt.Sprintf("The agent of %s is not connected.", f.label(side))
	case !hasCapability(s.Agent, Capability):
		code, msg = StopCapability, fmt.Sprintf("The agent of %s does not advertise %s.", f.label(side), Capability)
	default:
		return nil
	}
	if r.WaitSince != nil && f.Now.Sub(*r.WaitSince) >= WaitLimit {
		d := stopFor(i, code, msg)
		return &d
	}
	return &Decision{Step: i, Wait: waitPoll}
}

func claimInputs(r Run, f Facts, side string, fn func(rc RunClaim, c *ClaimInput)) []ClaimInput {
	var out []ClaimInput
	for _, rc := range r.Claims {
		ci := ClaimInput{Name: rc.Name}
		fn(rc, &ci)
		out = append(out, ci)
	}
	return out
}

func liveClaimUID(f Facts, side, name, fallback string) string {
	if c, ok := f.side(side).claim(name); ok && c.UID != "" {
		return c.UID
	}
	return fallback
}

// Next decides a run's next step from its state and the facts (the Flow and
// criteria 20 to 33). A step sent and not answered is never sent again before
// it is settled (Settle).
func Next(r Run, f Facts) Decision {
	if r.Phase == PhaseEnded {
		return Decision{Step: -1, End: r.Outcome}
	}
	i := firstOpenStep(r)
	if i < 0 {
		outcome := RunSucceeded
		if r.hasStep(stepRestore) {
			outcome = RunAborted
		}
		return Decision{Step: len(r.Steps) - 1, End: outcome}
	}
	if r.Phase == PhaseStopped && r.StopCode != "" {
		return stopFor(i, r.StopCode, r.Message)
	}
	st := r.Steps[i]
	switch st.Status {
	case StepSent, StepUncertain:
		if st.StartedAt != nil && f.Now.Sub(*st.StartedAt) >= WaitLimit {
			return stopFor(i, StopStepUncertain, fmt.Sprintf("Step %s was sent and its effect is not known.", st.Name))
		}
		return Decision{Step: i, Wait: waitPoll}
	case StepRefused, StepFailed:
		return stopFor(i, StopStepFailed, fmt.Sprintf("Step %s %s: %s", st.Name, st.Status, st.Message))
	}

	if isWait(st.Name) {
		return nextWait(r, f, i, st)
	}

	if d := gate(r, f, i, st.Side, IsMutation(st.Action)); d != nil {
		return *d
	}
	if st.Name == stepPromote {
		if r.Action == GroupRelocate && !recoveredClaimsBound(&r, f) {
			return waitForClaimBinding(r, f, i)
		}
		if k := heldDemotionWait(r, i); k >= 0 && !demotionHolds(r, f) {
			// The reads the wait held on are too old to promote on, or the
			// side giving the claims up is no longer secondary: the run goes
			// back to the wait, which reads both sides again (criterion 22).
			return Decision{Step: k, Reopen: true, Wait: time.Second}
		}
	}
	cmd, why, soft := buildCommand(r, f, st)
	if why != "" {
		if !soft {
			return stopFor(i, StopStepRefused, why)
		}
		if r.WaitSince != nil && f.Now.Sub(*r.WaitSince) >= WaitLimit {
			code := StopResyncPending
			if st.Name == stepPromote {
				code = StopFencePending // the inventory never reported the run's fence (criterion 27)
			}
			return stopFor(i, code, why)
		}
		return Decision{Step: i, Wait: waitPoll}
	}
	if st.Name == stepPromote && r.Action == GroupFailover && !recoveredClaimsBound(&r, f) {
		// The forced promote's fence or statement has first priority.
		return waitForClaimBinding(r, f, i)
	}
	return Decision{Step: i, Send: cmd, CommandID: st.CommandID}
}

func waitForClaimBinding(r Run, f Facts, i int) Decision {
	if r.WaitSince != nil && f.Now.Sub(*r.WaitSince) >= WaitLimit {
		return stopFor(i, StopPromotionPending, "The destination has not reported all recovered claims Bound to their recorded volumes. Check the volume binder before resuming.")
	}
	return Decision{Step: i, Wait: waitPoll}
}

// nextWait decides a wait step i: advance when it holds, stop at the limit,
// else poll the image state it reads.
func nextWait(r Run, f Facts, i int, st Step) Decision {
	if waitHolds(r, f, st) {
		return Decision{Step: i, Advance: true}
	}
	if r.WaitSince != nil && f.Now.Sub(*r.WaitSince) >= WaitLimit {
		return stopFor(i, waitCode(st.Name), waitMessage(r, f, st))
	}
	if !readsImages(st.Name) {
		return Decision{Step: i, Wait: waitPoll}
	}
	side := readSide(r, st.Name)
	if d := gate(r, f, i, side, false); d != nil {
		return *d
	}
	if st.EndedAt != nil {
		if el := f.Now.Sub(*st.EndedAt); el < waitPoll {
			return Decision{Step: i, Wait: waitPoll - el}
		}
	}
	return Decision{Step: i, Send: &Command{Side: side, Action: ActionImageState, Input: readInput(r, f, st, side)}, CommandID: st.CommandID}
}

// readInput is the image_state a wait sends to a side: the claims a resync
// wait resyncs, or the claims a demotion wait has not seen promoted, each
// with the demotion the active side named when the standby is asked.
func readInput(r Run, f Facts, st Step, side string) Input {
	in := Input{Protocol: Protocol}
	for _, rc := range r.Claims {
		if (st.Name == stepWaitResync && !rc.Resync) || (st.Name == stepWaitDemotion && rc.Promoted) {
			continue
		}
		ci := ClaimInput{Name: rc.Name, ClaimUID: liveClaimUID(f, side, rc.Name, rc.ClaimUID), Recovery: rc.Recovery}
		if st.Name == stepWaitDemotion && side == r.Target {
			ci.Demotion, _ = sourceDemotion(r, rc.Name)
		}
		in.Claims = append(in.Claims, ci)
	}
	return in
}

// fenceHeld says the run's fence was made on the source and its wait
// reported Succeeded.
func fenceHeld(r Run) bool {
	w := r.step(stepWaitFence)
	return r.Fence != nil && r.Fence.Confirmed && !r.Fence.Revoked && r.Fence.UID != "" && r.Fence.Side == r.Source && r.Fence.Name == FenceName(r.ID) && w != nil && w.Status == StepSucceeded
}
