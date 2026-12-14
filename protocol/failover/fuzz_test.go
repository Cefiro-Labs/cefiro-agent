package failover

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"
)

type byteSrc struct {
	b []byte
	i int
}

func (s *byteSrc) next() int {
	if len(s.b) == 0 {
		return 0
	}
	v := s.b[s.i%len(s.b)]
	s.i++
	return int(v)
}

// fuzzFixture builds the facts and the started run of an action, or false when
// the fixture's plan is blocked.
func fuzzFixture(s *byteSrc) (Facts, Run, bool) {
	var f Facts
	action := RunActions[s.next()%len(RunActions)]
	guard := ""
	var supersede *Run
	switch action {
	case GroupProtect:
		f = unprotectedFacts()
	case GroupUnprotect, GroupRelocate:
		f = protectedFacts()
		if action == GroupUnprotect && s.next()%2 == 0 {
			// A relocate left Cefiro's replications on the standby.
			f = leftoverFacts()
		}
	case GroupFailover:
		f = protectedFacts()
		if s.next()%2 == 0 {
			disconnectedHome(&f, time.Hour)
			guard = GuardStatement
		} else {
			supersede = stoppedRelocate(StopDemotionPending, stepWaitDemotion, StepPending)
			f.OpenRun = supersede
			guard = []string{GuardFence, GuardStatement}[s.next()%2]
		}
	case GroupFailback:
		f = splitWithFence()
	}
	p, g := planOf(f, action)
	if !p.CanRun {
		return f, Run{}, false
	}
	r, err := NewRun(p, f, g, runIDOfFence, "actor", approveFor(p, guard), f.Now)
	if err != nil {
		return f, Run{}, false
	}
	f.OpenRun = nil
	return f, r, true
}

func allImagesDemoted(r Run) bool {
	for _, c := range r.claimNames() {
		im, ok := imageSeen(r, r.Target, c)
		if !ok || !im.Exists || im.Primary || !im.DemotionReceived {
			return false
		}
		// The source's own read shows its image demoted, and the standby's
		// newest mirror snapshot is the copy of that very demotion.
		src, ok := imageSeen(r, r.Source, c)
		if !ok || !src.Exists || src.Primary || src.MirrorSnapshot == nil || src.MirrorSnapshot.State != MirrorSnapshotPrimaryDemoted {
			return false
		}
		if im.MirrorSnapshot == nil || im.MirrorSnapshot.State != MirrorSnapshotNonPrimaryDemoted || !im.MirrorSnapshot.Complete ||
			im.MirrorSnapshot.PrimaryMirrorUUID != src.MirrorUUID || im.MirrorSnapshot.PrimarySnapID != src.MirrorSnapshot.ID {
			return false
		}
	}
	return len(r.Claims) > 0
}

// demotionNamed says a command names, for each of its claims, the demotion the
// run's read of the source shows.
func demotionNamed(r Run, cmd Command) bool {
	for _, c := range cmd.Input.Claims {
		src, ok := imageSeen(r, r.Source, c.Name)
		if !ok || src.MirrorSnapshot == nil || c.Demotion == nil || c.Demotion.MirrorUUID != src.MirrorUUID || c.Demotion.SnapID != src.MirrorSnapshot.ID {
			return false
		}
	}
	return len(cmd.Input.Claims) > 0
}

// checkSend checks the Invariants of the spec on one command the domain is
// about to send for run r (before Sent) against the facts f.
func checkSend(t *testing.T, r Run, f Facts, d Decision) {
	t.Helper()
	cmd := *d.Send
	fail := func(format string, a ...any) {
		t.Helper()
		t.Fatalf("invariant broken in %s run at step %d (%s): %s", r.Action, d.Step, cmd.Action, fmt.Sprintf(format, a...))
	}
	if r.Phase == PhaseStopped || r.Phase == PhaseEnded {
		fail("a send from a %s run", r.Phase)
	}
	if d.Step < 0 || d.Step >= len(r.Steps) {
		fail("step out of range")
	}
	// Never a send of a step that is sent, uncertain or finished.
	if st := r.Steps[d.Step].Status; st != StepPending {
		fail("the step is %s", st)
	}
	// The send is the first step that has not succeeded.
	if d.Step != firstOpenStep(r) {
		fail("steps are out of order")
	}
	// Claims sent are claims of the run.
	names := r.claimNames()
	for _, c := range cmd.Input.Claims {
		if !slices.Contains(names, c.Name) {
			fail("claim %s is not the run's", c.Name)
		}
	}
	if err := ValidateInput(cmd.Action, cmd.Input); err != nil {
		fail("invalid input: %v", err)
	}
	approved := map[string]bool{}
	for _, c := range r.Approval.Claims {
		approved[c] = true
	}
	switch cmd.Action {
	case ActionSetState:
		switch cmd.Input.State {
		case StatePrimary:
			switch {
			case cmd.Input.Restore:
				if r.Action != GroupRelocate || cmd.Side != r.Source || r.PromoteSent || cmd.Input.Force {
					fail("a restore outside a relocate's abort")
				}
			case cmd.Input.Force:
				fenced := r.Approval.Guard == GuardFence && r.Fence != nil && r.step(stepWaitFence) != nil && r.step(stepWaitFence).Status == StepSucceeded
				stated := r.Approval.Guard == GuardStatement && r.Statement != ""
				if r.Action != GroupFailover || cmd.Side != r.Target || (!fenced && !stated) {
					fail("a forced promote without the fence or the statement")
				}
			default:
				if r.Action != GroupRelocate || cmd.Side != r.Target || !allImagesDemoted(r) {
					fail("a non-forced promote without the target's live read of the demotion")
				}
				if !demotionNamed(r, cmd) {
					fail("a non-forced promote that does not name the source's demotion")
				}
				// The name is as old as the source's read: a promote goes only on a recent one,
				// and while the stored replications of the source are still secondary.
				if at, ok := r.ImagesAt[r.Source]; !ok || f.Now.Sub(at) > demotionReadAge {
					fail("a non-forced promote on a read of the source that is not recent")
				}
				sreps := f.side(r.Source).cefiroReps(f.groupValue())
				for _, c := range cmd.Input.Claims {
					if rep, ok := sreps[c.Name]; !ok || rep.State != StateSecondary || rep.StatusState != ReplicationStatusSecondary {
						fail("a non-forced promote while the source's replication of %s is not secondary", c.Name)
					}
				}
			}
			if cmd.Side == r.Source && !cmd.Input.Restore {
				fail("promote of the source side")
			}
		case StateSecondary:
			if cmd.Side != r.Source || (r.Action != GroupRelocate && r.Action != GroupFailback) {
				fail("a demotion off the source")
			}
			if r.Action == GroupFailback {
				for _, c := range cmd.Input.Claims {
					if !approved[c.Name] {
						fail("demotion of claim %s the approval does not name", c.Name)
					}
				}
			}
		case StateResync:
			if r.Action != GroupFailback || cmd.Side != r.Source || cmd.Side == r.Target {
				fail("a resync that could reach the primary side")
			}
			for _, c := range cmd.Input.Claims {
				if !approved[c.Name] {
					fail("resync of claim %s the approval does not name", c.Name)
				}
			}
		}
	case ActionImageState:
		// The standby is asked for the demotion only once the source named it.
		if r.Action == GroupRelocate && cmd.Side == r.Target && !demotionNamed(r, cmd) {
			fail("the standby is asked for a demotion the source has not named")
		}
	case ActionUnprotect:
		for _, c := range cmd.Input.Claims {
			// The active side's replication is recorded as the claim's target
			// replication, a leftover on the standby as its source replication.
			ok := false
			for _, rc := range r.Claims {
				want := rc.TargetReplicationUID
				if cmd.Side == r.Source {
					want = rc.SourceReplicationUID
				}
				ok = ok || (rc.Name == c.Name && c.ReplicationUID != "" && c.ReplicationUID == want)
			}
			if r.Action != GroupUnprotect || !ok || (cmd.Side != r.Target && cmd.Side != r.Source) {
				fail("unprotect not by UID")
			}
		}
	case ActionUnfence:
		if r.Action != GroupFailback || r.Fence == nil || r.Fence.UID == "" || cmd.Input.FenceUID != r.Fence.UID || cmd.Input.FenceName != r.Fence.Name || cmd.Side != r.Source {
			fail("unfence not by the recorded UID")
		}
		for _, rep := range f.side(r.Source).cefiroReps(f.groupValue()) {
			if rep.StatusState != ReplicationStatusSecondary {
				fail("unfence while a replication is not secondary")
			}
		}
	case ActionFence:
		if r.Action != GroupFailover || cmd.Side != r.Source || r.Approval.Guard != GuardFence {
			fail("a fence outside a failover's source")
		}
	case ActionProtect:
		if r.Action != GroupProtect || !ValidInterval(cmd.Input.Class.Interval) {
			fail("protect outside its run")
		}
	case ActionRecoverClaims:
		if (r.Action != GroupRelocate && r.Action != GroupFailover) || cmd.Side != r.Target {
			fail("recovery outside the target")
		}
	}
}

// answer applies one fuzz-chosen answer of the agents and returns the run
// after it.
func answer(s *byteSrc, w *world, r Run, d Decision, recs map[string]*RecoveryRecord) Run {
	f := w.f
	now := f.Now
	cmd := *d.Send
	switch s.next() % 12 {
	case 1: // refused before any write
		code := []string{CodePeerStillPrimary, CodeClassMissing, CodeHostNetwork, CodeClaimConflict}[s.next()%4]
		return Answered(r, d.Step, &Result{Protocol: 1, Action: cmd.Action, Code: code, Message: "refused"}, true, "", now)
	case 2: // answer lost, the write landed
		w.apply(cmd, recs)
		return Answered(r, d.Step, nil, false, "connection reset", now)
	case 3: // answer lost, nothing landed
		return Answered(r, d.Step, nil, false, "connection reset", now)
	case 4: // a failure
		return Answered(r, d.Step, &Result{Protocol: 1, Action: cmd.Action, Code: CodeCephFailure, Message: "failed"}, false, "", now)
	case 5: // transport error, nothing started
		return Answered(r, d.Step, nil, true, "dial failed", now)
	case 6: // the API restarts: no answer is ever recorded, the write may have landed
		if s.next()%2 == 0 {
			w.apply(cmd, recs)
		}
		return r
	case 7: // consumers appear
		if cmd.Action == ActionConsumers {
			return Answered(r, d.Step, &Result{Protocol: 1, Action: cmd.Action, Consumers: []Consumer{{Claim: r.Claims[0].Name, Kind: ConsumerPod, Name: "pod"}}}, false, "", now)
		}
	case 8: // the demotion never reaches the standby, or the peer stays primary
		res := w.apply(cmd, recs)
		for i := range res.Images {
			res.Images[i].DemotionReceived = false
			if s.next()%2 == 0 {
				res.Images[i].Primary = true
			}
		}
		return Answered(r, d.Step, res, false, "", now)
	case 9: // the controller lags: the write lands, the status does not follow
		res := w.apply(cmd, recs)
		for _, side := range []*Side{&f.Home, &f.Peer} {
			for i := range side.Replications {
				if s.next()%3 == 0 {
					side.Replications[i].StatusState = ReplicationStatusUnknown
				}
			}
		}
		return Answered(r, d.Step, res, false, "", now)
	}
	return Answered(r, d.Step, w.apply(cmd, recs), false, "", now)
}

// FuzzRunInvariants drives runs of every action against arbitrary answers and
// fact changes and checks the Invariants of mirroring-failover.md that the
// domain can see: promotes, resyncs, fences, deletions, claims and the rule
// that a step sent and not settled is never sent again.
func FuzzRunInvariants(f *testing.F) {
	for _, seed := range [][]byte{
		{0}, {1, 0}, {2}, {3, 0, 1, 2}, {3, 1, 0, 8, 0, 8}, {3, 1, 1, 6, 1, 6, 1, 2, 3}, {2, 6, 1, 6, 1}, {4}, {4, 9, 9, 9, 8, 1, 4, 5},
		{2, 8, 8, 8, 8, 8, 8}, {3, 1, 0, 1, 1, 1, 1}, {2, 7, 7, 3, 3, 3, 3, 6, 6}, {3, 0, 4, 4, 4, 0, 1, 9},
		{4, 2, 2, 3, 6, 5, 5, 5, 5}, {0, 6, 6, 6, 6}, {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11},
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		s := &byteSrc{b: data}
		facts, r, ok := fuzzFixture(s)
		if !ok {
			return
		}
		w := &world{f: &facts}
		recs := recMap(facts)
		for pass := 0; pass < 300; pass++ {
			// A world change between steps.
			switch s.next() % 14 {
			case 0:
				facts.Peer.Agent.Connected = !facts.Peer.Agent.Connected
			case 1:
				facts.Home.Agent.Connected = !facts.Home.Agent.Connected
			case 2:
				facts.Peer.Agent.ExecutesVolumes = ptr(s.next()%2 == 0)
			case 3:
				facts.Now = facts.Now.Add(time.Duration(s.next()) * 10 * time.Second)
			case 4:
				facts.Home.Agent.Connected, facts.Peer.Agent.Connected = true, true
			}
			facts.Now = facts.Now.Add(time.Duration(s.next()%12) * 5 * time.Second)
			r = Settle(r, facts)

			before := cloneRun(r)
			d := Next(r, facts)
			if !reflect.DeepEqual(before, r) {
				t.Fatalf("Next changed the run")
			}
			if d2 := Next(r, facts); !reflect.DeepEqual(d, d2) {
				t.Fatalf("Next is not deterministic")
			}
			if d.Send != nil {
				checkSend(t, r, facts, d)
			}
			r = Apply(r, d, facts.Now)
			if r.Phase == PhaseEnded {
				if r.Outcome == "" {
					t.Fatalf("ended without an outcome")
				}
				if r.Outcome == RunAborted && r.PromoteSent && r.Action == GroupRelocate {
					t.Fatalf("a relocate aborted after its promote was sent")
				}
				return
			}
			if r.Phase == PhaseStopped {
				switch s.next() % 5 {
				case 0, 1, 2:
					nr, code := Resume(r, facts.Now)
					if code != "" {
						t.Fatalf("resume of a stopped run refused: %s", code)
					}
					r = nr
				case 3:
					wasPromote, wasFence := r.PromoteSent, r.Fence != nil
					nr, code := Abort(r, facts.Now)
					if code == "" {
						if r.Action == GroupFailover && (wasPromote || wasFence) {
							t.Fatalf("a failover aborted after a promote or a fence")
						}
						if r.Action != GroupRelocate && r.Action != GroupFailover {
							t.Fatalf("a %s aborted", r.Action)
						}
						if wasPromote && r.Action == GroupRelocate {
							t.Fatalf("a relocate aborted after its promote was sent")
						}
						r = nr
					}
				default:
					return
				}
				continue
			}
			if d.Send == nil {
				continue
			}
			id := d.CommandID
			if id == "" {
				id = fmt.Sprintf("cmd-%d", pass)
			}
			r = Sent(r, d.Step, id, facts.Now)
			r = answer(s, w, r, d, recs)
		}
	})
}
