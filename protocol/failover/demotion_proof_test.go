package failover

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// promotes are the non-forced promotes among the commands sent.
func promotes(sent []Command) []Command {
	var out []Command
	for _, c := range sent {
		if c.Action == ActionSetState && c.Input.State == StatePrimary && !c.Input.Restore {
			out = append(out, c)
		}
	}
	return out
}

func readsOf(sent []Command, side string) []Command {
	var out []Command
	for _, c := range sent {
		if c.Action == ActionImageState && c.Side == side {
			out = append(out, c)
		}
	}
	return out
}

// Criteria 21 and 22: a copied demotion on the standby proves nothing unless it
// is the copy of the demotion the active side named in this run. The case the
// review found: a relocate was aborted and restored, the standby still holds
// the copy of that first demotion as its newest mirror snapshot until the
// active side's next mirror snapshot arrives (an hour on a 1h schedule), and a
// second relocate starts meanwhile. Promoting on that copy would lose every
// write since the restore.
func TestACopyOfAnEarlierDemotionDoesNotProveThisRunsDemotion(t *testing.T) {
	for name, agentSays := range map[string]bool{
		"the standby's agent refuses it":                            false,
		"the run refuses it though an agent would call it received": true,
	} {
		t.Run(name, func(t *testing.T) {
			f := protectedFacts()
			r, _, _ := startRun(f, GroupRelocate, "")
			w, _ := newWorld(f)
			stale := func(cmd Command, _ Run) (*Result, bool) {
				if cmd.Action != ActionImageState || cmd.Side != SidePeer {
					return nil, false
				}
				res := w.apply(cmd, recMap(*w.f))
				for i := range res.Images {
					named := cmd.Input.Claims[i].Demotion
					require.NotNil(t, named)
					// The newest mirror snapshot is still the copy of the demotion before this one.
					res.Images[i].MirrorSnapshot = &MirrorSnapshotState{ID: 77, State: MirrorSnapshotNonPrimaryDemoted, Complete: true,
						PrimaryMirrorUUID: named.MirrorUUID, PrimarySnapID: named.SnapID - 1}
					res.Images[i].DemotionReceived = agentSays
					res.Images[i].DemotionDetail = "its newest mirror snapshot is the copy of another demotion than the one named"
				}
				return res, true
			}
			r, sent := drive(r, w, 400, stale)
			assert.Equal(t, StopDemotionPending, r.StopCode)
			assert.Empty(t, promotes(sent), "no promote on a stale copy")
			assert.False(t, r.PromoteSent)
			assert.NotEmpty(t, readsOf(sent, SidePeer))
			if !agentSays {
				assert.Contains(t, r.Message, "Image reads: data: on cluster peer-c (peer side, agent peer-c) its newest mirror snapshot is the copy of another demotion than the one named")
			}

			// Once the copy of this run's demotion is the newest, a resume reads both sides again and goes on.
			r, code := Resume(r, w.f.Now)
			require.Empty(t, code)
			assert.Nil(t, r.Images, "a resumed demotion wait keeps no earlier read")
			r, sent = drive(r, w, 200, nil)
			assert.Equal(t, RunSucceeded, r.Outcome)
			require.NotEmpty(t, readsOf(sent, SideHome), "the active side names its demotion again")
			require.Len(t, promotes(sent), 1)
		})
	}
}

// Criterion 21: the standby is not asked, and nothing is promoted, until the
// active side's own read shows its image demoted with its demotion as the
// newest mirror snapshot.
func TestTheStandbyIsNotAskedUntilTheActiveSideNamesItsDemotion(t *testing.T) {
	for name, edit := range map[string]func(im *ImageState){
		"the image is still primary there": func(im *ImageState) { im.Primary, im.MirrorSnapshot = true, nil },
		"its newest mirror snapshot is not its own demotion": func(im *ImageState) {
			im.MirrorSnapshot = &MirrorSnapshotState{ID: 12, State: MirrorSnapshotNonPrimary, Complete: true, PrimaryMirrorUUID: "x", PrimarySnapID: 3}
		},
		"its mirror snapshot could not be read": func(im *ImageState) { im.MirrorSnapshot = nil },
		"its pool names no mirror UUID":         func(im *ImageState) { im.MirrorUUID = "" },
		"the image is gone":                     func(im *ImageState) { im.Exists = false },
	} {
		t.Run(name, func(t *testing.T) {
			f := protectedFacts()
			r, _, _ := startRun(f, GroupRelocate, "")
			w, _ := newWorld(f)
			hook := func(cmd Command, _ Run) (*Result, bool) {
				if cmd.Action != ActionImageState || cmd.Side != SideHome {
					return nil, false
				}
				res := w.apply(cmd, recMap(*w.f))
				edit(&res.Images[0])
				return res, true
			}
			r, sent := drive(r, w, 400, hook)
			assert.Equal(t, StopDemotionPending, r.StopCode)
			assert.Empty(t, readsOf(sent, SidePeer), "the standby is asked only with a demotion to name")
			assert.Empty(t, promotes(sent))
			assert.Contains(t, r.Message, "Image reads: data: cluster home-c (home side, agent home-c) does not show its image demoted with a demotion snapshot to name")
			assert.NotContains(t, r.Message, "wal: cluster", "the claim whose demotion is named and received is not listed")
		})
	}
}

// Criteria 21 and 22: the fields are optional on the wire. An agent older than
// them reports no mirror mode and names no demotion; with two such agents the
// run goes on the standby agent's word alone, as before the fields. Any other
// mix fails closed. A standby agent that knows them proves nothing for a
// snapshot-mode image without a named demotion, so a relocate from an older
// active side's agent waits and stops demotion_pending. And a demotion the
// active side named is not proven by an older standby agent, which ignores the
// name and answers on the status: the wait stops demotion_pending and says
// which agent to upgrade, and no promote reaches that agent's status guard.
func TestAgentsOlderThanTheMirrorSnapshotFields(t *testing.T) {
	run := func(old ...string) (Run, []Command) {
		f := protectedFacts()
		r, _, _ := startRun(f, GroupRelocate, "")
		w, _ := newWorld(f)
		w.oldAgents = map[string]bool{}
		for _, s := range old {
			w.oldAgents[s] = true
		}
		return drive(r, w, 400, nil)
	}
	t.Run("both agents", func(t *testing.T) {
		r, sent := run(SideHome, SidePeer)
		assert.Equal(t, RunSucceeded, r.Outcome)
		for _, c := range append(readsOf(sent, SidePeer), promotes(sent)...) {
			for _, ci := range c.Input.Claims {
				assert.Nil(t, ci.Demotion)
			}
		}
		require.Len(t, promotes(sent), 1)
	})
	t.Run("the standby's agent only", func(t *testing.T) {
		r, sent := run(SidePeer)
		assert.Equal(t, StopDemotionPending, r.StopCode)
		assert.Empty(t, promotes(sent), "the word of an agent that ignored the name is no proof of it")
		assert.False(t, r.PromoteSent)
		require.NotEmpty(t, readsOf(sent, SidePeer))
		for _, c := range readsOf(sent, SidePeer) {
			for _, ci := range c.Input.Claims {
				assert.NotNil(t, ci.Demotion, "the name is sent; an older agent ignores it")
			}
		}
		assert.Contains(t, r.Message, "Image reads: data: cluster peer-c (peer side, agent peer-c) reports no mirror snapshot to tell the named demotion by: its agent is older than this check and has to be upgraded")
	})
	t.Run("the active side's agent only", func(t *testing.T) {
		r, sent := run(SideHome)
		assert.Equal(t, StopDemotionPending, r.StopCode)
		assert.NotEmpty(t, readsOf(sent, SidePeer))
		assert.Empty(t, promotes(sent))
	})
}

// Criterion 22: a journal-mode image has no mirror snapshot, so its demotion
// has no name and the standby's status stays the proof.
func TestAJournalModeRelocateNamesNoDemotion(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	w.journal = true
	r, sent := drive(r, w, 200, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.NotEmpty(t, readsOf(sent, SideHome), "the active side is still read: its image must be non-primary")
	for _, c := range append(readsOf(sent, SidePeer), promotes(sent)...) {
		for _, ci := range c.Input.Claims {
			assert.Nil(t, ci.Demotion)
		}
	}
}

// refusePromote answers the promote as the agent's guard does when its live
// read does not show the demotion: refused before any write.
func refusePromote(cmd Command, _ Run) (*Result, bool) {
	if cmd.Action != ActionSetState || cmd.Input.State != StatePrimary {
		return nil, false
	}
	res := &Result{Protocol: 1, Action: cmd.Action}
	for _, c := range cmd.Input.Claims {
		res.Claims = append(res.Claims, ClaimResult{Name: c.Name, Outcome: OutcomeRefused, Code: CodePeerStillPrimary, Message: "not received"})
	}
	return res, true
}

// Criterion 24: the run the lab left with both images non-primary. Its promote
// was refused peer_still_primary and every resume was refused the same way.
// A run stopped there before the proof was bound holds no read of the active
// side's demotion, so a resume opens the demotion wait again: both sides are
// read, and the promote goes with the demotion named.
func TestResumeOfAPromoteRefusedBeforeTheProofWasBoundWaitsForTheDemotionAgain(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	r, _ = drive(r, w, 200, refusePromote)
	require.Equal(t, StopPeerStillPrimary, r.StopCode)
	require.True(t, r.PromoteSent)
	_, code := Abort(r, w.f.Now)
	require.Equal(t, BlockAbortTooLate, code)
	// As a run of before the binding stored it: the standby's read only.
	delete(r.Images, SideHome)

	r2, code := Resume(r, w.f.Now)
	require.Empty(t, code)
	assert.Equal(t, StepPending, r2.step(stepWaitDemotion).Status)
	assert.Equal(t, StepPending, r2.step(stepPromote).Status)
	assert.Equal(t, StepSucceeded, r2.step(stepRecover).Status, "what was recovered stays")
	assert.Nil(t, r2.Images)
	assert.Equal(t, StepSucceeded, r.step(stepWaitDemotion).Status, "the input is not changed")

	r2, sent := drive(r2, w, 200, nil)
	assert.Equal(t, RunSucceeded, r2.Outcome)
	require.Equal(t, []string{"home:image_state", "peer:image_state", "peer:set_state"}, actions(sent))
	for _, ci := range sent[2].Input.Claims {
		assert.Equal(t, w.demotionOf(ci.Name), ci.Demotion)
	}
}

// Criterion 24: a resume of a relocate stopped at its promote never sends it
// on the reads the run holds. The refusal came before any write, so the
// demotion wait opens again, both sides are read, and the promote goes with
// the demotion the active side names now.
func TestResumeOfARefusedPromoteReadsBothSidesAgainBeforeItIsSent(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	r, _ = drive(r, w, 200, refusePromote)
	require.Equal(t, StopPeerStillPrimary, r.StopCode)
	require.NotEmpty(t, r.Images[SideHome], "the run holds the active side's demotion")

	r, code := Resume(r, w.f.Now)
	require.Empty(t, code)
	assert.Equal(t, StepPending, r.step(stepWaitDemotion).Status)
	assert.Equal(t, StepPending, r.step(stepPromote).Status)
	assert.Equal(t, StepSucceeded, r.step(stepRecover).Status, "what was recovered stays")
	assert.Nil(t, r.Images, "no read of before the stop is kept")
	assert.Empty(t, r.ImagesAt)
	r, sent := drive(r, w, 200, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Equal(t, []string{"home:image_state", "peer:image_state", "peer:set_state"}, actions(sent))
	for _, ci := range sent[2].Input.Claims {
		assert.Equal(t, w.demotionOf(ci.Name), ci.Demotion)
	}
}

// failPromote answers the promote as an agent whose first write failed: a
// failure, not a refusal, with nothing promoted.
func failPromote(cmd Command, _ Run) (*Result, bool) {
	if cmd.Action != ActionSetState || cmd.Input.State != StatePrimary {
		return nil, false
	}
	res := &Result{Protocol: 1, Action: cmd.Action, Code: CodeKubernetesFailure, Message: "Cannot create the replication of data: the API server did not answer"}
	for i, c := range cmd.Input.Claims {
		cr := ClaimResult{Name: c.Name}
		if i == 0 {
			cr.Outcome, cr.Code, cr.Message = OutcomeFailed, CodeKubernetesFailure, "the API server did not answer"
		}
		res.Claims = append(res.Claims, cr)
	}
	return res, true
}

// namesOf are the demotions a promote names, by claim.
func namesOf(t *testing.T, promote Command) map[string]DemotionRef {
	t.Helper()
	out := map[string]DemotionRef{}
	for _, ci := range promote.Input.Claims {
		require.NotNil(t, ci.Demotion)
		out[ci.Name] = *ci.Demotion
	}
	return out
}

// restoredOutOfBand sets the active side's replications back to primary the
// way an operator does from outside the run, when a relocate is stuck after
// its promote was sent and can neither be aborted nor superseded: the images
// are primary there and written to again.
func restoredOutOfBand(w *world, r Run) {
	for _, c := range r.claimNames() {
		rep := w.f.repOf(r.Source, c)
		rep.State, rep.StatusState = StatePrimary, ReplicationStatusPrimary
	}
}

// keepsTheCopyOf answers the standby's reads as a standby whose newest mirror
// snapshot stays the complete copy of the demotions named first: its
// rbd-mirror is down, or the sites are partitioned, so nothing newer arrives.
// Its agent calls a demotion received whenever the request names that copy.
func keepsTheCopyOf(w *world, first map[string]DemotionRef) func(Command, Run) (*Result, bool) {
	return func(cmd Command, _ Run) (*Result, bool) {
		if cmd.Action != ActionImageState || cmd.Side != SidePeer {
			return nil, false
		}
		res := w.apply(cmd, recMap(*w.f))
		for i := range res.Images {
			d := first[res.Images[i].Claim]
			res.Images[i].MirrorSnapshot = &MirrorSnapshotState{ID: 950, State: MirrorSnapshotNonPrimaryDemoted, Complete: true,
				PrimaryMirrorUUID: d.MirrorUUID, PrimarySnapID: d.SnapID}
			res.Images[i].DemotionReceived = res.Images[i].MirrorSnapshot.CopyOf(cmd.Input.Claims[i].Demotion)
		}
		return res, true
	}
}

// Criteria 22 and 24: the name of a demotion is as old as the read it came
// from. The case the review found: a promote was sent and failed, so the run
// can neither be aborted nor superseded; the operator gets the application
// back by setting the active side's replications to primary from outside, and
// it takes writes again; the standby's newest mirror snapshot stays the copy
// of the first demotion (its daemon is down); the open run blocks every other
// action, so the operator resumes it. A promote that named the first demotion
// would be accepted by the standby's guard and leave both sides primary, the
// standby without every write since. The resume reads the active side again,
// finds its image primary, asks the standby nothing and promotes nothing; once
// the active side is demoted again the promote names that demotion.
func TestAResumedPromoteNeverNamesADemotionTheActiveSideNoLongerHolds(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	r, sent := drive(r, w, 200, failPromote)
	require.Equal(t, StopStepFailed, r.StopCode)
	require.True(t, r.PromoteSent)
	require.Len(t, promotes(sent), 1)
	first := namesOf(t, promotes(sent)[0])
	_, code := Abort(r, w.f.Now)
	require.Equal(t, BlockAbortTooLate, code)

	restoredOutOfBand(w, r)
	r, code = Resume(r, w.f.Now)
	require.Empty(t, code)
	r, sent = drive(r, w, 400, keepsTheCopyOf(w, first))
	assert.Empty(t, promotes(sent), "no promote names a demotion the active side has left behind")
	assert.Empty(t, readsOf(sent, SidePeer), "the standby is not asked with a name the active side no longer holds")
	assert.NotEmpty(t, readsOf(sent, SideHome))
	assert.Equal(t, StopDemotionPending, r.StopCode)
	assert.Contains(t, r.Message, "does not show its image demoted with a demotion snapshot to name")

	// The operator stops the application and demotes the active side again: a new demotion, which arrives.
	for _, c := range r.claimNames() {
		rep := w.f.repOf(SideHome, c)
		rep.State, rep.StatusState = StateSecondary, ReplicationStatusSecondary
		w.demote(SideHome, c)
	}
	r, code = Resume(r, w.f.Now)
	require.Empty(t, code)
	r, sent = drive(r, w, 200, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Len(t, promotes(sent), 1)
	for name, d := range namesOf(t, promotes(sent)[0]) {
		assert.Equal(t, *w.demotionOf(name), d)
		assert.NotEqual(t, first[name], d, "the demotion named is the one the active side holds now")
	}
}

// dropsAfterTheRecovery answers the recovery and takes the standby's agent
// away: the promote is held back for as long as it stays away.
func dropsAfterTheRecovery(w *world) func(Command, Run) (*Result, bool) {
	return func(cmd Command, _ Run) (*Result, bool) {
		if cmd.Action != ActionRecoverClaims || cmd.Input.DryRun {
			return nil, false
		}
		res := w.apply(cmd, recMap(*w.f))
		w.f.Peer.Agent.Connected = false
		return res, true
	}
}

// Criterion 22: the same holds without a stop. A promote held back after the
// wait (here the standby's agent is away for minutes) is not sent on the read
// the wait held on: the run goes back to the wait and reads both sides again.
func TestAPromoteHeldBackIsNotSentOnAReadOfTheActiveSideThatHasAged(t *testing.T) {
	held := func(t *testing.T) (Run, *world, map[string]DemotionRef) {
		f := protectedFacts()
		r, _, _ := startRun(f, GroupRelocate, "")
		w, _ := newWorld(f)
		r, sent := drive(r, w, 30, dropsAfterTheRecovery(w))
		require.Empty(t, promotes(sent))
		require.Empty(t, r.StopCode)
		require.Equal(t, StepSucceeded, r.step(stepWaitDemotion).Status)
		require.Equal(t, StepSucceeded, r.step(stepRecover).Status)
		require.Greater(t, w.f.Now.Sub(r.ImagesAt[SideHome]), demotionReadAge)
		first := map[string]DemotionRef{}
		for _, c := range r.claimNames() {
			first[c] = *w.demotionOf(c)
		}
		w.f.Peer.Agent.Connected = true
		return r, w, first
	}
	t.Run("the active side was promoted again meanwhile", func(t *testing.T) {
		r, w, first := held(t)
		restoredOutOfBand(w, r)
		r, sent := drive(r, w, 400, keepsTheCopyOf(w, first))
		assert.Empty(t, promotes(sent))
		assert.Empty(t, readsOf(sent, SidePeer))
		assert.Equal(t, StopDemotionPending, r.StopCode)
		assert.False(t, r.PromoteSent)
	})
	t.Run("nothing changed: both sides are read again and the promote follows", func(t *testing.T) {
		r, w, first := held(t)
		r, sent := drive(r, w, 200, nil)
		assert.Equal(t, RunSucceeded, r.Outcome)
		require.Equal(t, []string{"home:image_state", "peer:image_state", "peer:set_state"}, actions(sent))
		assert.Equal(t, first, namesOf(t, sent[2]))
	})
}

// Criterion 22: a recent read is not enough when the stored replications of
// the active side say it is no longer secondary: the promote is not sent and
// the run goes back to its demotion wait.
func TestAPromoteIsNotSentOnceTheActiveSidesReplicationIsNoLongerSecondary(t *testing.T) {
	for name, edit := range map[string]func(rep *ReplicationFacts){
		"its spec was set to primary": func(rep *ReplicationFacts) { rep.State = StatePrimary },
		"it reports Primary":          func(rep *ReplicationFacts) { rep.StatusState = ReplicationStatusPrimary },
		"it is gone":                  func(rep *ReplicationFacts) { rep.Labels = nil },
	} {
		t.Run(name, func(t *testing.T) {
			f := protectedFacts()
			r, _, _ := startRun(f, GroupRelocate, "")
			w, _ := newWorld(f)
			// Up to the recovery: the wait has held and the promote is next.
			r, _ = drive(r, w, 7, dropsAfterTheRecovery(w))
			w.f.Peer.Agent.Connected = true
			require.Equal(t, stepPromote, r.Steps[firstOpenStep(r)].Name)
			d := Next(r, *w.f)
			require.NotNil(t, d.Send, "recent reads and a secondary active side: the promote goes")
			require.Equal(t, StatePrimary, d.Send.Input.State)

			edit(w.f.repOf(SideHome, "wal"))
			d = Next(r, *w.f)
			assert.Nil(t, d.Send)
			require.True(t, d.Reopen)
			assert.Positive(t, d.Wait)
			assert.Equal(t, stepWaitDemotion, r.Steps[d.Step].Name)
			back := Apply(r, d, w.f.Now)
			assert.Equal(t, StepPending, back.step(stepWaitDemotion).Status)
			assert.Equal(t, firstOpenStep(back), d.Step)
			assert.Nil(t, back.Images)
			assert.Nil(t, back.WaitSince, "the wait's limit starts again")
			assert.Equal(t, StepSucceeded, r.step(stepWaitDemotion).Status, "the input is not changed")
			assert.False(t, back.PromoteSent)
		})
	}
}

// Criterion 24: a relocate stored before the proof was bound to a name holds
// the standby's read only. Stopped at its promote for any reason (here a
// failed write, not a refused proof), it resumes through the demotion wait
// instead of refusing its own promote for good.
func TestResumeOfARunStoredBeforeTheNameReadsBothSidesWhateverStoppedIt(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	r, _ = drive(r, w, 200, failPromote)
	require.Equal(t, StopStepFailed, r.StopCode)
	_, code := Abort(r, w.f.Now)
	require.Equal(t, BlockAbortTooLate, code)
	// As a run of before the binding stored it: the standby's read only, untimed.
	delete(r.Images, SideHome)
	r.ImagesAt, r.ImagesLast = nil, ""

	r, code = Resume(r, w.f.Now)
	require.Empty(t, code)
	assert.Equal(t, StepPending, r.step(stepWaitDemotion).Status)
	r, sent := drive(r, w, 200, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Equal(t, []string{"home:image_state", "peer:image_state", "peer:set_state"}, actions(sent))
	for _, ci := range sent[2].Input.Claims {
		assert.Equal(t, w.demotionOf(ci.Name), ci.Demotion)
	}
}

// Criteria 21 and 24: a read of the active side that names no demotion is not
// final. With two agents older than the fields the promote goes without a
// name and the standby's status guard refuses it outside its few seconds; the
// fix is to upgrade the agents. The resume then reads both sides again and the
// promote names the demotion; a promote without one would be refused by the
// upgraded agent on every resume, with no abort left.
func TestResumeAfterBothAgentsWereUpgradedNamesTheDemotion(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	w.oldAgents = map[string]bool{SideHome: true, SidePeer: true}
	r, sent := drive(r, w, 200, refusePromote)
	require.Equal(t, StopPeerStillPrimary, r.StopCode)
	require.Len(t, promotes(sent), 1)
	for _, ci := range promotes(sent)[0].Input.Claims {
		require.Nil(t, ci.Demotion)
	}
	_, code := Abort(r, w.f.Now)
	require.Equal(t, BlockAbortTooLate, code)

	w.oldAgents = nil
	r, code = Resume(r, w.f.Now)
	require.Empty(t, code)
	r, sent = drive(r, w, 200, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Equal(t, []string{"home:image_state", "peer:image_state", "peer:set_state"}, actions(sent))
	for _, ci := range sent[2].Input.Claims {
		require.NotNil(t, ci.Demotion)
		assert.Equal(t, w.demotionOf(ci.Name), ci.Demotion)
	}
}

// Criterion 21: the wait reads the two sides in turn, so agents upgraded while
// it is pending are seen at the next poll: the active side names its demotion
// and the standby proves it, without a stop.
func TestAgentsUpgradedDuringTheWaitAreReadAgain(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	w.oldAgents = map[string]bool{SideHome: true, SidePeer: true}
	// The older standby agent's status no longer says the demotion arrived.
	outsideTheWindow := func(cmd Command, _ Run) (*Result, bool) {
		if cmd.Action != ActionImageState || cmd.Side != SidePeer || !w.oldAgents[SidePeer] {
			return nil, false
		}
		res := w.apply(cmd, recMap(*w.f))
		for i := range res.Images {
			res.Images[i].DemotionReceived = false
		}
		return res, true
	}
	r, sent := drive(r, w, 14, outsideTheWindow)
	require.Empty(t, r.StopCode)
	require.Empty(t, promotes(sent))
	require.Equal(t, StepPending, r.step(stepWaitDemotion).Status)
	require.Greater(t, len(readsOf(sent, SideHome)), 1, "the active side is read again while the wait is pending")

	w.oldAgents = nil
	r, sent = drive(r, w, 200, outsideTheWindow)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Len(t, promotes(sent), 1)
	for _, ci := range promotes(sent)[0].Input.Claims {
		assert.Equal(t, w.demotionOf(ci.Name), ci.Demotion)
	}
}

// Criteria 21 and 22: an agent refuses a read whose Ceph or Kubernetes read
// failed, before any write, as it refuses a request that is wrong. The wait
// takes the first as a read that failed and reads again; only the second stops
// the run. A wait that expires on failing reads says so.
func TestAReadRefusedForAFailedCephReadIsReadAgain(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	r, _ = drive(r, w, 3, nil)
	require.Equal(t, stepWaitDemotion, r.Steps[firstOpenStep(r)].Name)
	w.f.Now = w.f.Now.Add(20 * time.Second)
	d := Next(r, *w.f)
	require.NotNil(t, d.Send)
	require.Equal(t, ActionImageState, d.Send.Action)
	sent := Sent(r, d.Step, "read-1", w.f.Now)
	refused := func(code, msg string) Run {
		return Answered(sent, d.Step, &Result{Protocol: 1, Action: ActionImageState, Code: code, Message: msg}, true, "", w.f.Now)
	}

	for _, code := range []string{CodeCephFailure, CodeKubernetesFailure} {
		again := refused(code, "Cannot read the image of data: rbd: ret=-110.")
		assert.Equal(t, StepPending, again.Steps[d.Step].Status, code)
		assert.NotEqual(t, PhaseStopped, again.Phase, code)
		assert.Empty(t, again.StopCode, code)
		assert.Empty(t, again.Images[SideHome], "a read that failed records nothing")

		late := *w.f
		late.Now = again.WaitSince.Add(WaitLimit)
		expired := Next(again, late)
		assert.Equal(t, StopDemotionPending, expired.Stop, code)
		assert.Contains(t, expired.StopMessage, "The last image read failed: Cannot read the image of data: rbd: ret=-110.")
	}
	done, _ := drive(refused(CodeCephFailure, "Cannot read the image of data: rbd: ret=-110."), w, 200, nil)
	assert.Equal(t, RunSucceeded, done.Outcome, "the next poll reads again and the relocate goes on")

	wrong := refused(CodeInvalidRequest, "claim data has no recovery record and no volume that names an image")
	assert.Equal(t, StepRefused, wrong.Steps[d.Step].Status)
	assert.Equal(t, StopStepRefused, wrong.StopCode)
}

// Criterion 24: the agent's own answer says which claims a promote set, before
// the stored replications show it: created, patched or found primary. A
// refusal before any write promoted none.
func TestAPromotesAnswerRecordsTheClaimsItPromoted(t *testing.T) {
	f := protectedFacts()
	base, _, _ := startRun(f, GroupRelocate, "")
	sent := Sent(base, 5, "c1", t0)
	require.Equal(t, stepPromote, sent.Steps[5].Name)
	now := t0.Add(time.Second)

	partial := Answered(sent, 5, &Result{Protocol: 1, Action: ActionSetState, Code: CodeKubernetesFailure, Message: "Cannot patch the replication of wal: timeout",
		Claims: []ClaimResult{{Name: "data", Outcome: OutcomeCreated, ReplicationUID: "ru"}, {Name: "wal", Outcome: OutcomeFailed, Code: CodeKubernetesFailure}}}, false, "", now)
	assert.Equal(t, StepFailed, partial.Steps[5].Status)
	assert.True(t, partial.Claims[0].Promoted)
	assert.False(t, partial.Claims[1].Promoted)
	assert.False(t, sent.Claims[0].Promoted, "the input is not changed")

	found := Answered(sent, 5, &Result{Protocol: 1, Action: ActionSetState,
		Claims: []ClaimResult{{Name: "data", Outcome: OutcomeUnchanged, ReplicationUID: "ru"}, {Name: "wal", Outcome: OutcomePatched, ReplicationUID: "rw"}}}, false, "", now)
	assert.Equal(t, StepSucceeded, found.Steps[5].Status)
	assert.True(t, found.Claims[0].Promoted)
	assert.True(t, found.Claims[1].Promoted)

	refused := Answered(sent, 5, &Result{Protocol: 1, Action: ActionSetState, Code: CodePeerStillPrimary,
		Claims: []ClaimResult{{Name: "data", Outcome: OutcomeRefused, Code: CodePeerStillPrimary}, {Name: "wal"}}}, true, "", now)
	assert.False(t, refused.Claims[0].Promoted)
	assert.False(t, refused.Claims[1].Promoted)

	// A promoted claim is out of the wait's reads and of what the wait holds on.
	in := readInput(partial, f, *partial.step(stepWaitDemotion), SideHome)
	require.Len(t, in.Claims, 1)
	assert.Equal(t, "wal", in.Claims[0].Name)
}

// promotesOnlyTheFirst answers a promote as an agent that set the first
// claim's replication and failed at the second, or whose answer was lost
// after it did.
func promotesOnlyTheFirst(w *world, lost bool) func(Command, Run) (*Result, bool) {
	done := false
	return func(cmd Command, _ Run) (*Result, bool) {
		if done || cmd.Action != ActionSetState || cmd.Input.State != StatePrimary {
			return nil, false
		}
		done = true
		one := cmd
		one.Input.Claims = cmd.Input.Claims[:1]
		res := w.apply(one, recMap(*w.f))
		if lost {
			return nil, true
		}
		res.Code, res.Message = CodeKubernetesFailure, "Cannot patch the replication of wal: timeout"
		res.Claims = append(res.Claims, ClaimResult{Name: cmd.Input.Claims[1].Name, Outcome: OutcomeFailed, Code: CodeKubernetesFailure, Message: "timeout"})
		return res, true
	}
}

// Criterion 24: a promote that set one claim and failed at the next is sent
// again for the rest. The claim already promoted is primary on the standby,
// so the active side no longer holds its demotion as its newest mirror
// snapshot and nothing could prove it again: the run records it as promoted,
// from the agent's answer or from the stored replications when the answer was
// lost, and reads and proves the other claims only. The agent leaves a
// replication that is already primary as it is.
func TestAPromoteThatFailedAtALaterClaimGoesOnForTheRest(t *testing.T) {
	for name, lost := range map[string]bool{"the agent answered the failure": false, "the answer was lost": true} {
		t.Run(name, func(t *testing.T) {
			f := protectedFacts()
			r, _, _ := startRun(f, GroupRelocate, "")
			w, _ := newWorld(f)
			hook := promotesOnlyTheFirst(w, lost)
			// The promoted image replays from the standby now: asked, neither side could prove its demotion.
			onlyTheRest := func(cmd Command, r Run) (*Result, bool) {
				if cmd.Action == ActionImageState && r.PromoteSent {
					for _, ci := range cmd.Input.Claims {
						assert.NotEqual(t, "data", ci.Name, "a promoted claim is not read again")
					}
				}
				return hook(cmd, r)
			}
			r, sent := drive(r, w, 200, onlyTheRest)
			if !lost {
				require.Equal(t, StopStepFailed, r.StopCode)
				require.True(t, r.Claims[0].Promoted)
				require.False(t, r.Claims[1].Promoted)
				var code string
				r, code = Resume(r, w.f.Now)
				require.Empty(t, code)
				var more []Command
				r, more = drive(r, w, 200, onlyTheRest)
				sent = append(sent, more...)
			}
			assert.Equal(t, RunSucceeded, r.Outcome)
			require.Len(t, promotes(sent), 2, "the promote is sent again, once")
			again := promotes(sent)[1]
			require.Len(t, again.Input.Claims, 2)
			assert.Equal(t, w.demotionOf("wal"), again.Input.Claims[1].Demotion)
			assert.Equal(t, StatePrimary, w.f.repOf(SidePeer, "wal").State)
			last := readsOf(sent, SidePeer)
			require.NotEmpty(t, last)
			require.Len(t, last[len(last)-1].Input.Claims, 1)
			assert.Equal(t, "wal", last[len(last)-1].Input.Claims[0].Name)
		})
	}
}

// The one proof of snapshot mode, shared by the agent's guard and the run's
// own check: a fully copied non-primary demoted snapshot that names the pool
// and the snapshot of the demotion asked for.
func TestCopyOfIsTheFullyCopiedCopyOfTheNamedDemotion(t *testing.T) {
	ref := &DemotionRef{MirrorUUID: "08a5236c-0000-4000-8000-000000000001", SnapID: 41}
	copied := MirrorSnapshotState{ID: 90, State: MirrorSnapshotNonPrimaryDemoted, Complete: true, PrimaryMirrorUUID: ref.MirrorUUID, PrimarySnapID: 41}
	assert.True(t, copied.CopyOf(ref))
	for name, edit := range map[string]func(s *MirrorSnapshotState){
		"an earlier demotion of the same pool": func(s *MirrorSnapshotState) { s.PrimarySnapID = 40 },
		"a later snapshot of the same pool":    func(s *MirrorSnapshotState) { s.PrimarySnapID = 42 },
		"the demotion of another site":         func(s *MirrorSnapshotState) { s.PrimaryMirrorUUID = "another-site" },
		"no pool named":                        func(s *MirrorSnapshotState) { s.PrimaryMirrorUUID = "" },
		"not fully copied":                     func(s *MirrorSnapshotState) { s.Complete = false },
		"non-primary, not demoted":             func(s *MirrorSnapshotState) { s.State = MirrorSnapshotNonPrimary },
		"this side's own demotion":             func(s *MirrorSnapshotState) { s.State = MirrorSnapshotPrimaryDemoted },
		"a primary snapshot":                   func(s *MirrorSnapshotState) { s.State = MirrorSnapshotPrimary },
		"a state not known":                    func(s *MirrorSnapshotState) { s.State = "unknown" },
	} {
		t.Run(name, func(t *testing.T) {
			s := copied
			edit(&s)
			assert.False(t, s.CopyOf(ref))
		})
	}
	var none *MirrorSnapshotState
	assert.False(t, none.CopyOf(ref), "no snapshot")
	assert.False(t, copied.CopyOf(nil), "no demotion named")
	assert.False(t, copied.CopyOf(&DemotionRef{SnapID: 41}), "a name without a pool")
	unnamed := copied
	unnamed.PrimaryMirrorUUID, unnamed.PrimarySnapID = "", 0
	assert.False(t, unnamed.CopyOf(&DemotionRef{}), "an empty name matches nothing")
}

// An image names its own demotion only while it is not primary, in snapshot
// mode, and its newest mirror snapshot is that demotion.
func TestOwnDemotionIsTheNewestMirrorSnapshotOfADemotedImage(t *testing.T) {
	demoted := ImageState{Exists: true, Mirrored: true, MirrorMode: MirrorModeSnapshot, MirrorUUID: "0a0a0a0a-1111-4111-8111-111111111111",
		MirrorSnapshot: &MirrorSnapshotState{ID: 41, State: MirrorSnapshotPrimaryDemoted, Complete: true}}
	ref, ok := demoted.OwnDemotion()
	require.True(t, ok)
	assert.Equal(t, DemotionRef{MirrorUUID: "0a0a0a0a-1111-4111-8111-111111111111", SnapID: 41}, ref)
	for name, edit := range map[string]func(im *ImageState){
		"primary":          func(im *ImageState) { im.Primary = true },
		"gone":             func(im *ImageState) { im.Exists = false },
		"not mirrored":     func(im *ImageState) { im.Mirrored = false },
		"journal mode":     func(im *ImageState) { im.MirrorMode = MirrorModeJournal },
		"no mode reported": func(im *ImageState) { im.MirrorMode = "" },
		"no snapshot":      func(im *ImageState) { im.MirrorSnapshot = nil },
		"no mirror UUID":   func(im *ImageState) { im.MirrorUUID = "" },
		"a copy, not its own": func(im *ImageState) {
			im.MirrorSnapshot = &MirrorSnapshotState{ID: 41, State: MirrorSnapshotNonPrimaryDemoted, Complete: true}
		},
		"a primary snapshot": func(im *ImageState) {
			im.MirrorSnapshot = &MirrorSnapshotState{ID: 41, State: MirrorSnapshotPrimary, Complete: true}
		},
		"a snapshot without an ID": func(im *ImageState) {
			im.MirrorSnapshot = &MirrorSnapshotState{State: MirrorSnapshotPrimaryDemoted, Complete: true}
		},
		"a replaying copy": func(im *ImageState) {
			im.MirrorSnapshot = &MirrorSnapshotState{ID: 41, State: MirrorSnapshotNonPrimary, Complete: true}
		},
		"a state this API knows not": func(im *ImageState) {
			im.MirrorSnapshot = &MirrorSnapshotState{ID: 41, State: "unknown", Complete: true}
		},
	} {
		t.Run(name, func(t *testing.T) {
			im := demoted
			edit(&im)
			_, ok := im.OwnDemotion()
			assert.False(t, ok)
		})
	}
}

// The new fields are optional JSON: a request without a demotion carries no
// key an older agent would have to know, the answer of an older agent reads
// as no mirror data, and a named demotion must name a pool and a snapshot.
func TestTheDemotionFieldsAreOptionalOnTheWire(t *testing.T) {
	b, err := json.Marshal(ClaimInput{Name: "data"})
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"data"}`, string(b))

	var old ImageState
	require.NoError(t, json.Unmarshal([]byte(`{"claim":"data","pool":"p","image":"i","exists":true,"mirrored":true,"primary":false,"demotion_received":true}`), &old))
	assert.True(t, old.DemotionReceived)
	assert.Empty(t, old.MirrorMode)
	assert.Nil(t, old.MirrorSnapshot)
	b, err = json.Marshal(old)
	require.NoError(t, err)
	assert.NotContains(t, string(b), "mirror_")
	assert.NotContains(t, string(b), "demotion_detail")

	var in ClaimInput
	require.NoError(t, json.Unmarshal([]byte(`{"name":"data","demotion":{"mirror_uuid":"08a5236c-2222-4222-8222-222222222222","snap_id":18446744073709551614}}`), &in))
	assert.Equal(t, &DemotionRef{MirrorUUID: "08a5236c-2222-4222-8222-222222222222", SnapID: 18446744073709551614}, in.Demotion, "a snapshot ID is 64 bits")

	claims := func(d *DemotionRef) Input {
		return Input{Protocol: Protocol, Claims: []ClaimInput{{Name: "data", Demotion: d}}}
	}
	assert.NoError(t, ValidateInput(ActionImageState, claims(nil)))
	assert.NoError(t, ValidateInput(ActionImageState, claims(&DemotionRef{MirrorUUID: "08a5236c-2222-4222-8222-222222222222", SnapID: 1})))
	assert.Error(t, ValidateInput(ActionImageState, claims(&DemotionRef{SnapID: 1})))
	assert.Error(t, ValidateInput(ActionImageState, claims(&DemotionRef{MirrorUUID: "08a5236c-2222-4222-8222-222222222222"})))
	long := make([]byte, mirrorUUIDLen+1)
	for i := range long {
		long[i] = 'a'
	}
	assert.Error(t, ValidateInput(ActionImageState, claims(&DemotionRef{MirrorUUID: string(long), SnapID: 1})))
}
