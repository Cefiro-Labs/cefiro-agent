package failover

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leftoverFacts is a protected group after a relocate: the active side's
// replications are primary and the standby still holds Cefiro's own, secondary,
// one per claim.
func leftoverFacts() Facts {
	f := protectedFacts()
	for _, n := range []string{"data", "wal"} {
		f.Peer.Replications = append(f.Peer.Replications, ReplicationFacts{Name: n, UID: "left-" + n, ResourceVersion: "5",
			Labels: cefiroLabels(), DataSource: n, Class: LegacyClassName("1h"), State: StateSecondary, StatusState: ReplicationStatusSecondary,
			Conditions: map[string]bool{ReplicationConditionCompleted: true}, ObservedAt: ptr(t0.Add(-time.Minute))})
	}
	return f
}

// Criterion 18: unprotect deletes the standby's leftover replications of
// Cefiro's too, by the recorded UID and after the active side's, in the same
// run, so the group does not stay degraded on a replication whose image is gone.
func TestUnprotectAlsoDeletesTheStandbysLeftovers(t *testing.T) {
	f := leftoverFacts()
	foreign := ReplicationFacts{Name: "foreign", UID: "left-foreign", DataSource: "foreign", Labels: map[string]string{"x": "y"}, State: StateSecondary}
	f.Peer.Replications = append(f.Peer.Replications, foreign)
	r, p, _ := startRun(f, GroupUnprotect, "")

	require.True(t, p.CanRun, "%v", blockerCodes(p))
	assert.Equal(t, []string{"data", "wal"}, p.Claims)
	require.Len(t, p.Steps, 2)
	assert.Equal(t, PlanStep{Side: SideHome, Action: ActionUnprotect, Detail: p.Steps[0].Detail}, p.Steps[0], "the active side first")
	assert.Equal(t, SidePeer, p.Steps[1].Side)
	assert.Equal(t, ActionUnprotect, p.Steps[1].Action)
	assert.Contains(t, p.Notes[len(p.Notes)-1], "left by an earlier move")
	require.Len(t, r.Steps, 2)
	assert.Equal(t, []string{stepUnprotect, stepUnprotectSide}, []string{r.Steps[0].Name, r.Steps[1].Name})

	w, _ := newWorld(f)
	r, sent := drive(r, w, 30, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Len(t, sent, 2)
	assert.Equal(t, SideHome, sent[0].Side)
	assert.Equal(t, SidePeer, sent[1].Side)
	for i, prefix := range []string{"rep-", "left-"} {
		require.Len(t, sent[i].Input.Claims, 2)
		for _, c := range sent[i].Input.Claims {
			assert.Equal(t, prefix+c.Name, c.ReplicationUID, "by the recorded UID")
			assert.NoError(t, ValidateInput(sent[i].Action, sent[i].Input))
		}
	}
	assert.Empty(t, w.f.Home.Replications)
	assert.Equal(t, []ReplicationFacts{foreign}, w.f.Peer.Replications, "a replication that is not Cefiro's stays")
}

// Criterion 18: with no leftover the run is the one step it was, and a standby
// whose agent cannot be written to is no new blocker: its leftovers stay and the
// plan says so.
func TestUnprotectRefusesNothingNewForTheStandby(t *testing.T) {
	r, p, _ := startRun(protectedFacts(), GroupUnprotect, "")
	assert.Len(t, p.Steps, 1)
	assert.Len(t, r.Steps, 1)

	for name, mutate := range map[string]func(*Facts){
		"disconnected": func(f *Facts) { f.Peer.Agent.Connected = false },
		"capability":   func(f *Facts) { f.Peer.Agent.Capabilities = nil },
		"gitops":       func(f *Facts) { f.Peer.Agent.ExecutesVolumes = ptr(false) },
	} {
		t.Run(name, func(t *testing.T) {
			f := leftoverFacts()
			mutate(&f)
			r, p, _ := startRun(f, GroupUnprotect, "")
			require.True(t, p.CanRun, "%v", blockerCodes(p))
			require.Len(t, p.Steps, 1)
			assert.Equal(t, SideHome, p.Steps[0].Side)
			assert.Equal(t, []string{"data", "wal"}, p.Claims)
			assert.Contains(t, p.Notes[len(p.Notes)-1], "they stay")
			require.Len(t, r.Steps, 1)
			for _, rc := range r.Claims {
				assert.Empty(t, rc.SourceReplicationUID, "no standby UID is recorded for a step the run does not have")
			}
			w, _ := newWorld(f)
			r, sent := drive(r, w, 20, nil)
			assert.Equal(t, RunSucceeded, r.Outcome)
			assert.Len(t, sent, 1)
			assert.Len(t, w.f.Peer.Replications, 2)
		})
	}
}

// Criterion 18: a group whose only Cefiro replications are the standby's
// leftovers is unprotected by deleting them, and is refused when their agent
// cannot be written to, as the active side's agent is.
func TestUnprotectOfOnlyTheStandbysLeftovers(t *testing.T) {
	f := leftoverFacts()
	f.Home.Replications = nil
	r, p, _ := startRun(f, GroupUnprotect, "")
	require.Len(t, p.Steps, 1)
	assert.Equal(t, SidePeer, p.Steps[0].Side)
	require.Len(t, r.Steps, 1)
	assert.Equal(t, stepUnprotectSide, r.Steps[0].Name)
	w, _ := newWorld(f)
	r, sent := drive(r, w, 20, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Len(t, sent, 1)
	assert.Equal(t, SidePeer, sent[0].Side)
	assert.Empty(t, w.f.Peer.Replications)

	f = leftoverFacts()
	f.Home.Replications = nil
	f.Peer.Agent.Connected = false
	p, _ = planOf(f, GroupUnprotect)
	assert.Contains(t, blockerCodes(p), BlockAgentDisconnected)

	none := unprotectedFacts()
	p, _ = planOf(none, GroupUnprotect)
	assert.Contains(t, blockerCodes(p), BlockNoClaims)
}

// A run an earlier build started recorded the active side's replication as the
// claim's source replication, with one step: it still deletes by that UID.
func TestAnUnprotectRunOfAnEarlierBuildStillDeletesByItsUID(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupUnprotect, "")
	for i := range r.Claims {
		r.Claims[i].SourceReplicationUID, r.Claims[i].TargetReplicationUID = r.Claims[i].TargetReplicationUID, ""
	}
	w, _ := newWorld(f)
	r, sent := drive(r, w, 20, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Len(t, sent, 1)
	for _, c := range sent[0].Input.Claims {
		assert.Equal(t, "rep-"+c.Name, c.ReplicationUID)
	}
	assert.Empty(t, w.f.Home.Replications)
}

// Criterion 18: a leftover on the standby that drifted since the plan (no longer
// Cefiro's, or another object) is left alone: the active side's replications are
// already deleted, so the run ends succeeded with the step's note instead of
// stopping half done on a refusal a resume would repeat. The same refusal on the
// active side's step still stops the run.
func TestUnprotectLeavesADriftedStandbyLeftoverAlone(t *testing.T) {
	for _, code := range []string{CodeNotCefiro, CodeUIDMismatch} {
		t.Run(code, func(t *testing.T) {
			f := leftoverFacts()
			r, _, _ := startRun(f, GroupUnprotect, "")
			w, _ := newWorld(f)
			refuse := func(cmd Command, _ Run) (*Result, bool) {
				if cmd.Side != SidePeer {
					return nil, false
				}
				return &Result{Protocol: 1, Action: cmd.Action, Code: code, Message: "the replication of data is not the one the request names",
					Claims: []ClaimResult{{Name: "data", Outcome: OutcomeRefused, Code: code}}}, true
			}
			r, sent := drive(r, w, 30, refuse)
			assert.Equal(t, RunSucceeded, r.Outcome)
			assert.Len(t, sent, 2)
			assert.Equal(t, StepSucceeded, r.Steps[1].Status)
			assert.Equal(t, code, r.Steps[1].Code)
			assert.Contains(t, r.Steps[1].Message, "Left alone")
			assert.Contains(t, r.Steps[1].Message, "not the one the request names", "the agent's reason is kept")
			assert.Empty(t, w.f.Home.Replications, "the active side's are deleted")
			assert.Len(t, w.f.Peer.Replications, 2, "the standby's stay")
		})
	}

	f := leftoverFacts()
	r, _, _ := startRun(f, GroupUnprotect, "")
	w, _ := newWorld(f)
	r, _ = drive(r, w, 30, func(cmd Command, _ Run) (*Result, bool) {
		if cmd.Side != SideHome {
			return nil, false
		}
		return &Result{Protocol: 1, Action: cmd.Action, Code: CodeUIDMismatch, Message: "no",
			Claims: []ClaimResult{{Name: "data", Outcome: OutcomeRefused, Code: CodeUIDMismatch}}}, true
	})
	assert.Equal(t, PhaseStopped, r.Phase, "the active side's step keeps stopping the run")
	assert.NotEqual(t, StepSucceeded, r.Steps[0].Status)
}

// Criterion 18: after a relocate or a failover the standby keeps the claim and the volume a recovery created there (or,
// after a relocate, the original ones): Ceph deletes the image behind each when mirroring is disabled, so the claims
// point at nothing, and the namespace can form a group of its own from them. The plan says so and names them; Cefiro
// deletes nothing new.
func TestUnprotectNotesTheClaimsAndVolumesTheStandbyKeeps(t *testing.T) {
	note := func(p Plan) string {
		for _, n := range p.Notes {
			if strings.Contains(n, "keeps claim") {
				return n
			}
		}
		return ""
	}
	// After a relocate the standby is the old home: its original claims are bound to the record's volumes.
	f := settledRelocateFacts()
	p, _ := planOf(f, GroupUnprotect)
	require.True(t, p.CanRun, "%v", blockerCodes(p))
	n := note(p)
	require.NotEmpty(t, n, "%v", p.Notes)
	assert.Contains(t, n, "Cluster home-c (home side, agent home-c) keeps claim data (volume pvc-data), claim wal (volume pvc-wal)")
	assert.Contains(t, n, "point at nothing")
	assert.Contains(t, n, "Cefiro deletes no claim or volume")
	assert.Contains(t, n, "group of its own")
	assert.Equal(t, 1, strings.Count(strings.Join(p.Notes, "\n"), "keeps claim"))

	// After a failback the standby's claim is the one a recovery created, named by its annotation, with another volume name.
	f = settledRelocateFacts()
	f.Home.Claims = []ClaimFacts{{Name: "data", UID: "c1", StorageClass: "rbd", VolumeName: "pvc-recovered", Phase: "Bound", RecoveredFrom: "cl-peer-c"}}
	p, _ = planOf(f, GroupUnprotect)
	assert.Contains(t, note(p), "keeps claim data (volume pvc-recovered), bound to a volume Cefiro recovered there")
	assert.NotContains(t, note(p), "wal")

	// A claim of the same name that is neither recovered nor bound to the record's volume is another application's: not named.
	f = settledRelocateFacts()
	f.Home.Claims = []ClaimFacts{{Name: "data", UID: "c1", StorageClass: "rbd", VolumeName: "pvc-other", Phase: "Bound"}}
	p, _ = planOf(f, GroupUnprotect)
	assert.Empty(t, note(p))

	// A group never moved has nothing on the standby, and the note says nothing.
	p, _ = planOf(protectedFacts(), GroupUnprotect)
	assert.Empty(t, note(p))
}
