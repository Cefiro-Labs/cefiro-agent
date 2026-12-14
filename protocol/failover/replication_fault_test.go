package failover

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var groupClaimNames = []string{"data", "wal"}

// demotedReplication is a replication CSI-Addons demoted to Secondary, as the lab read it: Degraded (VolumeDegraded)
// and Resyncing both true, which it keeps for as long as the replication exists.
func demotedReplication(claim string, rec *RecoveryRecord) ReplicationFacts {
	return ReplicationFacts{Name: claim, UID: "demoted-" + claim, Labels: cefiroLabels(), DataSource: claim, Class: LegacyClassName("1h"),
		State: StateSecondary, StatusState: ReplicationStatusSecondary, Recovery: rec, ObservedAt: ptr(t0),
		Conditions: map[string]bool{ReplicationConditionDegraded: true, ReplicationConditionResyncing: true}}
}

// settledRelocateFacts is a relocate home to peer that ended 30 s before t0, read after both clusters reported
// again: the peer's replications are Primary and Completed and its images primary; the home's are demoted Secondary
// with Degraded and Resyncing true, and its images are the replaying copies.
func settledRelocateFacts() Facts {
	f := relocatedFacts()
	f.Home.Cluster.ObservedAt, f.Peer.Cluster.ObservedAt = ptr(t0), ptr(t0)
	for i, n := range groupClaimNames {
		rec := recFor(i, n)
		k := ImageKey(rec.Pool, rec.RadosNamespace, rec.Image)
		f.Home.Images[k] = ImageFacts{Mirrored: true, State: "enabled", ReplayState: ReplayStateReplaying, LastSyncedAt: ptr(t0.Add(-time.Minute)), LagSeconds: ptr(int64(20))}
		f.Peer.Images[k] = ImageFacts{Primary: true, Mirrored: true, State: "enabled", ReplayState: ReplayStateReplaying}
		home := f.repOf(SideHome, n)
		*home = demotedReplication(n, rec)
		home.UID, home.ResourceVersion = "rep-"+n, "5"
		peer := f.repOf(SidePeer, n)
		peer.Conditions, peer.ObservedAt, peer.Recovery = map[string]bool{ReplicationConditionCompleted: true}, ptr(t0), rec
	}
	return f
}

func claimKey(i int, n string) string {
	rec := recFor(i, n)
	return ImageKey(rec.Pool, rec.RadosNamespace, rec.Image)
}

// Criteria 6, 19 and 40: CSI-Addons leaves Degraded and Resyncing true on every replication it demoted to Secondary.
// That is its normal reading of a copy, so it counts only while Ceph itself does not show the copy healthy; Degraded on
// any other replication, and a resync asked for and not finished, still degrade the group. One rule serves the state,
// the relocate plan's refusal and the alert facts.
func TestADemotedSecondaryIsDegradedOnlyWhenCephDoesNotShowItsCopyHealthy(t *testing.T) {
	cases := []struct {
		name      string
		mut       func(f *Facts)
		want      string
		reason    string   // part of the first reason when degraded
		faultName []string // the replications the alert facts name
	}{
		{"demoted Secondary, Degraded and Resyncing, copy replaying", func(f *Facts) {}, GroupProtected, "", nil},
		{"demoted Secondary whose copy is stopped", func(f *Facts) {
			im := f.Home.Images[claimKey(0, "data")]
			im.ReplayState = "up+stopped"
			f.Home.Images[claimKey(0, "data")] = im
		}, GroupDegraded, "The replication of claim data on the home side is degraded and its copy is up+stopped, not replaying.", []string{"data"}},
		{"demoted Secondary whose copy is in error", func(f *Facts) {
			im := f.Home.Images[claimKey(1, "wal")]
			im.ReplayState = "up+error"
			f.Home.Images[claimKey(1, "wal")] = im
		}, GroupDegraded, "claim wal on the home side is degraded and its copy is up+error", []string{"wal"}},
		{"demoted Secondary whose copy reports no status", func(f *Facts) {
			im := f.Home.Images[claimKey(0, "data")]
			im.ReplayState = ""
			f.Home.Images[claimKey(0, "data")] = im
		}, GroupDegraded, "Ceph reports no replay status", []string{"data"}},
		{"demoted Secondary without an image in Ceph", func(f *Facts) { delete(f.Home.Images, claimKey(0, "data")) },
			GroupDegraded, "Ceph reports no image for it", []string{"data"}},
		{"demoted Secondary whose image is not mirrored", func(f *Facts) {
			im := f.Home.Images[claimKey(0, "data")]
			im.Mirrored = false
			f.Home.Images[claimKey(0, "data")] = im
		}, GroupDegraded, "its image is not mirrored", []string{"data"}},
		{"Primary replication degraded", func(f *Facts) { f.repOf(SidePeer, "data").Conditions[ReplicationConditionDegraded] = true },
			GroupDegraded, "The replication of claim data on the peer side is degraded.", []string{"data"}},
		{"replication whose status is unknown and Degraded", func(f *Facts) {
			r := f.repOf(SideHome, "wal")
			r.StatusState = ReplicationStatusUnknown
		}, GroupDegraded, "claim wal on the home side is degraded.", []string{"wal"}},
		{"resync asked for and not finished", func(f *Facts) {
			f.repOf(SideHome, "data").State = StateResync
		}, GroupDegraded, "The replication of claim data on the home side is still resyncing.", []string{"data"}},
		{"resync asked for and finished", func(f *Facts) {
			r := f.repOf(SideHome, "data")
			r.State = StateResync
			r.Conditions[ReplicationConditionResyncing] = false
		}, GroupProtected, "", nil},
		{"resync not asked for, Resyncing and not Degraded", func(f *Facts) {
			r := f.repOf(SideHome, "data")
			r.Conditions[ReplicationConditionDegraded] = false
		}, GroupProtected, "", nil},
		// The other shape of a healthy standby (lab, 2026-11-14): CSI-Addons last reconciled the replication before
		// the other side's promote, so it never set Degraded or Resyncing on it.
		{"demoted Secondary with Degraded=False and Resyncing=False, copy replaying reads protected", func(f *Facts) {
			for _, n := range groupClaimNames {
				r := f.repOf(SideHome, n)
				r.Conditions = map[string]bool{ReplicationConditionCompleted: true, ReplicationConditionDegraded: false, ReplicationConditionResyncing: false}
			}
		}, GroupProtected, "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := settledRelocateFacts()
			tc.mut(&f)
			g := BuildGroup(testKey(), f)
			require.Equal(t, tc.want, g.State, "%v", g.Reasons)
			var names []string
			for _, ft := range g.ReplicationFaults {
				names = append(names, ft.Name)
			}
			assert.Equal(t, tc.faultName, names, "the alert facts name the replications the state counts")
			p, _ := planOf(f, GroupRelocate)
			if tc.want == GroupProtected {
				assert.Equal(t, SidePeer, g.Active)
				assert.Equal(t, SidePeer, g.Claims[0].PrimaryOn, "primary_on is served once both sides reported after the run")
				assert.True(t, p.CanRun, "the relocate back is offered: %v", blockerCodes(p))
				return
			}
			assert.Contains(t, g.Reasons[0], tc.reason)
			assert.Contains(t, blockerCodes(p), BlockNotProtected)
		})
	}
}

// Criterion 18: a replication left on the standby whose image Ceph has deleted is no healthy copy, whatever CSI-Addons
// says of it: it keeps the group degraded until a second unprotect step removes it. Without the Degraded condition it
// is not read at all.
func TestAStandbyLeftoverWithoutAnImageStaysDegraded(t *testing.T) {
	f := protectedFacts()
	f.Home.Replications = nil
	f.Peer.Replications = []ReplicationFacts{demotedReplication("data", recFor(0, "data"))}
	delete(f.Peer.Images, claimKey(0, "data"))
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupDegraded, g.State, "%v", g.Reasons)
	require.Len(t, g.ReplicationFaults, 1)
	assert.Equal(t, SidePeer, g.ReplicationFaults[0].Side)

	f.Peer.Replications[0].Conditions = map[string]bool{ReplicationConditionCompleted: true}
	assert.Empty(t, BuildGroup(testKey(), f).ReplicationFaults)
}

// Criteria 6 and 19: after a failback the old active side resyncs and ends demoted: the same Secondary reading, so the
// group is protected again with the side that took over as active, and a relocate back is offered.
func TestAFailbackLeavesTheGroupProtected(t *testing.T) {
	f := settledRelocateFacts()
	f.LastRun.Action, f.LastRun.Target = GroupFailback, SideHome
	f.repOf(SideHome, "data").State = StateResync // the resync's spec stays; it finished
	f.repOf(SideHome, "data").Conditions[ReplicationConditionResyncing] = false
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupProtected, g.State, "%v", g.Reasons)
	p, _ := planOf(f, GroupRelocate)
	assert.True(t, p.CanRun, "%v", blockerCodes(p))
}

// Criteria 6 and 19 (settling): the images, the pools' verdicts and the side that is primary come from the mirroring
// observation, taken every 2 minutes, so right after any run they are those from before it. The group reads unknown,
// saying it waits for the next observation, until both sides have reported after the run; then what they say counts.
func TestTheGroupWaitsForTheMirroringObservationAfterARun(t *testing.T) {
	// A protect that ended 30 s before t0; both clusters last reported a minute before t0, before the run ended.
	justProtected := func() Facts {
		f := protectedFacts()
		end := t0.Add(-30 * time.Second)
		f.LastRun = &Run{ID: "run-p", Action: GroupProtect, Outcome: RunSucceeded, Source: SideHome, Target: SideHome, EndedAt: &end, Phase: PhaseEnded}
		f.Home.Cluster.ObservedAt, f.Peer.Cluster.ObservedAt = ptr(t0.Add(-time.Minute)), ptr(t0.Add(-time.Minute))
		// The observation predates the protect: it holds no mirrored image of the claims yet, and the pool reads as
		// one whose only fault is images that are not mirrored, so the group's own images are judged one by one.
		poolOnlyUnmirrored(&f)
		f.Home.Images, f.Peer.Images = map[string]ImageFacts{}, map[string]ImageFacts{}
		return f
	}
	f := justProtected()
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupUnknown, g.State, "not degraded on an observation older than the run: %v", g.Reasons)
	require.Len(t, g.Reasons, 2, "both sides are named")
	assert.Contains(t, g.Reasons[0], "older than the last run of the group: waiting for its next mirroring observation")
	assert.Contains(t, g.Reasons[0], "the next in about 60 seconds")
	for _, row := range g.Claims {
		assert.Empty(t, row.PrimaryOn, "primary_on is not served from an observation older than the run")
	}
	p, _ := planOf(f, GroupRelocate)
	assert.Contains(t, blockerCodes(p), BlockNotProtected, "relocate waits")

	// One side reported since: still unknown, naming the other.
	f = justProtected()
	f.Peer.Cluster.ObservedAt = ptr(t0)
	g = BuildGroup(testKey(), f)
	assert.Equal(t, GroupUnknown, g.State)
	require.Len(t, g.Reasons, 1)
	assert.Contains(t, g.Reasons[0], "home-c")

	// Both reported after the run: a real degraded state shows, and a healthy one is protected.
	f = justProtected()
	f.Home.Cluster.ObservedAt, f.Peer.Cluster.ObservedAt = ptr(t0), ptr(t0)
	g = BuildGroup(testKey(), f)
	assert.Equal(t, GroupDegraded, g.State, "an unmirrored image is not hidden once a fresh observation says so")
	assert.Contains(t, g.Reasons[0], "is not mirrored")
	healthy := protectedFacts()
	f.Home.Images, f.Peer.Images = healthy.Home.Images, healthy.Peer.Images
	g = BuildGroup(testKey(), f)
	assert.Equal(t, GroupProtected, g.State, "%v", g.Reasons)
	assert.Equal(t, SideHome, g.Claims[0].PrimaryOn)

	// The wait is bounded: a side that never reports goes stale, and the existing rule names that.
	f = justProtected()
	f.Peer.Cluster.Stale = true
	g = BuildGroup(testKey(), f)
	assert.Equal(t, GroupUnknown, g.State)
	assert.Contains(t, g.Reasons[0], "missing or stale")

	// A group with no covered claim reads no observation: it is unprotected at once.
	f = justProtected()
	f.Home.Replications = nil
	assert.Equal(t, GroupUnprotected, BuildGroup(testKey(), f).State)

	// Without a finished run there is nothing to be older than.
	f = justProtected()
	f.LastRun = nil
	assert.Equal(t, GroupDegraded, BuildGroup(testKey(), f).State)
}

// Criteria 6 and 29: the settled reading also waits after a relocate, and a demoted Secondary is not counted from an
// image report that predates the run (the group is unknown meanwhile, so the alert facts hold it back too).
func TestARelocateIsReadOnlyFromObservationsAfterIt(t *testing.T) {
	f := settledRelocateFacts()
	f.Home.Cluster.ObservedAt = ptr(t0.Add(-time.Minute)) // the old side has not reported since
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupUnknown, g.State)
	assert.Empty(t, g.ReplicationFaults)
	for _, row := range g.Claims {
		assert.Equal(t, SidePeer, row.PrimaryOn, "the fresh side's report is served, the stale side's is not")
	}
	f.Peer.Cluster.ObservedAt = ptr(t0.Add(-time.Minute)) // neither has reported since
	for _, row := range BuildGroup(testKey(), f).Claims {
		assert.Empty(t, row.PrimaryOn)
	}
	f = settledRelocateFacts()
	f.Home.Cluster.ObservedAt = ptr(t0.Add(-time.Minute))
	for _, n := range groupClaimNames { // the stale old side still says primary: not served, the fresh side's word is
		k := claimKey(map[string]int{"data": 0, "wal": 1}[n], n)
		im := f.Home.Images[k]
		im.Primary = true
		f.Home.Images[k] = im
	}
	g = BuildGroup(testKey(), f)
	assert.Equal(t, GroupUnknown, g.State, "a split is not read from the stale side")
	for _, row := range g.Claims {
		assert.Equal(t, SidePeer, row.PrimaryOn)
	}
	p, _ := planOf(f, GroupRelocate)
	assert.Contains(t, blockerCodes(p), BlockNotProtected)
}

func TestNextObservationSaysRoughlyHowLongTheWaitIs(t *testing.T) {
	at := func(d time.Duration) *time.Time { return ptr(t0.Add(-d)) }
	assert.Equal(t, " (one is taken about every 2 minutes)", nextObservation(t0, nil))
	assert.Equal(t, " (one is taken about every 2 minutes)", nextObservation(time.Time{}, at(time.Minute)))
	assert.Equal(t, " (one is taken about every 2 minutes, and it is due now)", nextObservation(t0, at(3*time.Minute)))
	assert.Equal(t, " (one is taken about every 2 minutes, the next in about 2 minutes)", nextObservation(t0, at(5*time.Second)))
	assert.Equal(t, " (one is taken about every 2 minutes, the next in about 20 seconds)", nextObservation(t0, at(101*time.Second)))
	// A wait under a second is due now, never "the next in about 0 seconds" (lab, 2026-11-14).
	assert.Equal(t, " (one is taken about every 2 minutes, and it is due now)", nextObservation(t0, at(2*time.Minute)))
	assert.Equal(t, " (one is taken about every 2 minutes, and it is due now)", nextObservation(t0, at(2*time.Minute-500*time.Millisecond)))
	assert.Equal(t, " (one is taken about every 2 minutes, and it is due now)", nextObservation(t0, at(2*time.Minute-999*time.Millisecond)))
	assert.Equal(t, " (one is taken about every 2 minutes, the next in about 10 seconds)", nextObservation(t0, at(2*time.Minute-time.Second)))
}

// Criterion 8: after a failover the source cluster is down, so its observation stays older than the run for as long as
// the group is failed over. primary_on is not served from that stale side, but the target's fresh observation says
// where the volume is primary, which is when an operator needs it.
func TestAFailedOverGroupServesPrimaryOnFromTheFreshTarget(t *testing.T) {
	f := failedOverFacts()
	for i, n := range groupClaimNames {
		k := claimKey(i, n)
		f.Home.Images[k] = ImageFacts{Primary: true, Mirrored: true, State: "enabled"} // the dead source's last word
		f.Peer.Images[k] = ImageFacts{Primary: true, Mirrored: true, State: "enabled"}
	}
	f.Peer.Cluster.ObservedAt = ptr(t0)
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupFailedOver, g.State)
	require.Len(t, g.Claims, 2)
	for _, row := range g.Claims {
		assert.Equal(t, SidePeer, row.PrimaryOn)
	}

	// The target has not reported since the run either: nothing is served.
	f.Peer.Cluster.ObservedAt = ptr(t0.Add(-2 * time.Hour))
	for _, row := range BuildGroup(testKey(), f).Claims {
		assert.Empty(t, row.PrimaryOn)
	}
}
