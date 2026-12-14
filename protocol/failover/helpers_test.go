package failover

import (
	"fmt"
	"slices"
	"sort"
	"time"
)

var t0 = time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)

const (
	homeFSID = "aaaaaaaa-1111-4111-8111-111111111111"
	peerFSID = "bbbbbbbb-2222-4222-8222-222222222222"
	testNS   = "app"
)

func ptr[T any](v T) *T { return &v }

func recFor(i int, name string) *RecoveryRecord {
	uuid := fmt.Sprintf("0123abcd-0000-4000-8000-%012d", i)
	image := "csi-vol-" + uuid
	return &RecoveryRecord{
		Protocol: 1, PersistentVolume: "pvc-" + name, Driver: "rook-ceph.rbd.csi.ceph.com",
		VolumeHandle:     "0001-0009-rook-ceph-0000000000000001-" + uuid,
		VolumeAttributes: map[string]string{"imageName": image, "pool": "rbdpool", "clusterID": "rook-ceph"},
		AccessModes:      []string{"ReadWriteOnce"}, Capacity: "1Gi", StorageClass: "rbd",
		Pool: "rbdpool", Image: image, ClusterID: "rook-ceph",
	}
}

func testAgent(id, name string) AgentFacts {
	return AgentFacts{ID: id, ProjectID: "proj", Name: name, Connected: true,
		Capabilities: []string{mirroringCapability, Capability, CapabilityClassHash}, ExecutesVolumes: ptr(true)}
}

func testSide(name, fsid, agent string, poolID int, pulledBy string) Side {
	return Side{
		Agent:              testAgent(agent, name),
		Cluster:            ClusterFacts{ID: "cl-" + name, Name: name, Namespace: "rook-ceph", UID: "uid-" + name, FSID: fsid, ObservedAt: ptr(t0.Add(-time.Minute))},
		Driver:             DriverFacts{Found: true, Name: "rook-ceph.rbd.csi.ceph.com", Namespace: "rook-ceph", DeployCSIAddons: true, GenerateOMapInfo: true},
		CSIAddonsConnected: true, RBDMirrorReady: true,
		Pools: map[string]PoolFacts{"rbdpool": {Name: "rbdpool", UID: "pool-" + name, PoolID: ptr(poolID), Mode: "image", PulledBy: []string{pulledBy}, Protected: true}},
		StorageClasses: map[string]StorageClassFacts{"rbd": {Name: "rbd", Provisioner: "rook-ceph.rbd.csi.ceph.com", Pool: "rbdpool",
			ClusterID: "rook-ceph", SecretName: "csi-secret", SecretNamespace: "rook-ceph"}},
		Classes:  map[string]ClassFacts{},
		Mappings: nil,
		Images:   map[string]ImageFacts{},
	}
}

func cefiroLabels() map[string]string { return CefiroLabels(GroupValue(homeFSID, peerFSID)) }

// protectedFacts is a protected group: claims data and wal on the home, each
// replicated primary, every prerequisite in place.
func protectedFacts() Facts {
	home := testSide("home-c", homeFSID, "agent-h", 1, peerFSID)
	peer := testSide("peer-c", peerFSID, "agent-p", 2, homeFSID)
	for i, n := range []string{"data", "wal"} {
		home.Claims = append(home.Claims, ClaimFacts{Name: n, UID: "claim-" + n, ResourceVersion: "10", StorageClass: "rbd",
			VolumeName: "pvc-" + n, Phase: "Bound", AccessModes: []string{"ReadWriteOnce"}, Storage: "1Gi", Labels: map[string]string{"app": "x"}})
		rec := recFor(i, n)
		home.Replications = append(home.Replications, ReplicationFacts{Name: n, UID: "rep-" + n, ResourceVersion: "5",
			Labels: cefiroLabels(), DataSource: n, Class: LegacyClassName("1h"), State: StatePrimary, StatusState: ReplicationStatusPrimary,
			Conditions: map[string]bool{ReplicationConditionCompleted: true}, LastSyncTime: ptr(t0.Add(-10 * time.Minute)), Recovery: rec, ObservedAt: ptr(t0.Add(-time.Minute))})
		key := ImageKey(rec.Pool, rec.RadosNamespace, rec.Image)
		home.Images[key] = ImageFacts{Primary: true, Mirrored: true, State: "enabled", ReplayState: ReplayStateReplaying}
		peer.Images[key] = ImageFacts{Mirrored: true, State: "enabled", ReplayState: ReplayStateReplaying, LastSyncedAt: ptr(t0.Add(-9 * time.Minute)), LagSeconds: ptr(int64(30 + i))}
	}
	for _, s := range []*Side{&home, &peer} {
		s.Classes[LegacyClassName("1h")] = ClassFacts{Name: LegacyClassName("1h"), Interval: "1h", Cefiro: true}
		s.Mappings = []string{MappingName(GroupValue(homeFSID, peerFSID))}
	}
	return Facts{Now: t0, Namespace: testNS, Home: home, Peer: peer}
}

func testKey() GroupKey {
	return GroupKey{HomeClusterID: "cl-home-c", Namespace: testNS, PeerClusterID: "cl-peer-c"}
}

func (f *Facts) sp(name string) *Side {
	if name == SidePeer {
		return &f.Peer
	}
	return &f.Home
}

// repOf finds a Cefiro replication of a claim on a side, for edits.
func (f *Facts) repOf(side, claim string) *ReplicationFacts {
	s := f.sp(side)
	for i := range s.Replications {
		if s.Replications[i].DataSource == claim && HasCefiroLabels(s.Replications[i].Labels, GroupValue(homeFSID, peerFSID)) {
			return &s.Replications[i]
		}
	}
	return nil
}

func planOf(f Facts, action string) (Plan, Group) {
	g := BuildGroup(testKey(), f)
	return BuildPlan(f, g, PlanRequest{Action: action}), g
}

func blockerCodes(p Plan) []string {
	var out []string
	for _, b := range p.Blockers {
		out = append(out, b.Code)
	}
	sort.Strings(out)
	return out
}

// approveFor builds the approval a plan asks for.
func approveFor(p Plan, guard string) Approval {
	a := Approval{ReviewToken: p.ReviewToken}
	switch p.Approval.Kind {
	case ApprovalNamespace:
		a.Typed = p.Approval.Expect
	case ApprovalFailover:
		a.Typed, a.Guard = p.Approval.Expect, guard
		if guard == GuardStatement {
			a.Statement = p.Approval.Statement
		}
	case ApprovalFailback:
		a.Typed, a.Word, a.Claims = p.Approval.Expect, p.Approval.Word, slices.Clone(p.Resync)
	}
	return a
}

// A world answers commands the way a cooperative pair of clusters would,
// changing the facts as the writes would.
type world struct {
	f      *Facts
	nextID int
	// demoted is, per claim, the side whose image was demoted last and the
	// mirror snapshot that demotion made there; nextSnap numbers them.
	demoted  map[string]worldDemotion
	nextSnap uint64
	// oldAgents are the sides whose agent predates the mirror snapshot
	// fields: it reports none and proves a demotion by the status alone.
	oldAgents map[string]bool
	// journal says the images are mirrored in journal mode.
	journal bool
}

type worldDemotion struct {
	side string
	snap uint64
}

func (w *world) uid(prefix string) string { w.nextID++; return fmt.Sprintf("%s-%d", prefix, w.nextID) }

// mirrorUUIDOf is the mirror UUID of a side's pool in the world.
func mirrorUUIDOf(side string) string {
	if side == SidePeer {
		return "08a5236c-2222-4222-8222-222222222222"
	}
	return "0a0a0a0a-1111-4111-8111-111111111111"
}

// demote records that a side's image of a claim was demoted: a new mirror
// snapshot, its own demotion.
func (w *world) demote(side, claim string) {
	if w.demoted == nil {
		w.demoted = map[string]worldDemotion{}
	}
	w.nextSnap++
	w.demoted[claim] = worldDemotion{side: side, snap: 100 + w.nextSnap}
}

// demotionOf is the reference the world's source agent would name for a
// claim's last demotion.
func (w *world) demotionOf(claim string) *DemotionRef {
	d, ok := w.demoted[claim]
	if !ok {
		return nil
	}
	return &DemotionRef{MirrorUUID: mirrorUUIDOf(d.side), SnapID: d.snap}
}

// imageFor is the live read of a claim's image on a side: primary where the
// side's replication is, its own demotion on the side demoted last, and on
// the other side the copy of that demotion once the demoted side's
// replication reports Secondary. ref is the demotion the request named.
func (w *world) imageFor(side, claim string, rec *RecoveryRecord, ref *DemotionRef) ImageState {
	f := w.f
	own := f.repOf(side, claim)
	other := f.repOf(Other(side), claim)
	primary := own != nil && own.State == StatePrimary
	im := ImageState{Claim: claim, Pool: rec.Pool, Image: rec.Image, Exists: true, Mirrored: true, Primary: primary}
	old := w.oldAgents[side]
	if !old {
		im.MirrorMode, im.MirrorUUID = MirrorModeSnapshot, mirrorUUIDOf(side)
		if w.journal {
			im.MirrorMode = MirrorModeJournal
		}
	}
	if primary {
		return im
	}
	im.LocalState = "up+replaying"
	d, demoted := w.demoted[claim]
	arrived := demoted && d.side == Other(side) && other != nil && other.StatusState == ReplicationStatusSecondary
	switch {
	case old || w.journal:
		im.DemotionReceived = other != nil && other.StatusState == ReplicationStatusSecondary
	case demoted && d.side == side:
		im.LocalState = "up+unknown"
		im.MirrorSnapshot = &MirrorSnapshotState{ID: d.snap, State: MirrorSnapshotPrimaryDemoted, Complete: true}
	case arrived:
		im.LocalState = "up+unknown"
		im.MirrorSnapshot = &MirrorSnapshotState{ID: 900 + d.snap, State: MirrorSnapshotNonPrimaryDemoted, Complete: true,
			PrimaryMirrorUUID: mirrorUUIDOf(d.side), PrimarySnapID: d.snap}
		im.DemotionReceived = im.MirrorSnapshot.CopyOf(ref)
	default:
		im.MirrorSnapshot = &MirrorSnapshotState{ID: 50, State: MirrorSnapshotNonPrimary, Complete: true,
			PrimaryMirrorUUID: mirrorUUIDOf(Other(side)), PrimarySnapID: 40}
	}
	if !im.DemotionReceived {
		im.DemotionDetail = "its newest mirror snapshot is not the copy of the named demotion"
	}
	return im
}

// apply performs the writes of a command on the facts and answers it.
func (w *world) apply(cmd Command, claimRecs map[string]*RecoveryRecord) *Result {
	f := w.f
	s := f.sp(cmd.Side)
	label := GroupValue(homeFSID, peerFSID)
	res := &Result{Protocol: 1, Action: cmd.Action}
	switch cmd.Action {
	case ActionConsumers:
	case ActionImageState:
		for _, c := range cmd.Input.Claims {
			rec := c.Recovery
			if rec == nil {
				rec = claimRecs[c.Name]
			}
			res.Images = append(res.Images, w.imageFor(cmd.Side, c.Name, rec, c.Demotion))
		}
	case ActionProtect:
		s.Classes[cmd.Input.Class.Name] = ClassFacts{Name: cmd.Input.Class.Name, Interval: cmd.Input.Class.Interval, Cefiro: true}
		s.Mappings = append(s.Mappings, cmd.Input.Mapping.Name)
		for _, c := range cmd.Input.Claims {
			if f.repOf(cmd.Side, c.Name) == nil {
				s.Replications = append(s.Replications, ReplicationFacts{Name: c.Name, UID: w.uid("rep"), Labels: CefiroLabels(label), DataSource: c.Name,
					Class: cmd.Input.Class.Name, State: StatePrimary, StatusState: ReplicationStatusPrimary, Conditions: map[string]bool{ReplicationConditionCompleted: true},
					Recovery: claimRecs[c.Name]})
			}
			res.Claims = append(res.Claims, ClaimResult{Name: c.Name, Outcome: OutcomeCreated})
		}
	case ActionUnprotect:
		for _, c := range cmd.Input.Claims {
			s.Replications = slices.DeleteFunc(s.Replications, func(r ReplicationFacts) bool { return r.UID == c.ReplicationUID })
			res.Claims = append(res.Claims, ClaimResult{Name: c.Name, Outcome: OutcomeDeleted})
		}
	case ActionSetState:
		for _, c := range cmd.Input.Claims {
			rep := f.repOf(cmd.Side, c.Name)
			if rep == nil {
				s.Replications = append(s.Replications, ReplicationFacts{Name: c.Name, UID: w.uid("rep"), Labels: CefiroLabels(label), DataSource: c.Name, Class: c.Class, Recovery: c.Recovery})
				rep = &s.Replications[len(s.Replications)-1]
			}
			switch d, demoted := w.demoted[c.Name]; {
			case cmd.Input.State == StateSecondary && rep.State == StatePrimary:
				w.demote(cmd.Side, c.Name)
			case cmd.Input.State != StateSecondary && demoted && d.side == cmd.Side:
				// Promoted again, or recreated by a resync: its demotion is no
				// longer the image's newest mirror snapshot.
				delete(w.demoted, c.Name)
			}
			rep.State = cmd.Input.State
			rep.ObservedAt = ptr(f.Now.Add(time.Second))
			rep.Conditions = map[string]bool{ReplicationConditionCompleted: true}
			switch cmd.Input.State {
			case StatePrimary:
				rep.StatusState = ReplicationStatusPrimary
			default:
				rep.StatusState = ReplicationStatusSecondary
			}
			res.Claims = append(res.Claims, ClaimResult{Name: c.Name, Outcome: OutcomePatched, ReplicationUID: rep.UID})
		}
	case ActionRecoverClaims:
		for _, c := range cmd.Input.Claims {
			if !cmd.Input.DryRun {
				s.Claims = append(s.Claims, ClaimFacts{Name: c.Name, UID: w.uid("claim"), StorageClass: c.Spec.StorageClass, VolumeName: c.Recovery.PersistentVolume, Phase: "Bound"})
			}
			res.Claims = append(res.Claims, ClaimResult{Name: c.Name, Outcome: OutcomeCreated})
		}
	case ActionFence:
		fe := FenceFacts{Name: FenceName(runIDOfFence), UID: w.uid("fence"), Labels: CefiroLabels(label), State: FenceStateFenced, Result: "Succeeded", Generation: 1, CIDRs: []string{"10.0.0.1/32"}}
		fe.Labels[RunLabel] = runIDOfFence
		s.Fences = append(s.Fences, fe)
		res.Fence = &FenceResult{Name: fe.Name, UID: fe.UID, CIDRs: fe.CIDRs, Result: "Succeeded", Confirmed: true}
	case ActionUnfence:
		s.Fences = slices.DeleteFunc(s.Fences, func(fe FenceFacts) bool { return fe.UID == cmd.Input.FenceUID })
		res.Fence = &FenceResult{Name: cmd.Input.FenceName}
	}
	return res
}

// runIDOfFence is the run ID the tests use, so the world names fences as the
// domain expects.
const runIDOfFence = "0123abcd-4444-4444-8444-444444444444"

func recMap(f Facts) map[string]*RecoveryRecord {
	m := map[string]*RecoveryRecord{}
	for _, side := range []Side{f.Home, f.Peer} {
		for _, r := range side.Replications {
			if r.Recovery != nil {
				m[r.DataSource] = r.Recovery
			}
		}
	}
	return m
}

// drive runs a run to its end or its first stop against a cooperative world.
// before is called ahead of every send and may change the world or answer it.
func drive(r Run, w *world, maxPasses int, hook func(cmd Command, r Run) (override *Result, handled bool)) (Run, []Command) {
	var sent []Command
	recs := recMap(*w.f)
	for pass := 0; pass < maxPasses; pass++ {
		w.f.Now = w.f.Now.Add(20 * time.Second)
		r = Settle(r, *w.f)
		d := Next(r, *w.f)
		r = Apply(r, d, w.f.Now)
		if d.End != "" || d.Stop != "" {
			return r, sent
		}
		if d.Send == nil {
			continue
		}
		id := d.CommandID
		if id == "" {
			id = fmt.Sprintf("cmd-%d", pass)
		}
		r = Sent(r, d.Step, id, w.f.Now)
		sent = append(sent, *d.Send)
		if hook != nil {
			if res, handled := hook(*d.Send, r); handled {
				r = Answered(r, d.Step, res, false, "", w.f.Now)
				continue
			}
		}
		res := w.apply(*d.Send, recs)
		r = Answered(r, d.Step, res, false, "", w.f.Now)
	}
	return r, sent
}

// startRun builds the plan of an action from facts and starts its run.
func startRun(f Facts, action, guard string) (Run, Plan, Group) {
	p, g := planOf(f, action)
	if !p.CanRun {
		panic(fmt.Sprintf("plan of %s is blocked: %v", action, blockerCodes(p)))
	}
	r, err := NewRun(p, f, g, runIDOfFence, "actor", approveFor(p, guard), f.Now)
	if err != nil {
		panic(err)
	}
	return r, p, g
}

// reportedAfterTheRun makes both sides' replication rows as new as t0, after any run the facts carry: a split read
// from the replications only counts rows reported after the last run ended.
func (f *Facts) reportedAfterTheRun() {
	for _, s := range []*Side{&f.Home, &f.Peer} {
		for i := range s.Replications {
			s.Replications[i].ObservedAt = ptr(t0)
		}
	}
}
