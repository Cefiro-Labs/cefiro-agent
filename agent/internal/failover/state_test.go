package failover

import (
	"encoding/json"
	"testing"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// stateHarness is a side holding one claim and its replication in state, whose
// image reads as info.
func stateHarness(t *testing.T, state string, info cephcontract.MirrorImageInfo) *harness {
	t.Helper()
	h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)}, replication("data", state, true))
	h.session.images[imageKey("replicapool", "", imageName(uuid1))] = info
	return h
}

func claimOf(uid string) []wire.ClaimInput {
	return []wire.ClaimInput{{Name: "data", ReplicationUID: uid, Recovery: recordFor("data", uuid1)}}
}

// claimNaming is claimOf with the peer's demotion named, as a relocate's
// promote carries it.
func claimNaming(uid string, demotion *wire.DemotionRef) []wire.ClaimInput {
	claims := claimOf(uid)
	claims[0].Demotion = demotion
	return claims
}

func replicationState(h *harness) string {
	s, _, _ := unstructured.NestedString(h.dynamicGet(replicationGVR, appNS, "data").Object, "spec", "replicationState")
	return s
}

// Criterion 22: a promote that is not forced is refused, before any write,
// unless the live image is non-primary with the peer's demotion received.
func TestAPromoteNeedsTheDemotionReceivedUnlessForced(t *testing.T) {
	refused := map[string]cephcontract.MirrorImageInfo{
		"the peer's image is still primary": mirrored(false, "up+replaying", "replaying"),
		"the image is primary here":         mirrored(true, "up+stopped", "local image is primary"),
		"the image is not mirrored":         {Exists: true},
		"the image is gone":                 {},
	}
	for name, info := range refused {
		t.Run(name, func(t *testing.T) {
			h := stateHarness(t, wire.StateSecondary, info)
			resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Claims: claimOf("repl-uid-data")}))
			h.requireRefused(resp, res, wire.CodePeerStillPrimary)
			require.Equal(t, wire.StateSecondary, replicationState(h))
		})
	}
	t.Run("demotion received", func(t *testing.T) {
		h := stateHarness(t, wire.StateSecondary, mirrored(false, "up+stopped", "remote image demoted"))
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Claims: claimOf("repl-uid-data")}))
		h.requireOK(resp, res)
		require.Equal(t, wire.OutcomePatched, res.Claims[0].Outcome)
		require.Equal(t, wire.StatePrimary, replicationState(h))
	})
	t.Run("forced by a failover run", func(t *testing.T) {
		h := stateHarness(t, wire.StateSecondary, mirrored(false, "up+replaying", "replaying"))
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Force: true, Claims: claimOf("repl-uid-data")}))
		h.requireOK(resp, res)
		require.Equal(t, wire.StatePrimary, replicationState(h))
	})
}

// Criterion 22: the promote is accepted whenever it comes after the copy of the
// named demotion. The lab's first relocate across two clusters was refused
// here for good: the guard read 20 s after the wait's, when rbd-mirror had
// replaced "remote image demoted" by "remote image is not primary".
func TestAPromoteLongAfterTheDemotionIsAcceptedOnTheSnapshot(t *testing.T) {
	for name, info := range map[string]cephcontract.MirrorImageInfo{
		"the status moved on":        demotedCopy(),
		"both images non-primary":    withSnapshot(mirrored(false, "up+unknown", "status not found"), cephcontract.MirrorSnapshotNonPrimaryDemoted, true),
		"the standby daemon is down": withSnapshot(mirrored(false, "down+stopped", "stopped"), cephcontract.MirrorSnapshotNonPrimaryDemoted, true),
	} {
		t.Run(name, func(t *testing.T) {
			h := stateHarness(t, wire.StateSecondary, info)
			resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Claims: claimNaming("repl-uid-data", named())}))
			h.requireOK(resp, res)
			require.Equal(t, wire.OutcomePatched, res.Claims[0].Outcome)
			require.Equal(t, wire.StatePrimary, replicationState(h))
		})
	}
}

// Criterion 22: a newest mirror snapshot that is not the copy of the named
// demotion refuses the promote before any write, whatever the status says, and
// the refusal says what the read showed. A copied demotion alone is not
// enough: it must be the one the request names.
func TestAPromoteIsRefusedWhenTheNewestMirrorSnapshotIsNotTheCopyOfTheNamedDemotion(t *testing.T) {
	said := mirrored(false, "up+unknown", "remote image demoted")
	unread := snapshotMode(said)
	unread.MirrorSnapshotError = "rbd: snap list: ret=-110"
	journalUnread := said
	journalUnread.MirrorSnapshotError = "rbd: snap list: ret=-110"
	peerSaysPrimary := said
	peerSaysPrimary.Peers = []cephcontract.MirrorPeerStatus{{MirrorUUID: peerMirrorUUID, State: "up+stopped", Description: "local image is primary"}}
	copied := withSnapshot(said, cephcontract.MirrorSnapshotNonPrimaryDemoted, true)
	for _, tc := range []struct {
		name, shown string
		info        cephcontract.MirrorImageInfo
		named       *wire.DemotionRef
	}{
		{"an earlier demotion, the peer was promoted again and wrote since",
			"its newest mirror snapshot is the copy of another demotion than the one named (snapshot 40 of pool mirror " + peerMirrorUUID + ", not snapshot 41 of " + peerMirrorUUID + ")",
			copyOf(said, peerMirrorUUID, peerDemotionID-1), named()},
		{"the demotion of a third site",
			"its newest mirror snapshot is the copy of another demotion than the one named (snapshot 41 of pool mirror 0c0c0c0c-3333-4333-8333-333333333333, not snapshot 41 of " + peerMirrorUUID + ")",
			copyOf(said, "0c0c0c0c-3333-4333-8333-333333333333", peerDemotionID), named()},
		{"a copied demotion and a request that names none",
			"its newest mirror snapshot is a copied demotion, and the request names no demotion of the peer to tell it by", copied, nil},
		{"the peer's later snapshot arrived", "its newest mirror snapshot is non-primary and not demoted", withSnapshot(said, cephcontract.MirrorSnapshotNonPrimary, true), named()},
		{"the demotion is still being copied", "its newest mirror snapshot is the peer's demotion, not fully copied yet", withSnapshot(said, cephcontract.MirrorSnapshotNonPrimaryDemoted, false), named()},
		{"the newest snapshot is this side's own demotion", "its newest mirror snapshot is this side's own demotion", withSnapshot(said, cephcontract.MirrorSnapshotPrimaryDemoted, true), named()},
		{"the newest snapshot is a primary one", "its newest mirror snapshot is a primary one", withSnapshot(said, cephcontract.MirrorSnapshotPrimary, true), named()},
		{"snapshot mode, no mirror snapshot yet, the status says demoted", "it has no mirror snapshot yet", snapshotMode(said), named()},
		{"snapshot mode, the snapshot read failed, the status says demoted", "its mirror snapshots could not be read (rbd: snap list: ret=-110)", unread, named()},
		{"journal mode, the snapshot read failed, the status says demoted", "its mirror snapshots could not be read (rbd: snap list: ret=-110)", journalUnread, nil},
		{"journal mode, the status moved on", "its status is up+unknown, remote image is not primary", mirrored(false, "up+unknown", "remote image is not primary"), nil},
		{"journal mode, the peer's status says primary", "the peer's status says its image is primary", peerSaysPrimary, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := stateHarness(t, wire.StateSecondary, tc.info)
			resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Claims: claimNaming("repl-uid-data", tc.named)}))
			h.requireRefused(resp, res, wire.CodePeerStillPrimary)
			require.Contains(t, res.Message, "the image of data is not non-primary with the peer's demotion received: ")
			require.Contains(t, res.Message, tc.shown)
			require.Equal(t, wire.StateSecondary, replicationState(h))
			require.Empty(t, h.writes(), "refused before any write")
		})
	}
}

// One claim's refusal stops the whole request before the first claim is written
// (criterion 22).
func TestOneClaimsRefusalWritesNothingForTheOthers(t *testing.T) {
	h := newHarness(t, []runtime.Object{
		boundClaim("a", "pvc-a"), rbdVolume("pvc-a", "a", uuid1), boundClaim("b", "pvc-b"), rbdVolume("pvc-b", "b", "22222222-2222-4222-8222-222222222222"),
	}, replication("a", wire.StateSecondary, true), replication("b", wire.StateSecondary, true))
	h.session.images[imageKey("replicapool", "", imageName(uuid1))] = mirrored(false, "up+stopped", "remote image demoted")
	h.session.images[imageKey("replicapool", "", imageName("22222222-2222-4222-8222-222222222222"))] = mirrored(false, "up+replaying", "replaying")
	resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Claims: []wire.ClaimInput{{Name: "a"}, {Name: "b"}}}))
	h.requireRefused(resp, res, wire.CodePeerStillPrimary)
	require.Equal(t, wire.OutcomeRefused, res.Claims[1].Outcome)
}

// Criterion 36: the patch tests the replication's UID and resource version and
// replaces spec.replicationState alone.
func TestThePatchTestsUIDAndResourceVersionAndReplacesTheStateAlone(t *testing.T) {
	h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
	resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("repl-uid-data")}))
	h.requireOK(resp, res)
	var patch []byte
	for _, a := range h.dyn.Actions() {
		if p, ok := a.(ktesting.PatchAction); ok {
			patch = p.GetPatch()
			require.Equal(t, "application/json-patch+json", string(p.GetPatchType()))
		}
	}
	var ops []map[string]any
	require.NoError(t, json.Unmarshal(patch, &ops))
	require.Equal(t, []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": "repl-uid-data"},
		{"op": "test", "path": "/metadata/resourceVersion", "value": "7"},
		{"op": "replace", "path": "/spec/replicationState", "value": "secondary"},
	}, ops)
	require.Equal(t, []string{"patch volumereplications"}, h.writes())
}

// Criterion 36: a replication without Cefiro's labels, or with another UID, is
// never written.
func TestAReplicationOfAnotherOwnerOrUIDIsNeverWritten(t *testing.T) {
	t.Run("not Cefiro's", func(t *testing.T) {
		h := newHarness(t, nil, replication("data", wire.StatePrimary, false))
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("")}))
		h.requireRefused(resp, res, wire.CodeNotCefiro)
	})
	t.Run("another group's labels", func(t *testing.T) {
		other := replication("data", wire.StatePrimary, true)
		other.SetLabels(wire.CefiroLabels("dddddddd-eeeeeeee"))
		h := newHarness(t, nil, other)
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("")}))
		h.requireRefused(resp, res, wire.CodeNotCefiro)
	})
	t.Run("another UID", func(t *testing.T) {
		h := newHarness(t, nil, replication("data", wire.StatePrimary, true))
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("recreated")}))
		h.requireRefused(resp, res, wire.CodeUIDMismatch)
	})
	t.Run("absent without create", func(t *testing.T) {
		h := newHarness(t, nil)
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("")}))
		h.requireRefused(resp, res, wire.CodeInvalidRequest)
	})
	t.Run("CRD not installed", func(t *testing.T) {
		h := newHarness(t, nil)
		h.dyn.PrependReactor("get", "volumereplications", func(ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, errNoKind()
		})
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("")}))
		h.requireRefused(resp, res, wire.CodeKindNotInstalled)
	})
}

// A state already reached is unchanged and writes nothing, so a resumed step is
// idempotent.
func TestAStateAlreadyReachedWritesNothing(t *testing.T) {
	h := stateHarness(t, wire.StatePrimary, mirrored(true, "up+stopped", "local image is primary"))
	resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Claims: claimOf("repl-uid-data")}))
	h.requireOK(resp, res)
	require.Equal(t, wire.OutcomeUnchanged, res.Claims[0].Outcome)
	require.Empty(t, h.writes())
}

// Criterion 36 and 23: with Create and no replication, set_state creates it
// with Cefiro's labels, the request's record and autoResync false.
func TestSetStateCreatesTheReplicationWithAutoResyncOff(t *testing.T) {
	h := newHarness(t, nil)
	h.session.images[imageKey("replicapool", "", imageName(uuid1))] = mirrored(false, "up+stopped", "remote image demoted")
	claims := []wire.ClaimInput{{Name: "data", Create: true, Class: wire.LegacyClassName("1h"), Recovery: recordFor("data", uuid1)}}
	resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Claims: claims}))
	h.requireOK(resp, res)
	require.Equal(t, wire.OutcomeCreated, res.Claims[0].Outcome)
	obj := h.dynamicGet(replicationGVR, appNS, "data")
	auto, found, _ := unstructured.NestedBool(obj.Object, "spec", "autoResync")
	require.True(t, found)
	require.False(t, auto, "autoResync is false: a resync is only ever Cefiro's request")
	require.True(t, wire.HasCefiroLabels(obj.GetLabels(), group))
	_, err := wire.ParseRecovery(obj.GetAnnotations()[wire.RecoveryAnnotation])
	require.NoError(t, err)
	state, _, _ := unstructured.NestedString(obj.Object, "spec", "replicationState")
	require.Equal(t, "primary", state)
}

func TestCreatingAReplicationNeedsItsRecordAndClass(t *testing.T) {
	h := newHarness(t, nil)
	resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Force: true, Claims: []wire.ClaimInput{{Name: "data", Create: true}}}))
	h.requireRefused(resp, res, wire.CodeInvalidRequest)
}

// Criterion 31: a resync is refused, before any write, for a replication whose
// image is primary.
func TestAResyncOfAPrimaryImageIsRefused(t *testing.T) {
	h := stateHarness(t, wire.StateSecondary, mirrored(true, "up+stopped", "local image is primary"))
	resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateResync, Claims: claimOf("repl-uid-data")}))
	h.requireRefused(resp, res, wire.CodeImagePrimary)
	require.Equal(t, wire.StateSecondary, replicationState(h))

	h = stateHarness(t, wire.StateSecondary, mirrored(false, "up+error", "split-brain"))
	resp, res = h.do(request(wire.ActionSetState, wire.Input{State: wire.StateResync, Claims: claimOf("repl-uid-data")}))
	h.requireOK(resp, res)
	require.Equal(t, wire.StateResync, replicationState(h))
}

// Criterion 24 (the abort's restore): a restore is refused when the peer's
// image is primary, and otherwise promotes without the demotion check.
func TestARestoreIsRefusedWhenThePeerIsPrimary(t *testing.T) {
	peerPrimaryInfo := mirrored(false, "up+stopped", "remote image demoted")
	peerPrimaryInfo.Peers = []cephcontract.MirrorPeerStatus{{MirrorUUID: "peer", State: "up+stopped", Description: "local image is primary"}}
	h := stateHarness(t, wire.StateSecondary, peerPrimaryInfo)
	resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Restore: true, Claims: claimOf("repl-uid-data")}))
	h.requireRefused(resp, res, wire.CodeImagePrimary)

	// A restore does not wait for the demotion the run itself made: the image is non-primary and the peer is not primary.
	h = stateHarness(t, wire.StateSecondary, mirrored(false, "up+replaying", "replaying"))
	resp, res = h.do(request(wire.ActionSetState, wire.Input{State: wire.StatePrimary, Restore: true, Claims: claimOf("repl-uid-data")}))
	h.requireOK(resp, res)
	require.Equal(t, wire.StatePrimary, replicationState(h))
}
