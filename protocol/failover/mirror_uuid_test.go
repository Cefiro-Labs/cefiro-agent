package failover

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// labMirrorUUID is the active side's pool mirror UUID as librbd prints it.
const labMirrorUUID = "0a0a0a0a-1111-4111-8111-111111111111"

// Criteria 21 and 22: a demotion is named by its pool's mirror UUID in the
// form librbd generates, the one the standby's copy names it by. The value an
// agent built on go-ceph v0.41.0 reported (the UUID and its C terminator, 37
// bytes) names nothing, nor does what the pool observation stored of it (the
// NUL replaced by U+FFFD), nor anything else that is not 36 characters of
// hexadecimal digits and hyphens in the 8-4-4-4-12 groups.
func TestADemotionIsNamedOnlyByACanonicalMirrorUUID(t *testing.T) {
	assert.True(t, DemotionRef{MirrorUUID: labMirrorUUID, SnapID: 41}.Valid())
	assert.True(t, DemotionRef{MirrorUUID: "0A0A0A0A-1111-4111-8111-11111111111F", SnapID: 41}.Valid(), "hexadecimal in either case")
	for name, uuid := range map[string]string{
		"with the C terminator":         labMirrorUUID + "\x00",
		"as the observation stored it":  labMirrorUUID + "\uFFFD",
		"a NUL inside":                  labMirrorUUID[:35] + "\x00",
		"one character short":           labMirrorUUID[:35],
		"without hyphens":               "0a0a0a0a111141118111111111111111",
		"a hyphen out of place":         "0a0a0a0a1-111-4111-8111-111111111111",
		"not hexadecimal":               "0a0a0a0a-1111-4111-8111-11111111111g",
		"braced":                        "{" + labMirrorUUID + "}",
		"a name that is not a UUID":     "mirror-uuid-of-the-home-pool-000000",
		"thirty-six spaces and hyphens": "        -    -    -    -            ",
	} {
		t.Run(name, func(t *testing.T) {
			ref := DemotionRef{MirrorUUID: uuid, SnapID: 41}
			assert.False(t, ref.Valid())
			assert.Error(t, ValidateInput(ActionImageState, Input{Protocol: Protocol, Claims: []ClaimInput{{Name: "data", Demotion: &ref}}}),
				"a request never carries it to the standby")
			im := ImageState{Exists: true, Mirrored: true, MirrorMode: MirrorModeSnapshot, MirrorUUID: uuid,
				MirrorSnapshot: &MirrorSnapshotState{ID: 41, State: MirrorSnapshotPrimaryDemoted, Complete: true}}
			_, ok := im.OwnDemotion()
			assert.False(t, ok, "the image read names no demotion by it")
			assert.True(t, im.UnnamedDemotion(), "and says it is demoted all the same")
			copied := MirrorSnapshotState{ID: 90, State: MirrorSnapshotNonPrimaryDemoted, Complete: true, PrimaryMirrorUUID: uuid, PrimarySnapID: 41}
			assert.False(t, copied.CopyOf(&ref), "nothing is proven by it, even by a copy that names the same bytes")
		})
	}
	demoted := ImageState{Exists: true, Mirrored: true, MirrorMode: MirrorModeSnapshot, MirrorUUID: labMirrorUUID,
		MirrorSnapshot: &MirrorSnapshotState{ID: 41, State: MirrorSnapshotPrimaryDemoted, Complete: true}}
	assert.False(t, demoted.UnnamedDemotion(), "a canonical UUID names it")
	assert.False(t, DemotionRef{SnapID: 41}.Valid(), "no mirror UUID names no pool")
	noUUID := demoted
	noUUID.MirrorUUID = ""
	_, ok := noUUID.OwnDemotion()
	assert.False(t, ok)
	assert.False(t, noUUID.UnnamedDemotion(), "a read with no mirror UUID names no pool, and is said so as before")
	primary := demoted
	primary.MirrorUUID, primary.Primary = labMirrorUUID+"\x00", true
	assert.False(t, primary.UnnamedDemotion(), "a primary image has no demotion to name, whatever its UUID")
}

// Criteria 21 and 22: the API reads an answer's mirror UUIDs without the one
// trailing NUL go-ceph v0.41.0 kept, so the deployed agents' reads name and
// prove a demotion; it drops that byte alone and leaves any other value as it
// came, for Valid to refuse.
func TestTrimMirrorUUIDsDropsOneTrailingNUL(t *testing.T) {
	answer := `{"protocol":1,"action":"image_state","images":[` +
		`{"claim":"data","pool":"p","image":"i","exists":true,"mirrored":true,"mirror_mode":"snapshot","mirror_uuid":"` + labMirrorUUID + `\u0000",` +
		`"mirror_snapshot":{"id":41,"state":"primary_demoted","complete":true}},` +
		`{"claim":"wal","pool":"p","image":"j","exists":true,"mirrored":true,"mirror_mode":"snapshot","mirror_uuid":"` + labMirrorUUID + `\u0000\u0000",` +
		`"mirror_snapshot":{"id":42,"state":"primary_demoted","complete":true}},` +
		`{"claim":"log","pool":"p","image":"k","exists":true,"mirrored":true,"mirror_mode":"snapshot","mirror_uuid":"0a0a\u00000a0a-1111-4111-8111-111111111111",` +
		`"mirror_snapshot":{"id":43,"state":"non_primary_demoted","complete":true,"primary_mirror_uuid":"` + labMirrorUUID + `\u0000","primary_snap_id":7}}]}`
	var res Result
	require.NoError(t, json.Unmarshal([]byte(answer), &res))
	res.TrimMirrorUUIDs()

	assert.Equal(t, labMirrorUUID, res.Images[0].MirrorUUID)
	ref, ok := res.Images[0].OwnDemotion()
	require.True(t, ok, "the deployed agent's read names its demotion")
	assert.Equal(t, DemotionRef{MirrorUUID: labMirrorUUID, SnapID: 41}, ref)
	copied := MirrorSnapshotState{ID: 90, State: MirrorSnapshotNonPrimaryDemoted, Complete: true, PrimaryMirrorUUID: labMirrorUUID, PrimarySnapID: 41}
	assert.True(t, copied.CopyOf(&ref), "the standby's copy, read with C.GoString, matches it")

	assert.Equal(t, labMirrorUUID+"\x00", res.Images[1].MirrorUUID, "one NUL is dropped, not two")
	_, ok = res.Images[1].OwnDemotion()
	assert.False(t, ok)
	assert.True(t, res.Images[1].UnnamedDemotion())

	assert.Equal(t, "0a0a\x000a0a-1111-4111-8111-111111111111", res.Images[2].MirrorUUID, "a NUL inside is left as it came")
	assert.Equal(t, labMirrorUUID, res.Images[2].MirrorSnapshot.PrimaryMirrorUUID, "a copy's name loses the terminator too")

	var none *Result
	none.TrimMirrorUUIDs()
	clean := Result{Images: []ImageState{{Claim: "data", MirrorUUID: labMirrorUUID}}}
	clean.TrimMirrorUUIDs()
	assert.Equal(t, labMirrorUUID, clean.Images[0].MirrorUUID, "a newer agent's value is left alone")
}

// Criterion 21: an active side whose agent reports its pool's mirror UUID in a
// form that names nothing stops the wait demotion_pending without asking the
// standby, and the stop says the image is demoted and why its demotion cannot
// be named, never that it is not demoted. The same agent's value with the one
// terminator, read as the API decodes an answer, relocates the group.
func TestAMirrorUUIDThatCannotNameTheDemotionIsSaidSo(t *testing.T) {
	for name, uuid := range map[string]string{
		"two NULs":                   mirrorUUIDOf(SideHome) + "\x00\x00",
		"as the observation kept it": mirrorUUIDOf(SideHome) + "\uFFFD",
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
				for i := range res.Images {
					res.Images[i].MirrorUUID = uuid
				}
				res.TrimMirrorUUIDs()
				return res, true
			}
			r, sent := drive(r, w, 400, hook)
			assert.Equal(t, StopDemotionPending, r.StopCode)
			assert.Empty(t, readsOf(sent, SidePeer), "the standby is asked only with a demotion to name")
			assert.Empty(t, promotes(sent))
			assert.Contains(t, r.Message, "data: cluster home-c (home side, agent home-c) shows its image demoted, but its agent reports the pool's mirror UUID as ")
			assert.Contains(t, r.Message, "not a 36-character UUID, so the demotion cannot be named")
			assert.NotContains(t, r.Message, "does not show its image demoted")
		})
	}

	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	deployed := func(cmd Command, _ Run) (*Result, bool) {
		if cmd.Action != ActionImageState || cmd.Side != SideHome {
			return nil, false
		}
		res := w.apply(cmd, recMap(*w.f))
		for i := range res.Images {
			if res.Images[i].MirrorUUID != "" {
				res.Images[i].MirrorUUID += "\x00"
			}
		}
		res.TrimMirrorUUIDs()
		return res, true
	}
	r, sent := drive(r, w, 400, deployed)
	assert.Equal(t, RunSucceeded, r.Outcome, "%s", r.Message)
	require.Len(t, promotes(sent), 1)
	for _, c := range promotes(sent)[0].Input.Claims {
		require.NotNil(t, c.Demotion)
		assert.Equal(t, mirrorUUIDOf(SideHome), c.Demotion.MirrorUUID, "the promote names the pool without the terminator")
	}
}
