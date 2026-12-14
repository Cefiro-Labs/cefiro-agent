package mirroring

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	srcFSID = "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"
	dstFSID = "11111111-2222-3333-4444-555555555555"
)

func TestSecretNameAndAnnotationRoundTrip(t *testing.T) {
	name := SecretName(srcFSID, "replicapool")
	assert.True(t, strings.HasPrefix(name, SecretPrefix+"0f1e2d3c-"))
	assert.Len(t, name, 33)
	assert.True(t, IsPeerSecretName(name))
	assert.Equal(t, name, SecretName(srcFSID, "replicapool"), "the name is the same on every call")
	assert.NotEqual(t, name, SecretName(srcFSID, "other"))
	assert.Empty(t, SecretName("not-an-fsid", "replicapool"))
	for _, bad := range []string{"", "cefiro-rbd-peer-", "rook-ceph-mon", SecretPrefix + "0F1E2D3C-00000000", SecretPrefix + "0f1e2d3c_00000000"} {
		assert.False(t, IsPeerSecretName(bad), bad)
	}

	assert.Equal(t, "mirroring.cefiro.io/peer-"+srcFSID, PeerAnnotation(srcFSID))
	gotName, gotUID, err := ParseAnnotationValue(AnnotationValue(name, "uid-1"))
	require.NoError(t, err)
	assert.Equal(t, name, gotName)
	assert.Equal(t, "uid-1", gotUID)
	for _, bad := range []string{"", name, name + "/", "rook-ceph-mon/uid", name + "/a/b"} {
		_, _, err := ParseAnnotationValue(bad)
		assert.ErrorIs(t, err, ErrAnnotation, bad)
	}
}

func TestEveryActionButPrepareAndExportIsAMutation(t *testing.T) {
	assert.False(t, IsMutation(ActionPrepare))
	assert.False(t, IsMutation(ActionExport))
	assert.True(t, IsMutation(ActionImport))
	assert.True(t, IsMutation(ActionRemove))
	assert.True(t, IsMutation("unknown"), "an unknown action fails closed")
}

func TestSealOpensOnlyUnderItsKeyAndBinding(t *testing.T) {
	key, err := NewRecipientKey()
	require.NoError(t, err)
	b := Binding{PairingID: "p-1", SourceFSID: srcFSID, DestinationFSID: dstFSID, Pool: "replicapool"}
	token := []byte("token-bytes")

	sealed, err := Seal(key.PublicKey(), b, token)
	require.NoError(t, err)
	assert.NotContains(t, string(sealed), string(token))
	got, err := key.Open(b, sealed)
	require.NoError(t, err)
	assert.Equal(t, token, got)

	other, err := NewRecipientKey()
	require.NoError(t, err)
	_, err = other.Open(b, sealed)
	assert.ErrorIs(t, err, ErrSeal, "another key")
	for name, changed := range map[string]Binding{
		"pairing":     {PairingID: "p-2", SourceFSID: srcFSID, DestinationFSID: dstFSID, Pool: "replicapool"},
		"source":      {PairingID: "p-1", SourceFSID: dstFSID, DestinationFSID: dstFSID, Pool: "replicapool"},
		"destination": {PairingID: "p-1", SourceFSID: srcFSID, DestinationFSID: srcFSID, Pool: "replicapool"},
		"pool":        {PairingID: "p-1", SourceFSID: srcFSID, DestinationFSID: dstFSID, Pool: "other"},
	} {
		_, err := key.Open(changed, sealed)
		assert.ErrorIs(t, err, ErrSeal, name)
	}
	sealed[len(sealed)-1] ^= 1
	_, err = key.Open(b, sealed)
	assert.ErrorIs(t, err, ErrSeal, "a changed byte")

	_, err = Seal(key.PublicKey(), Binding{PairingID: "p", SourceFSID: srcFSID, DestinationFSID: dstFSID}, token)
	assert.ErrorIs(t, err, ErrBinding, "an empty field")
	_, err = Seal([]byte("short"), b, token)
	assert.ErrorIs(t, err, ErrSeal, "a public key that is not X25519")
}

func TestTokenFSIDReadsOnlyTheFSID(t *testing.T) {
	token := base64.StdEncoding.EncodeToString([]byte(`{"fsid":"` + srcFSID + `","client_id":"rbd-mirror-peer","key":"secret","mon_host":"[v2:10.0.0.1:3300]"}`))
	fsid, err := TokenFSID([]byte(token + "\n"))
	require.NoError(t, err)
	assert.Equal(t, srcFSID, fsid)
	for _, bad := range []string{"", "%%%", base64.StdEncoding.EncodeToString([]byte(`{"fsid":"x"}`)), base64.StdEncoding.EncodeToString([]byte(`[]`))} {
		_, err := TokenFSID([]byte(bad))
		assert.ErrorIs(t, err, ErrToken, bad)
	}
}

func TestCutDescriptionKeepsUTF8Whole(t *testing.T) {
	short := "replaying"
	assert.Equal(t, short, CutDescription(short))
	long := strings.Repeat("a", MaxDescriptionBytes-1) + "é" + "tail"
	cut := CutDescription(long)
	assert.LessOrEqual(t, len(cut), MaxDescriptionBytes)
	assert.Equal(t, strings.Repeat("a", MaxDescriptionBytes-1), cut)
}

func TestPoolPeersReadTheStatusTheSpecAndTheAnnotations(t *testing.T) {
	name := SecretName(srcFSID, "replicapool")
	pool := map[string]any{
		"metadata": map[string]any{"annotations": map[string]any{
			PeerAnnotation(srcFSID): AnnotationValue(name, "uid-1"),
			"other":                 "x",
		}},
		"spec": map[string]any{"mirroring": map[string]any{"enabled": true, "mode": "image",
			"peers": map[string]any{"secretNames": []any{name}}}},
		"status": map[string]any{"mirroringInfo": map[string]any{"site_name": dstFSID,
			"peers": []any{map[string]any{"uuid": "u", "site_name": srcFSID, "direction": "rx-tx", "client_name": "client.rbd-mirror-peer"}}}},
	}
	assert.True(t, PoolMirroringEnabled(pool))
	assert.Equal(t, "image", PoolMirroringMode(pool))
	assert.Equal(t, []string{name}, PoolSecretNames(pool))
	assert.Equal(t, dstFSID, PoolSiteName(pool))
	require.Len(t, PoolPeers(pool), 1)
	assert.Equal(t, srcFSID, PoolPeers(pool)[0].SiteName)
	peer, ok := CefiroPeerFor(pool, srcFSID)
	require.True(t, ok)
	assert.Equal(t, CefiroPeer{SourceFSID: srcFSID, SecretName: name, SecretUID: "uid-1"}, peer)
	assert.True(t, PoolHasPeer(pool))
	assert.Equal(t, []string{srcFSID}, PoolPeerSites(pool))
	assert.False(t, PoolHasPeer(map[string]any{"spec": map[string]any{"mirroring": map[string]any{"enabled": true}}}))
	// An annotation that is not name/UID still counts as a peer.
	odd := map[string]any{"metadata": map[string]any{"annotations": map[string]any{PeerAnnotation(srcFSID): "garbage"}}}
	assert.True(t, PoolHasPeer(odd))
}

// TestStatusRefreshReadsRooksLastCheckedAgainstCefirosLastWrite holds criterion 27 of docs/specs/mirroring.md and
// criterion 32 of docs/specs/mirroring-setup.md: Rook refreshes status.mirroringInfo every 60 s while Cefiro's own
// record reaches the inventory at once, so a status read before Cefiro's last pairing change may list the peers from
// before it. It says so only with a lastChecked to compare, and only for a short window after the write.
func TestStatusRefreshReadsRooksLastCheckedAgainstCefirosLastWrite(t *testing.T) {
	now := time.Date(2026, 11, 14, 20, 1, 46, 0, time.UTC)
	pool := func(checked string) map[string]any {
		info := map[string]any{"site_name": dstFSID}
		if checked != "" {
			info["lastChecked"] = checked
		}
		return map[string]any{"status": map[string]any{"mirroringInfo": info}}
	}
	for name, tc := range map[string]struct {
		pool    map[string]any
		age     time.Duration
		pending bool
		in      time.Duration
	}{
		"checked before the write: the unpair of the lab, 33 s ago": {pool("2026-11-14T20:01:00Z"), 33 * time.Second, true, 14 * time.Second},
		"checked after the write":                                   {pool("2026-11-14T20:01:30Z"), 33 * time.Second, false, 0},
		"no lastChecked: today's reading is kept":                   {pool(""), 33 * time.Second, false, 0},
		"a lastChecked that is no time":                             {pool("yesterday"), 33 * time.Second, false, 0},
		"no status at all":                                          {map[string]any{}, 33 * time.Second, false, 0},
		"a write older than the window: the status check is off":    {pool("2026-11-14T19:00:00Z"), StatusRefreshWindow + time.Second, false, 0},
		"a check that is late is due, not negative":                 {pool("2026-11-14T20:00:00Z"), 33 * time.Second, true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			pending, in := StatusRefresh(tc.pool, tc.age, now)
			assert.Equal(t, tc.pending, pending)
			assert.Equal(t, tc.in, in)
		})
	}
	assert.Equal(t, "in about 14 seconds", StatusRefreshWording(13*time.Second+400*time.Millisecond))
	assert.Equal(t, "shortly", StatusRefreshWording(0))
}
