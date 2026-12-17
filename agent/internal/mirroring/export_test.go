package mirroring

import (
	"context"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/stretchr/testify/require"
)

func exportRequest(pub []byte) *v1.MirrorPeeringRequest {
	return &v1.MirrorPeeringRequest{Action: mirroring.ActionExport, Namespace: ns, ClusterName: "src", Pool: poolName, PairingId: pairing,
		ExpectedFsid: srcFSID, SourceFsid: srcFSID, DestinationFsid: dstFSID, RecipientPublicKey: pub}
}

func recipient(t *testing.T) *mirroring.RecipientKey {
	t.Helper()
	key, err := mirroring.NewRecipientKey()
	require.NoError(t, err)
	return key
}

func TestExportAnswersTheTokenSealedToTheRecipientUnderTheBindingAndWritesNothing(t *testing.T) {
	h := newHarness(t, srcFSID, nil)
	key := recipient(t)
	resp := h.exec.Execute(context.Background(), exportRequest(key.PublicKey()))
	require.Empty(t, resp.GetError())
	require.False(t, resp.GetNotStarted())
	require.NotEmpty(t, resp.GetSealedToken())

	token, err := key.Open(binding(), resp.GetSealedToken())
	require.NoError(t, err)
	require.Equal(t, fakeToken(srcFSID), token)
	// A seal opens only under its own binding.
	other := binding()
	other.Pool = "other"
	_, err = key.Open(other, resp.GetSealedToken())
	require.Error(t, err)

	require.Empty(t, h.kube.Actions(), "export reads no Secret and writes nothing to Kubernetes")
	require.Empty(t, h.dyn.Actions())
	require.NotContains(t, resp.GetJsonOutput(), string(fakeToken(srcFSID)))
	require.Equal(t, 1, h.session.closed)
	require.Equal(t, mirroring.ActionExport, result(t, resp).Action)
}

func TestExportRefusesWhenTheLiveFSIDIsNotTheOneTheAPISentAndMakesNoToken(t *testing.T) {
	h := newHarness(t, otherFSID, nil)
	resp := h.exec.Execute(context.Background(), exportRequest(recipient(t).PublicKey()))
	require.True(t, resp.GetNotStarted())
	require.Equal(t, mirroring.CodeFSIDMismatch, result(t, resp).Code)
	require.Empty(t, resp.GetSealedToken())
	require.Zero(t, h.session.tokensMade)
}

func TestExportRefusesAMissingPoolAndAPoolWithMirroringDisabled(t *testing.T) {
	h := newHarness(t, srcFSID, nil)
	h.session.poolMissing = true
	resp := h.exec.Execute(context.Background(), exportRequest(recipient(t).PublicKey()))
	require.True(t, resp.GetNotStarted())
	require.Equal(t, mirroring.CodePoolNotFound, result(t, resp).Code)

	h.session.poolMissing, h.session.enabled = false, false
	resp = h.exec.Execute(context.Background(), exportRequest(recipient(t).PublicKey()))
	require.True(t, resp.GetNotStarted())
	require.Equal(t, mirroring.CodeMirroringDisabled, result(t, resp).Code)
	require.Zero(t, h.session.tokensMade)
}

func TestExportRefusesATokenWhoseFSIDIsNotItsOwnAndAnswersNoSeal(t *testing.T) {
	for name, token := range map[string][]byte{"another cluster": fakeToken(otherFSID), "garbage": []byte("not a token")} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, srcFSID, nil)
			h.session.token = token
			resp := h.exec.Execute(context.Background(), exportRequest(recipient(t).PublicKey()))
			require.Equal(t, mirroring.CodeTokenFSID, result(t, resp).Code)
			require.NotEmpty(t, resp.GetError())
			require.Empty(t, resp.GetSealedToken())
		})
	}
}

func TestExportRefusesBadInputBeforeConnectingToCeph(t *testing.T) {
	key := recipient(t).PublicKey()
	for name, mod := range map[string]func(*v1.MirrorPeeringRequest){
		"expected is not the source": func(r *v1.MirrorPeeringRequest) { r.ExpectedFsid = dstFSID },
		"same cluster":               func(r *v1.MirrorPeeringRequest) { r.DestinationFsid = srcFSID },
		"short key":                  func(r *v1.MirrorPeeringRequest) { r.RecipientPublicKey = key[:8] },
		"bad destination":            func(r *v1.MirrorPeeringRequest) { r.DestinationFsid = "x" },
		"no pool":                    func(r *v1.MirrorPeeringRequest) { r.Pool = "" },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, srcFSID, nil)
			req := exportRequest(key)
			mod(req)
			resp := h.exec.Execute(context.Background(), req)
			require.True(t, resp.GetNotStarted())
			require.Zero(t, h.ceph.opens)
		})
	}
}
