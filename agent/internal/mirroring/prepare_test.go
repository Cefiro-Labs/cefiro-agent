package mirroring

import (
	"context"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/stretchr/testify/require"
)

func prepareRequest(id string) *v1.MirrorPeeringRequest {
	return &v1.MirrorPeeringRequest{Action: mirroring.ActionPrepare, Namespace: ns, PairingId: id}
}

func TestPrepareKeepsThePrivateHalfInMemoryForTenMinutesAndAnswersThePublicHalf(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	resp := h.exec.Execute(context.Background(), prepareRequest(pairing))
	require.Empty(t, resp.GetError())
	require.Len(t, resp.GetPublicKey(), 32)
	require.Equal(t, 1, h.exec.pendingPairings())
	require.Empty(t, h.writes(), "prepare writes nothing")
	require.NotContains(t, resp.GetJsonOutput(), "public_key")

	// Within the TTL the same ID answers the same half.
	h.now = h.now.Add(mirroring.KeyTTL - time.Second)
	again := h.exec.Execute(context.Background(), prepareRequest(pairing))
	require.Equal(t, resp.GetPublicKey(), again.GetPublicKey())

	// At the TTL it is gone: the import is refused before any write.
	h.now = h.now.Add(time.Second)
	imp := h.exec.Execute(context.Background(), h.importRequest([]byte("sealed")))
	require.True(t, imp.GetNotStarted())
	require.Equal(t, mirroring.CodePairingExpired, result(t, imp).Code)
	require.Empty(t, h.writes())
}

func TestPrepareHoldsAtMostFourPairingsAndAnExpiredOneFreesItsSlot(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	ids := []string{
		"00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002",
		"00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000004",
	}
	for _, id := range ids {
		require.Empty(t, h.exec.Execute(context.Background(), prepareRequest(id)).GetError())
	}
	fifth := h.exec.Execute(context.Background(), prepareRequest("00000000-0000-4000-8000-000000000005"))
	require.True(t, fifth.GetNotStarted())
	require.Equal(t, mirroring.CodeTooManyPairings, result(t, fifth).Code)
	require.Empty(t, fifth.GetPublicKey())

	h.now = h.now.Add(mirroring.KeyTTL)
	require.Empty(t, h.exec.Execute(context.Background(), prepareRequest("00000000-0000-4000-8000-000000000005")).GetError())
	require.Equal(t, 1, h.exec.pendingPairings())
}

func TestImportNamingAPairingAFreshAgentNeverPreparedIsExpiredBeforeAnyWrite(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	resp := h.exec.Execute(context.Background(), h.importRequest([]byte("sealed")))
	require.True(t, resp.GetNotStarted())
	require.Equal(t, mirroring.CodePairingExpired, result(t, resp).Code)
	require.Empty(t, h.writes())
	require.Zero(t, h.ceph.opens, "nothing is read from Ceph for an unknown pairing")
}

func TestUnknownActionAndMalformedPairingIDAreRefusedBeforeAnyEffect(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	for _, req := range []*v1.MirrorPeeringRequest{
		{Action: "", Namespace: ns}, {Action: "reset", Namespace: ns, PairingId: pairing},
		{Action: mirroring.ActionPrepare, Namespace: ns, PairingId: "not-a-uuid"},
		{Action: mirroring.ActionImport, Namespace: ns},
	} {
		resp := h.exec.Execute(context.Background(), req)
		require.True(t, resp.GetNotStarted(), req.GetAction())
		require.Equal(t, mirroring.CodeInvalidRequest, result(t, resp).Code, req.GetAction())
	}
	require.Empty(t, h.writes())
	require.Zero(t, h.exec.pendingPairings())
}
