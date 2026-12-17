package mirroring

import (
	"context"
	"errors"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

const pairedSecretUID = "secret-uid-9"

// pairedPool is a destination pool a pairing was made on.
func pairedPool() *unstructured.Unstructured {
	return newPool(func(o map[string]any) {
		o["metadata"].(map[string]any)["annotations"] = map[string]any{
			"keep": "me", mirroring.PeerAnnotation(srcFSID): mirroring.AnnotationValue(peerSecretName(), pairedSecretUID),
			mirroring.PeerAnnotation(otherFSID): mirroring.AnnotationValue(mirroring.SecretName(otherFSID, poolName), "secret-uid-x"),
		}
		o["spec"].(map[string]any)["mirroring"] = map[string]any{"enabled": true, "peers": map[string]any{
			"secretNames": []any{"rook-own", peerSecretName(), mirroring.SecretName(otherFSID, poolName)}}}
	})
}

func pairedSecret(name, uid string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(uid)}}
}

func removeRequest() *v1.MirrorPeeringRequest {
	return &v1.MirrorPeeringRequest{Action: mirroring.ActionRemove, Namespace: ns, ClusterName: "dst", Pool: poolName,
		ExpectedFsid: dstFSID, SourceFsid: srcFSID, PoolUid: poolUID, SecretUid: pairedSecretUID}
}

func pairedHarness(t *testing.T) *harness {
	h := newHarness(t, dstFSID, pairedPool(),
		pairedSecret(peerSecretName(), pairedSecretUID), pairedSecret(mirroring.SecretName(otherFSID, poolName), "secret-uid-x"))
	h.session.peers = []cephcontract.MirrorPeer{
		{UUID: "p1", SiteName: srcFSID, ClientName: "client.rbd-mirror-peer"},
		{UUID: "p2", SiteName: otherFSID, ClientName: "client.rbd-mirror-peer"},
		{UUID: "p3", SiteName: srcFSID, ClientName: "client.someone-else"},
	}
	return h
}

func TestRemovePatchesTheNameAndAnnotationOutDeletesTheSecretByUIDAndRemovesOnlyThatCephPeer(t *testing.T) {
	h := pairedHarness(t)
	resp := h.exec.Execute(context.Background(), removeRequest())
	require.Empty(t, resp.GetError())
	res := result(t, resp)
	require.True(t, res.Applied)
	require.True(t, res.PeerRemoved)

	pool := h.pool()
	names, _, _ := nestedStrings(pool, "spec", "mirroring", "peers", "secretNames")
	require.Equal(t, []string{"rook-own", mirroring.SecretName(otherFSID, poolName)}, names)
	require.NotContains(t, pool.GetAnnotations(), mirroring.PeerAnnotation(srcFSID))
	require.Contains(t, pool.GetAnnotations(), mirroring.PeerAnnotation(otherFSID), "another pairing's annotation stays")
	require.Equal(t, "me", pool.GetAnnotations()["keep"])

	deletes := h.deletes()
	require.Len(t, deletes, 1, "no other Secret is deleted")
	require.Equal(t, peerSecretName(), deletes[0].GetName())
	require.EqualValues(t, pairedSecretUID, *deletes[0].GetDeleteOptions().Preconditions.UID)
	require.NotNil(t, h.secret(mirroring.SecretName(otherFSID, poolName)))

	require.Equal(t, []string{"p1"}, h.session.removed, "only the peer named after the source with the rbd-mirror client")
	require.Equal(t, 1, h.session.closed)
}

// A pairing in both directions leaves the destination pool a tx-only peer of the
// source: Ceph registers it when the source imports this pool's token, and it
// has no client name. The agent takes it only when the request asks
// (remove_reverse_peer, which the API sets on every unpair since D14, and an
// older API only when no reverse pairing was recorded), and then only that one: another site's tx-only peer, a peer this
// cluster reads from with another client and a tx-only peer with a client stay.
func TestRemoveTakesTheTxOnlyPeerOfTheSourceOnlyWhenTheReversePairingIsGone(t *testing.T) {
	peers := []cephcontract.MirrorPeer{
		{UUID: "rx", SiteName: srcFSID, ClientName: "client.rbd-mirror-peer", Direction: "rx-tx"},
		{UUID: "tx", SiteName: srcFSID, Direction: "tx-only"},
		{UUID: "tx-other-site", SiteName: otherFSID, Direction: "tx-only"},
		{UUID: "rx-by-hand", SiteName: srcFSID, ClientName: "client.someone-else", Direction: "rx-only"},
		{UUID: "rx-tx-by-hand", SiteName: srcFSID, ClientName: "client.someone-else", Direction: "rx-tx"},
		{UUID: "tx-by-hand", SiteName: srcFSID, ClientName: "client.someone-else", Direction: "tx-only"},
	}
	t.Run("a reverse pairing still pulls from this pool", func(t *testing.T) {
		h := pairedHarness(t)
		h.session.peers = peers
		resp := h.exec.Execute(context.Background(), removeRequest())
		require.Empty(t, resp.GetError())
		require.True(t, result(t, resp).PeerRemoved)
		require.Equal(t, []string{"rx"}, h.session.removed, "the transmit side the reverse pairing needs stays")
	})
	t.Run("no reverse pairing is recorded", func(t *testing.T) {
		h := pairedHarness(t)
		h.session.peers = peers
		req := removeRequest()
		req.RemoveReversePeer = true
		resp := h.exec.Execute(context.Background(), req)
		require.Empty(t, resp.GetError())
		require.True(t, result(t, resp).PeerRemoved)
		require.Equal(t, []string{"rx", "tx"}, h.session.removed, "a tx-only peer with a client was made on purpose and stays")
	})
}

// A tx-only peer left alone after the rx peer went (a remove that stopped half
// way) is removed when the unpairing is sent again with no reverse pairing.
func TestRemoveResumesOnATxOnlyPeerAlone(t *testing.T) {
	h := pairedHarness(t)
	h.session.peers = []cephcontract.MirrorPeer{{UUID: "tx", SiteName: srcFSID, Direction: "tx-only"}}
	req := removeRequest()
	req.RemoveReversePeer = true
	resp := h.exec.Execute(context.Background(), req)
	require.Empty(t, resp.GetError())
	require.Equal(t, []string{"tx"}, h.session.removed)

	// The peer that disappears between the list and the removal is success too.
	h = pairedHarness(t)
	h.session.peers = []cephcontract.MirrorPeer{{UUID: "tx", SiteName: srcFSID, Direction: "tx-only"}}
	h.session.removeErr = cephErrno(-2)
	req = removeRequest()
	req.RemoveReversePeer = true
	resp = h.exec.Execute(context.Background(), req)
	require.Empty(t, resp.GetError())
}

func TestRemoveIsIdempotentWhenThePeerAndTheSecretAreAlreadyGone(t *testing.T) {
	// A remove that stopped at the Ceph peer keeps Cefiro's annotation, and
	// sending it again finishes: the Secret already gone is success.
	h := pairedHarness(t)
	h.session.removeErr = errors.New("rbd: busy")
	resp := h.exec.Execute(context.Background(), removeRequest())
	require.NotEmpty(t, resp.GetError())
	require.Contains(t, h.pool().GetAnnotations(), mirroring.PeerAnnotation(srcFSID), "the record stays until the end")
	require.Nil(t, h.secret(peerSecretName()))
	h.session.removeErr = nil
	resp = h.exec.Execute(context.Background(), removeRequest())
	require.Empty(t, resp.GetError())
	require.True(t, result(t, resp).PeerRemoved)
	require.NotContains(t, h.pool().GetAnnotations(), mirroring.PeerAnnotation(srcFSID))
	// After a complete remove nothing of Cefiro's is left, and a third one is refused.
	resp = h.exec.Execute(context.Background(), removeRequest())
	require.True(t, resp.GetNotStarted())

	// A peer that disappears between the list and the removal is success too.
	h = pairedHarness(t)
	h.session.removeErr = cephErrno(-2)
	resp = h.exec.Execute(context.Background(), removeRequest())
	require.Empty(t, resp.GetError())
}

func TestRemoveRefusesWhenTheAnnotationRecordsAnotherSecretOrThePoolIsAnotherIncarnation(t *testing.T) {
	h := pairedHarness(t)
	req := removeRequest()
	req.SecretUid = "some-other-uid"
	resp := h.exec.Execute(context.Background(), req)
	require.True(t, resp.GetNotStarted())
	require.Equal(t, mirroring.CodeSecretMismatch, result(t, resp).Code)

	req = removeRequest()
	req.PoolUid = "recreated"
	resp = h.exec.Execute(context.Background(), req)
	require.Equal(t, mirroring.CodePoolUIDMismatch, result(t, resp).Code)

	h.session.fsid = otherFSID
	resp = h.exec.Execute(context.Background(), removeRequest())
	require.Equal(t, mirroring.CodeFSIDMismatch, result(t, resp).Code)
	require.Empty(t, h.writes())
	require.Empty(t, h.session.removed)
}

func TestRemoveNeverDeletesASecretWhoseUIDIsNotTheRecordedOne(t *testing.T) {
	h := pairedHarness(t)
	// The API server refuses a delete whose UID precondition does not hold.
	h.kube.PrependReactor("delete", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, peerSecretName(), nil)
	})
	resp := h.exec.Execute(context.Background(), removeRequest())
	require.Empty(t, resp.GetError(), "a Secret that is not ours is nothing to delete")
	require.NotNil(t, h.secret(peerSecretName()))
}

func TestARefusedRemovalPatchChangesNothingAndAnUncertainOneIsNotNotStarted(t *testing.T) {
	h := pairedHarness(t)
	refusePatch(h, apierrors.NewConflict(schema.GroupResource{Resource: "cephblockpools"}, poolName, nil))
	resp := h.exec.Execute(context.Background(), removeRequest())
	require.True(t, resp.GetNotStarted())
	require.Empty(t, h.deletes())
	require.Empty(t, h.session.removed)

	h = pairedHarness(t)
	refusePatch(h, errTimeout)
	resp = h.exec.Execute(context.Background(), removeRequest())
	require.False(t, resp.GetNotStarted())
	require.NotEmpty(t, resp.GetError())
	require.Empty(t, h.deletes())
}

func TestARemoveWhoseSecretDeleteFailsNamesTheLeftSecretAndKeepsTheCephPeer(t *testing.T) {
	h := pairedHarness(t)
	h.kube.PrependReactor("delete", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(errTimeout)
	})
	resp := h.exec.Execute(context.Background(), removeRequest())
	require.NotEmpty(t, resp.GetError())
	res := result(t, resp)
	require.True(t, res.Applied)
	require.Equal(t, peerSecretName(), res.LeftSecret)
	require.Empty(t, h.session.removed)
}

func TestRemoveRefusesBadInputBeforeConnectingToCeph(t *testing.T) {
	for name, mod := range map[string]func(*v1.MirrorPeeringRequest){
		"no secret uid": func(r *v1.MirrorPeeringRequest) { r.SecretUid = "" },
		"no pool uid":   func(r *v1.MirrorPeeringRequest) { r.PoolUid = "" },
		"same cluster":  func(r *v1.MirrorPeeringRequest) { r.SourceFsid = dstFSID },
		"bad source":    func(r *v1.MirrorPeeringRequest) { r.SourceFsid = "x" },
	} {
		t.Run(name, func(t *testing.T) {
			h := pairedHarness(t)
			req := removeRequest()
			mod(req)
			resp := h.exec.Execute(context.Background(), req)
			require.True(t, resp.GetNotStarted())
			require.Zero(t, h.ceph.opens)
			require.Empty(t, h.writes())
		})
	}
}

// docs/specs/mirroring.md, criteria 29 and 30: a pool without Cefiro's
// annotation for the source was not paired by Cefiro, so remove refuses before
// any write even when a Secret of the pairing's name exists.
func TestRemoveRefusesAPoolWithoutCefirosAnnotationBeforeAnyWrite(t *testing.T) {
	h := newHarness(t, dstFSID, newPool(), leftover(map[string]string{mirroring.LabelManagedBy: mirroring.ManagedByValue}))
	req := removeRequest()
	req.SecretUid = "old-uid"
	resp := h.exec.Execute(context.Background(), req)
	require.True(t, resp.GetNotStarted())
	require.Empty(t, h.writes())
	require.EqualValues(t, "old-uid", h.secret(peerSecretName()).UID)
}

// The pool unpaired first of two that pulled from each other lists a tx-only registration for the other, which the
// later unpair never reaches: a remove with no secret and the reverse flag clears it and nothing else (criterion 49).
func TestARemoveWithNoSecretClearsOnlyTheTxOnlyRegistrationOfAPoolThatRecordsNoPairing(t *testing.T) {
	clearRequest := func() *v1.MirrorPeeringRequest {
		req := removeRequest()
		req.SecretUid, req.RemoveReversePeer = "", true
		return req
	}
	registration := []cephcontract.MirrorPeer{
		{UUID: "reg", SiteName: srcFSID, Direction: "tx-only"},
		{UUID: "by-hand", SiteName: srcFSID, ClientName: "client.someone-else", Direction: "tx-only"},
		{UUID: "pulling", SiteName: srcFSID, ClientName: "client.rbd-mirror-peer", Direction: "rx-tx"},
		{UUID: "other-site", SiteName: otherFSID, Direction: "tx-only"},
	}
	t.Run("a pool with no pairing recorded", func(t *testing.T) {
		h := newHarness(t, dstFSID, newPool())
		h.session.peers = registration
		resp := h.exec.Execute(context.Background(), clearRequest())
		require.Empty(t, resp.GetError())
		require.Equal(t, []string{"reg"}, h.session.removed, "only the registration of the source goes")
	})
	t.Run("a pool that records a pairing with the source", func(t *testing.T) {
		h := pairedHarness(t)
		h.session.peers = registration
		resp := h.exec.Execute(context.Background(), clearRequest())
		require.NotEmpty(t, resp.GetError())
		require.Empty(t, h.session.removed)
	})
	t.Run("without the reverse flag a missing secret is still refused", func(t *testing.T) {
		h := newHarness(t, dstFSID, newPool())
		h.session.peers = registration
		req := clearRequest()
		req.RemoveReversePeer = false
		require.NotEmpty(t, h.exec.Execute(context.Background(), req).GetError())
		require.Empty(t, h.session.removed)
	})
}
