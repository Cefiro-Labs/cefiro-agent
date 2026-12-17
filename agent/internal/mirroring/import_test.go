package mirroring

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktesting "k8s.io/client-go/testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

func peerSecretName() string { return mirroring.SecretName(srcFSID, poolName) }

func TestImportCreatesTheSecretAndPatchesOnlyThePeerFieldsAndForgetsTheKey(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	before := h.pool().DeepCopy()
	res, resp := h.importOK()
	require.Empty(t, resp.GetError())
	require.True(t, res.Applied)
	require.Equal(t, peerSecretName(), res.SecretName)
	require.NotEmpty(t, res.SecretUID)

	secret := h.secret(peerSecretName())
	require.NotNil(t, secret)
	require.Equal(t, map[string][]byte{"token": fakeToken(srcFSID), "pool": []byte(poolName)}, secret.Data)
	require.Equal(t, map[string]string{"app.kubernetes.io/managed-by": "cefiro", "mirroring.cefiro.io/source-fsid": srcFSID}, secret.Labels)
	require.Len(t, secret.OwnerReferences, 1)
	require.Equal(t, "CephBlockPool", secret.OwnerReferences[0].Kind)
	require.EqualValues(t, poolUID, secret.OwnerReferences[0].UID)
	require.Equal(t, poolName, secret.OwnerReferences[0].Name)
	require.Equal(t, corev1.SecretTypeOpaque, secret.Type)

	// Nothing of the pool changes but the two fields.
	after := h.pool()
	names, _, _ := nestedStrings(after, "spec", "mirroring", "peers", "secretNames")
	require.Equal(t, []string{peerSecretName()}, names)
	require.Equal(t, mirroring.AnnotationValue(peerSecretName(), res.SecretUID), after.GetAnnotations()[mirroring.PeerAnnotation(srcFSID)])
	require.Equal(t, "me", after.GetAnnotations()["keep"])
	stripPeer(after)
	stripPeer(before)
	require.Equal(t, before.Object, after.Object)

	// The patch tests the pool's UID and resource version.
	var patches []string
	for _, a := range h.dyn.Actions() {
		if p, ok := a.(ktesting.PatchAction); ok {
			patches = append(patches, string(p.GetPatch()))
		}
	}
	require.Len(t, patches, 1)
	require.Contains(t, patches[0], `{"op":"test","path":"/metadata/uid","value":"pool-uid-1"}`)
	require.Contains(t, patches[0], `{"op":"test","path":"/metadata/resourceVersion","value":"7"}`)

	// The key is forgotten: a second import of the pairing is expired.
	second := h.exec.Execute(context.Background(), h.importRequest([]byte("x")))
	require.Equal(t, mirroring.CodePairingExpired, result(t, second).Code)
	require.Zero(t, h.exec.pendingPairings())
	require.NotContains(t, resp.GetJsonOutput(), "AQBsecretkey")
}

func stripPeer(o *unstructured.Unstructured) {
	a := o.GetAnnotations()
	delete(a, mirroring.PeerAnnotation(srcFSID))
	o.SetAnnotations(a)
	unstructured.RemoveNestedField(o.Object, "spec", "mirroring", "peers")
}

func nestedStrings(o *unstructured.Unstructured, fields ...string) ([]string, bool, error) {
	return unstructured.NestedStringSlice(o.Object, fields...)
}

func TestImportAppendsToTheNamesAPoolAlreadyDeclaresAndCreatesTheAnnotationsMap(t *testing.T) {
	existing := newPool(func(o map[string]any) {
		delete(o["metadata"].(map[string]any), "annotations")
		o["spec"].(map[string]any)["mirroring"] = map[string]any{"enabled": true, "peers": map[string]any{"secretNames": []any{"rook-own"}}}
	})
	h := newHarness(t, dstFSID, existing)
	res, _ := h.importOK()
	require.True(t, res.Applied)
	names, _, _ := nestedStrings(h.pool(), "spec", "mirroring", "peers", "secretNames")
	require.Equal(t, []string{"rook-own", peerSecretName()}, names, "a name already declared is kept")
	require.Contains(t, h.pool().GetAnnotations(), mirroring.PeerAnnotation(srcFSID))
}

func TestImportRefusesBeforeAnyWriteOnEveryMismatch(t *testing.T) {
	tests := map[string]struct {
		code   string
		fsid   string
		mutate func(h *harness, pub []byte) []byte // returns the sealed token
		req    func(r *importMods)
	}{
		"the live FSID is not the destination's": {code: mirroring.CodeFSIDMismatch, fsid: otherFSID},
		"the seal does not open under the binding": {code: mirroring.CodeSealInvalid, fsid: dstFSID,
			mutate: func(_ *harness, pub []byte) []byte {
				b := binding()
				b.Pool = "another-pool"
				sealed, _ := mirroring.Seal(pub, b, fakeToken(srcFSID))
				return sealed
			}},
		"the token is another cluster's": {code: mirroring.CodeTokenFSID, fsid: dstFSID,
			mutate: func(_ *harness, pub []byte) []byte { return sealedForKey(pub, fakeToken(otherFSID)) }},
		"the token is the destination's own": {code: mirroring.CodeTokenFSID, fsid: dstFSID,
			mutate: func(_ *harness, pub []byte) []byte { return sealedForKey(pub, fakeToken(dstFSID)) }},
		"the pool is another incarnation": {code: mirroring.CodePoolUIDMismatch, fsid: dstFSID, req: func(r *importMods) { r.poolUID = "recreated" }},
		"the source is the destination":   {code: mirroring.CodeSameCluster, fsid: dstFSID, req: func(r *importMods) { r.source = dstFSID }},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, tc.fsid, newPool())
			pub := h.prepared()
			sealed := sealedForKey(pub, fakeToken(srcFSID))
			if tc.mutate != nil {
				sealed = tc.mutate(h, pub)
			}
			req := h.importRequest(sealed)
			if tc.req != nil {
				mods := &importMods{poolUID: req.PoolUid, source: req.SourceFsid}
				tc.req(mods)
				req.PoolUid, req.SourceFsid = mods.poolUID, mods.source
			}
			resp := h.exec.Execute(context.Background(), req)
			require.True(t, resp.GetNotStarted(), resp.GetError())
			require.Equal(t, tc.code, result(t, resp).Code)
			require.Empty(t, h.writes())
			require.Zero(t, h.exec.pendingPairings(), "the key is forgotten whatever the outcome")
		})
	}
}

type importMods struct{ poolUID, source string }

func sealedForKey(pub, token []byte) []byte {
	sealed, err := mirroring.Seal(pub, binding(), token)
	if err != nil {
		panic(err)
	}
	return sealed
}

func TestImportRefusesAMissingPoolAndAPoolWithoutMirroring(t *testing.T) {
	h := newHarness(t, dstFSID, nil)
	res, resp := h.importOK()
	require.True(t, resp.GetNotStarted())
	require.Equal(t, mirroring.CodePoolNotFound, res.Code)

	h = newHarness(t, dstFSID, newPool(func(o map[string]any) { delete(o["spec"].(map[string]any), "mirroring") }))
	res, resp = h.importOK()
	require.True(t, resp.GetNotStarted())
	require.Equal(t, mirroring.CodeMirroringDisabled, res.Code)
	require.Empty(t, h.writes())
}

func refusePatch(h *harness, err error) {
	h.dyn.PrependReactor("patch", "cephblockpools", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, err })
}

func TestARefusedPoolPatchDeletesTheSecretByItsUIDAndAnswersNotApplied(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	refusePatch(h, apierrors.NewConflict(schema.GroupResource{Resource: "cephblockpools"}, poolName, nil))
	res, resp := h.importOK()
	require.NotEmpty(t, resp.GetError())
	require.False(t, resp.GetNotStarted(), "a Secret was created: not a proven no-write")
	require.False(t, res.Applied)
	require.Empty(t, res.LeftSecret)
	require.Nil(t, h.secret(peerSecretName()), "the Secret made by the import is deleted")
	deletes := h.deletes()
	require.Len(t, deletes, 1)
	require.Equal(t, peerSecretName(), deletes[0].GetName())
	require.NotNil(t, deletes[0].GetDeleteOptions().Preconditions)
	require.EqualValues(t, "secret-uid-1", *deletes[0].GetDeleteOptions().Preconditions.UID)
}

func TestWhenThatDeleteFailsTheAnswerIsUncertainAndNamesTheSecret(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	refusePatch(h, apierrors.NewForbidden(schema.GroupResource{Resource: "cephblockpools"}, poolName, nil))
	h.kube.PrependReactor("delete", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(errTimeout)
	})
	res, resp := h.importOK()
	require.NotEmpty(t, resp.GetError())
	require.False(t, res.Applied)
	require.Equal(t, peerSecretName(), res.LeftSecret)
	require.NotNil(t, h.secret(peerSecretName()))
}

func TestAnUncertainPoolPatchKeepsTheSecretForTheStoredPoolToSettle(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	refusePatch(h, errTimeout)
	res, resp := h.importOK()
	require.NotEmpty(t, resp.GetError())
	require.False(t, resp.GetNotStarted())
	require.False(t, res.Applied)
	require.Empty(t, h.deletes(), "the patch may have been applied: the Secret stays")
	require.Equal(t, peerSecretName(), res.SecretName)
	require.NotEmpty(t, res.SecretUID)
}

func leftover(labels map[string]string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: peerSecretName(), Namespace: ns, UID: "old-uid", Labels: labels}}
}

// docs/specs/mirroring.md, criterion 25: the agent never reads a Secret (its
// Role grants create and delete only). A Secret of the pairing's name that the
// pool does not declare, Cefiro's leftover or anyone's, refuses the import
// before any write and is named, never read, replaced or deleted.
func TestAnImportThatFindsASecretOfItsNameRefusesBeforeAnyWriteAndNeverReadsIt(t *testing.T) {
	for name, labels := range map[string]map[string]string{
		"a Cefiro leftover": {mirroring.LabelManagedBy: mirroring.ManagedByValue},
		"anyone's":          nil,
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, dstFSID, newPool(), leftover(labels))
			res, resp := h.importOK()
			for _, a := range h.kube.Actions() {
				if a.GetResource().Resource == "secrets" {
					require.Contains(t, []string{"create"}, a.GetVerb(), "the import never reads, lists or deletes a Secret")
				}
			}
			require.True(t, resp.GetNotStarted())
			require.Equal(t, mirroring.CodeSecretExists, res.Code)
			require.Contains(t, res.Message, peerSecretName())
			require.Empty(t, h.deletes())
			require.Empty(t, h.dyn.Actions()[1:], "the pool is read, never patched")
			require.EqualValues(t, "old-uid", h.secret(peerSecretName()).UID)
		})
	}
}

func TestAnImportNeverTouchesASecretThePoolReferences(t *testing.T) {
	referenced := newPool(func(o map[string]any) {
		o["spec"].(map[string]any)["mirroring"] = map[string]any{"enabled": true, "peers": map[string]any{"secretNames": []any{peerSecretName()}}}
	})
	h := newHarness(t, dstFSID, referenced, leftover(map[string]string{mirroring.LabelManagedBy: mirroring.ManagedByValue}))
	_, resp := h.importOK()
	require.True(t, resp.GetNotStarted())
	require.Empty(t, h.writes())

}

// TestImportOverAPeerCephAlreadyListsWritesTheSecretAndTheRecord holds what a mirroring setup's way back relies on
// (docs/specs/mirroring-setup.md, D13): Rook's import of a pairing registers the destination as a peer of the source
// pool, so the pairing the other way is imported onto a pool whose Ceph already lists that peer. A peer that pulls is
// never removed by the import: it is applied like any other, and the pool is then unpaired by the record it wrote.
func TestImportOverAPeerCephAlreadyListsWritesTheSecretAndTheRecord(t *testing.T) {
	h := newHarness(t, dstFSID, newPool(func(o map[string]any) {
		o["status"] = map[string]any{"mirroringInfo": map[string]any{"site_name": dstFSID, "peers": []any{
			map[string]any{"uuid": "p1", "site_name": srcFSID, "direction": "rx-tx", "client_name": "client.rbd-mirror-peer"}}}}
	}))
	h.session.peers = []cephcontract.MirrorPeer{{UUID: "p1", SiteName: srcFSID, ClientName: "client.rbd-mirror-peer", Direction: "rx-tx"}}

	res, resp := h.importOK()
	require.Empty(t, resp.GetError())
	require.True(t, res.Applied)
	require.NotNil(t, h.secret(peerSecretName()))
	after := h.pool()
	names, _, _ := nestedStrings(after, "spec", "mirroring", "peers", "secretNames")
	require.Equal(t, []string{peerSecretName()}, names)
	require.Equal(t, mirroring.AnnotationValue(peerSecretName(), res.SecretUID), after.GetAnnotations()[mirroring.PeerAnnotation(srcFSID)])
	require.Empty(t, h.session.removed, "the import removes no Ceph peer")

	// The record is the one the existing remove asks for: the Secret's name and UID.
	removed := h.exec.Execute(context.Background(), &v1.MirrorPeeringRequest{Action: mirroring.ActionRemove, Namespace: ns, ClusterName: "dst", Pool: poolName,
		ExpectedFsid: dstFSID, SourceFsid: srcFSID, PoolUid: poolUID, SecretUid: res.SecretUID})
	require.Empty(t, removed.GetError())
	require.True(t, result(t, removed).PeerRemoved)
	require.Equal(t, []string{"p1"}, h.session.removed)
	require.Nil(t, h.secret(peerSecretName()))
	_, recorded := h.pool().GetAnnotations()[mirroring.PeerAnnotation(srcFSID)]
	require.False(t, recorded)
}

// docs/specs/mirroring.md, criterion 24 and D14: Ceph keeps a tx-only peer with no client tx-only when a token is
// imported onto it, so the pool would never pull. The import removes exactly that peer of exactly the source's site in
// exactly this pool, after the Secret is created and before the pool patch, and no other peer.
func TestImportRemovesOnlyTheTxOnlyPeerOfTheSourceBeforeItsPoolPatch(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	h.session.peers = []cephcontract.MirrorPeer{
		{UUID: "tx", SiteName: srcFSID, Direction: "tx-only"},
		{UUID: "tx-other-site", SiteName: otherFSID, Direction: "tx-only"},
		{UUID: "tx-with-client", SiteName: srcFSID, ClientName: "client.someone-else", Direction: "tx-only"},
		{UUID: "rx-other-site", SiteName: otherFSID, ClientName: "client.rbd-mirror-peer", Direction: "rx-tx"},
	}
	var order []string
	h.kube.PrependReactor("create", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		order = append(order, "secret:"+strings.Join(h.session.removed, ","))
		return false, nil, nil
	})
	h.dyn.PrependReactor("patch", "cephblockpools", func(ktesting.Action) (bool, runtime.Object, error) {
		order = append(order, "patch:"+strings.Join(h.session.removed, ","))
		return false, nil, nil
	})

	res, resp := h.importOK()
	require.Empty(t, resp.GetError())
	require.True(t, res.Applied)
	require.Equal(t, []string{"tx"}, h.session.removed, "only the source's tx-only peer with no client goes")
	require.Equal(t, []string{"secret:", "patch:tx"}, order, "the peer goes after the Secret is created and before the pool patch")
	require.Contains(t, h.pool().GetAnnotations(), mirroring.PeerAnnotation(srcFSID))
	require.Equal(t, 1, h.session.closed)

	// A peer of the source that is gone already, between the list and the removal, is success.
	h = newHarness(t, dstFSID, newPool())
	h.session.peers = []cephcontract.MirrorPeer{{UUID: "tx", SiteName: srcFSID, Direction: "tx-only"}}
	h.session.removeErr = cephErrno(-2)
	res, resp = h.importOK()
	require.Empty(t, resp.GetError())
	require.True(t, res.Applied)
}

// docs/specs/mirroring.md, criterion 24: a peer list the import cannot read refuses before any write, and a removal
// that fails deletes the Secret the import created and patches no pool.
func TestAnImportWhosePeerRemovalFailsWritesNoPool(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	h.session.peersErr = errTimeout
	_, resp := h.importOK()
	require.True(t, resp.GetNotStarted())
	require.Empty(t, h.writes())

	h = newHarness(t, dstFSID, newPool())
	h.session.peers = []cephcontract.MirrorPeer{{UUID: "tx", SiteName: srcFSID, Direction: "tx-only"}}
	h.session.removeErr = errTimeout
	res, resp := h.importOK()
	require.NotEmpty(t, resp.GetError())
	require.False(t, resp.GetNotStarted())
	require.False(t, res.Applied)
	require.Empty(t, res.LeftSecret)
	require.Nil(t, h.secret(peerSecretName()), "the Secret it created is deleted")
	require.Equal(t, []string{"create secrets", "delete secrets"}, h.writes(), "no pool patch")
	require.NotContains(t, h.pool().GetAnnotations(), mirroring.PeerAnnotation(srcFSID))
}

// docs/specs/mirroring.md, criterion 24: the removal of a tx-only peer is a Ceph write that leaves no other trace, so
// the agent logs it with the pairing ID, the pool and the peers' UUIDs, and logs nothing when there was none to remove.
func TestImportLogsTheTxOnlyPeersItRemoves(t *testing.T) {
	lines := func(logs *bytes.Buffer) []map[string]any {
		var out []map[string]any
		for _, raw := range bytes.Split(logs.Bytes(), []byte("\n")) {
			var rec map[string]any
			if json.Unmarshal(raw, &rec) == nil && rec["msg"] == "mirror peering: removed tx-only peer" {
				out = append(out, rec)
			}
		}
		return out
	}
	run := func(peers []cephcontract.MirrorPeer, removeErr error) (*bytes.Buffer, *harness) {
		logs := &bytes.Buffer{}
		h := newHarness(t, dstFSID, newPool())
		h.exec = New(h.kube, h.dyn, h.ceph, Config{Now: func() time.Time { return h.now }, Logger: slog.New(slog.NewJSONHandler(logs, nil))})
		h.session.peers, h.session.removeErr = peers, removeErr
		_, resp := h.importOK()
		if removeErr == nil {
			require.Empty(t, resp.GetError())
		}
		return logs, h
	}

	logs, h := run([]cephcontract.MirrorPeer{
		{UUID: "tx-1", SiteName: srcFSID, Direction: "tx-only"},
		{UUID: "tx-2", SiteName: srcFSID, Direction: "tx-only"},
		{UUID: "tx-other-site", SiteName: otherFSID, Direction: "tx-only"},
	}, nil)
	got := lines(logs)
	require.Len(t, got, 1)
	require.Equal(t, pairing, got[0]["pairing_id"])
	require.Equal(t, poolName, got[0]["pool"])
	require.Equal(t, []any{"tx-1", "tx-2"}, got[0]["peers"], "the UUIDs the import removed, and not another site's")
	require.Equal(t, []string{"tx-1", "tx-2"}, h.session.removed)

	logs, _ = run([]cephcontract.MirrorPeer{{UUID: "rx", SiteName: srcFSID, ClientName: "client.rbd-mirror-peer", Direction: "rx-tx"}}, nil)
	require.Empty(t, lines(logs), "no peer to remove, no line")

	logs, _ = run([]cephcontract.MirrorPeer{{UUID: "tx", SiteName: srcFSID, Direction: "tx-only"}}, errTimeout)
	require.Empty(t, lines(logs), "a removal that failed removed nothing, so it is not logged as one")
}
