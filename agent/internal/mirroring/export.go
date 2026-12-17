package mirroring

import (
	"context"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// export makes the pool's bootstrap token and answers it sealed to the
// destination's public half (criterion 23). It reads no Secret and writes
// nothing to Kubernetes.
func (e *Executor) export(ctx context.Context, req *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
	action, id, pool := mirroring.ActionExport, req.GetPairingId(), req.GetPool()
	if msg := commonRefusal(req); msg != "" {
		return refuse(action, id, mirroring.CodeInvalidRequest, msg)
	}
	switch {
	case req.GetExpectedFsid() != req.GetSourceFsid():
		return refuse(action, id, mirroring.CodeInvalidRequest, "export runs on the source: expected_fsid must be source_fsid")
	case !mirroring.ValidFSID(req.GetDestinationFsid()):
		return refuse(action, id, mirroring.CodeInvalidRequest, "destination_fsid must be a Ceph FSID")
	case req.GetDestinationFsid() == req.GetSourceFsid():
		return refuse(action, id, mirroring.CodeSameCluster, "The source and the destination are the same cluster")
	case len(req.GetRecipientPublicKey()) != 32:
		return refuse(action, id, mirroring.CodeInvalidRequest, "recipient_public_key must be an X25519 public key")
	}
	session, refusal := e.checkLiveFSID(ctx, req)
	if refusal != nil {
		return refusal
	}
	defer func() { _ = session.Close(ctx) }()

	enabled, err := session.PoolMirroring(ctx, pool)
	switch {
	case cephcontract.IsNotFound(err):
		return refuse(action, id, mirroring.CodePoolNotFound, "The pool does not exist on the source cluster")
	case err != nil:
		return refuse(action, id, mirroring.CodeInvalidRequest, "Cannot read the pool's mirroring mode on the source cluster")
	case !enabled:
		return refuse(action, id, mirroring.CodeMirroringDisabled, "Mirroring is not enabled on the source pool")
	}
	token, err := session.BootstrapToken(ctx, pool)
	defer wipe(token)
	if err != nil {
		return failed(mirroring.PeeringResult{Action: action, PairingID: id}, "Ceph could not make the bootstrap token")
	}
	if fsid, tokenErr := mirroring.TokenFSID(token); tokenErr != nil || fsid != req.GetSourceFsid() {
		return outcome(mirroring.PeeringResult{Action: action, PairingID: id, Code: mirroring.CodeTokenFSID,
			Message: "The bootstrap token is not the source cluster's"}, "The bootstrap token is not the source cluster's", false)
	}
	sealed, err := mirroring.Seal(req.GetRecipientPublicKey(), mirroring.Binding{
		PairingID: id, SourceFSID: req.GetSourceFsid(), DestinationFSID: req.GetDestinationFsid(), Pool: pool,
	}, token)
	if err != nil {
		return outcome(mirroring.PeeringResult{Action: action, PairingID: id, Code: mirroring.CodeSealInvalid,
			Message: "The token cannot be sealed to the recipient's key"}, "The token cannot be sealed to the recipient's key", false)
	}
	res := mirroring.PeeringResult{Action: action, PairingID: id}
	if site, siteErr := session.SiteName(ctx); siteErr == nil {
		res.SiteName = site
	}
	resp := outcome(res, "", false)
	resp.SealedToken = sealed
	e.log.Info("mirror peering: exported", "pairing_id", id)
	return resp
}
