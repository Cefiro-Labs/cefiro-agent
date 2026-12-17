package mirroring

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
)

// prepare makes the key pair of a new pairing (criterion 22). The private half
// stays in memory for mirroring.KeyTTL, with at most mirroring.MaxPendingPairings
// pairings at once. Preparing an ID again within its TTL answers the same
// public half.
func (e *Executor) prepare(req *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
	id := req.GetPairingId()
	if !validPairingID(id) {
		return refuse(mirroring.ActionPrepare, id, mirroring.CodeInvalidRequest, "pairing_id must be a lower-case UUID")
	}
	e.keysMu.Lock()
	defer e.keysMu.Unlock()
	now := e.now()
	for k, p := range e.keys {
		if !now.Before(p.expires) {
			delete(e.keys, k)
		}
	}
	if p, ok := e.keys[id]; ok {
		return e.prepared(id, p.key)
	}
	if len(e.keys) >= mirroring.MaxPendingPairings {
		return refuse(mirroring.ActionPrepare, id, mirroring.CodeTooManyPairings, "Too many pairings are waiting on this agent; try again in a few minutes")
	}
	key, err := e.newKey()
	if err != nil {
		return refuse(mirroring.ActionPrepare, id, mirroring.CodeInvalidRequest, "Cannot make the pairing's key")
	}
	e.keys[id] = pendingKey{key: key, expires: now.Add(mirroring.KeyTTL)}
	e.log.Info("mirror peering: prepared", "pairing_id", id)
	return e.prepared(id, key)
}

func (e *Executor) prepared(id string, key *mirroring.RecipientKey) *v1.MirrorPeeringResponse {
	resp := outcome(mirroring.PeeringResult{Action: mirroring.ActionPrepare, PairingID: id}, "", false)
	resp.PublicKey = key.PublicKey()
	return resp
}

// takeKey removes and returns the pairing's key, or false when it is unknown
// or expired. An import takes it once: the key is forgotten whatever follows.
func (e *Executor) takeKey(id string) (*mirroring.RecipientKey, bool) {
	e.keysMu.Lock()
	defer e.keysMu.Unlock()
	p, ok := e.keys[id]
	if !ok {
		return nil, false
	}
	delete(e.keys, id)
	if !e.now().Before(p.expires) {
		return nil, false
	}
	return p.key, true
}
