package ceph

// The Ceph side of the mirroring executor (docs/specs/mirroring.md, criteria
// 22 to 25 and 30): one connection of its own per peering action, like every
// admin operation.

import (
	"context"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// OpenMirrorPeering connects to the namespace's cluster for one peering action.
// Every failure is a refusal before any effect (*NotStartedError).
func (a *AdminExecutor) OpenMirrorPeering(ctx context.Context, namespace string) (cephcontract.MirrorPeeringSession, error) {
	if namespace == "" {
		return nil, cephcontract.NotStarted("namespace is required")
	}
	info, ok := a.material.GetConnInfo(namespace)
	if !ok || !info.Ready() {
		return nil, cephcontract.NotStarted("no Ceph connection material for namespace %q", namespace)
	}
	client := a.factory(info)
	if client == nil {
		return nil, cephcontract.NotStarted("no Ceph connection material for namespace %q", namespace)
	}
	peering, ok := client.(cephcontract.MirrorPeeringClient)
	if !ok {
		return nil, cephcontract.NotStarted("this Ceph client cannot make mirror peers")
	}
	if err := connectAdminClient(ctx, client); err != nil {
		return nil, cephcontract.NotStarted("connecting to Ceph: %w", err)
	}
	return &mirrorPeeringSession{client: client, peering: peering}, nil
}

type mirrorPeeringSession struct {
	client  CephAdminClient
	peering cephcontract.MirrorPeeringClient
}

func (s *mirrorPeeringSession) FSID(ctx context.Context) (string, error) {
	return liveFSID(ctx, s.client)
}

func (s *mirrorPeeringSession) PoolMirroring(ctx context.Context, pool string) (bool, error) {
	return s.peering.RBDMirrorEnabled(ctx, pool)
}

func (s *mirrorPeeringSession) BootstrapToken(ctx context.Context, pool string) ([]byte, error) {
	token, err := s.peering.RBDMirrorBootstrapToken(ctx, pool)
	return []byte(token), err
}

func (s *mirrorPeeringSession) SiteName(ctx context.Context) (string, error) {
	return s.peering.RBDMirrorSiteName(ctx)
}

func (s *mirrorPeeringSession) Peers(ctx context.Context, pool string) ([]cephcontract.MirrorPeer, error) {
	return s.peering.RBDMirrorPeers(ctx, pool)
}

func (s *mirrorPeeringSession) RemovePeer(ctx context.Context, pool, uuid string) error {
	return s.peering.RBDMirrorPeerRemove(ctx, pool, uuid)
}

func (s *mirrorPeeringSession) Close(ctx context.Context) error { return s.client.Close(ctx) }
