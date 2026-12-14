package cephcontract

import "context"

// MirrorPeeringClient is the librbd surface of RBD mirror peering
// (docs/specs/mirroring.md, criteria 23 and 30; docs/specs/ceph-admin-operations.md).
// The native client implements it next to CephAdminClient; a client that does
// not is refused by the executor's session. The bootstrap token is a Ceph
// credential: it is returned to the one caller that seals it and is never
// logged.
type MirrorPeeringClient interface {
	// RBDMirrorEnabled reports whether the pool's mirror mode is not disabled
	// (rbd_mirror_mode_get). A pool that does not exist answers ENOENT.
	RBDMirrorEnabled(ctx context.Context, poolName string) (bool, error)
	// RBDMirrorBootstrapToken makes a peer bootstrap token for the pool
	// (rbd_mirror_peer_bootstrap_create). It creates the client.rbd-mirror-peer
	// user when it does not exist.
	RBDMirrorBootstrapToken(ctx context.Context, poolName string) (string, error)
	// RBDMirrorSiteName reads the cluster's mirror site name.
	RBDMirrorSiteName(ctx context.Context) (string, error)
	// RBDMirrorPeers lists the pool's peer sites (rbd_mirror_peer_site_list).
	RBDMirrorPeers(ctx context.Context, poolName string) ([]MirrorPeer, error)
	// RBDMirrorPeerRemove removes one peer site by UUID. An absent peer answers ENOENT.
	RBDMirrorPeerRemove(ctx context.Context, poolName, uuid string) error
}

// MirrorPeer is one peer site of a pool.
type MirrorPeer struct {
	UUID     string
	SiteName string
	// ClientName is empty for a tx-only peer: Ceph records a client only for a
	// peer this cluster reads from.
	ClientName string
	Direction  string // rx-only, tx-only or rx-tx; empty when the session did not say
}

// MirrorPeeringSession is one connection to a namespace's Ceph cluster for one
// peering action, as the mirroring executor uses it.
type MirrorPeeringSession interface {
	// FSID is the cluster's live FSID, canonical lower case.
	FSID(ctx context.Context) (string, error)
	// PoolMirroring reports whether the pool has mirroring enabled; ENOENT
	// (IsNotFound) when the pool does not exist.
	PoolMirroring(ctx context.Context, pool string) (bool, error)
	BootstrapToken(ctx context.Context, pool string) ([]byte, error)
	SiteName(ctx context.Context) (string, error)
	Peers(ctx context.Context, pool string) ([]MirrorPeer, error)
	RemovePeer(ctx context.Context, pool, uuid string) error
	Close(ctx context.Context) error
}
