// RBD mirror peering via librbd (docs/specs/mirroring.md, criteria 23 and 30):
// the bootstrap token of a pool, its peer sites and their removal. Thin on
// purpose; the logic is in agent/internal/mirroring.

package native

import (
	"context"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

var _ cephcontract.MirrorPeeringClient = (*cephRadosClient)(nil)

// RBDMirrorEnabled reports whether the pool's mirror mode is not disabled.
func (c *cephRadosClient) RBDMirrorEnabled(ctx context.Context, poolName string) (bool, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) (bool, error) {
		return withPool(ctx, c.native, conn, poolName, func(_ context.Context, ioctx *rados.IOContext) (bool, error) {
			mode, err := rbd.GetMirrorMode(ioctx)
			return mode != rbd.MirrorModeDisabled, err
		})
	})
}

// RBDMirrorBootstrapToken makes the pool's peer bootstrap token
// (CreateMirrorPeerBootstrapToken). It can create a Ceph user, so it runs as a
// mutation.
func (c *cephRadosClient) RBDMirrorBootstrapToken(ctx context.Context, poolName string) (string, error) {
	return runRadosMutation(ctx, c, func(ctx context.Context, conn *rados.Conn) (string, error) {
		return withPool(ctx, c.native, conn, poolName, func(_ context.Context, ioctx *rados.IOContext) (string, error) {
			return rbd.CreateMirrorPeerBootstrapToken(ioctx)
		})
	})
}

// RBDMirrorSiteName reads the cluster's mirror site name.
func (c *cephRadosClient) RBDMirrorSiteName(ctx context.Context) (string, error) {
	return runRados(ctx, c, func(_ context.Context, conn *rados.Conn) (string, error) {
		return rbd.GetMirrorSiteName(conn)
	})
}

// RBDMirrorPeers lists the pool's peer sites.
func (c *cephRadosClient) RBDMirrorPeers(ctx context.Context, poolName string) ([]cephcontract.MirrorPeer, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) ([]cephcontract.MirrorPeer, error) {
		return withPool(ctx, c.native, conn, poolName, func(_ context.Context, ioctx *rados.IOContext) ([]cephcontract.MirrorPeer, error) {
			sites, err := rbd.ListMirrorPeerSite(ioctx)
			if err != nil {
				return nil, err
			}
			peers := make([]cephcontract.MirrorPeer, 0, len(sites))
			for _, s := range sites {
				peers = append(peers, cephcontract.MirrorPeer{UUID: s.UUID, SiteName: s.SiteName, ClientName: s.ClientName, Direction: peerDirection(s.Direction)})
			}
			return peers, nil
		})
	})
}

// RBDMirrorPeerRemove removes one peer site of the pool (RemoveMirrorPeerSite).
func (c *cephRadosClient) RBDMirrorPeerRemove(ctx context.Context, poolName, uuid string) error {
	return c.runMutation(ctx, func(ctx context.Context, conn *rados.Conn) error {
		_, err := withPool(ctx, c.native, conn, poolName, func(_ context.Context, ioctx *rados.IOContext) (struct{}, error) {
			return struct{}{}, rbd.RemoveMirrorPeerSite(ioctx, uuid)
		})
		return err
	})
}
