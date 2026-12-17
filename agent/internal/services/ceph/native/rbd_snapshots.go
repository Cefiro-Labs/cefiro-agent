// RBD CSI-snapshot inventory via librbd. Lives alongside the rados client (same
// CGO requirement) and mirrors rbd_inventory.go's per-pool IOContext seam
// pattern. Ceph-CSI materialises each RBD VolumeSnapshot as its own image named
// `csi-snap-<uuid>`, so the "snapshots" are just the images in the pool carrying
// that prefix — the ground truth the API correlates against the K8s CRs.

package native

import (
	"context"
	"slices"
	"strings"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// snapshotImageNames lists the pool's CSI snapshot images (`csi-snap-*`),
// sorted. Only these are read: a snapshot taken straight on a `csi-vol-`
// volume image ("direct") would need every PVC image opened, so the walk's
// cost would grow with the number of PVCs instead of snapshots.
func (ops *nativeCephOps) snapshotImageNames(ioctx *rados.IOContext) ([]string, error) {
	names, err := ops.getImageNames(ioctx)
	if err != nil {
		return nil, err
	}
	snapshots := make([]string, 0, len(names))
	for _, name := range names {
		if strings.HasPrefix(name, cephcontract.CSISnapPrefix) {
			snapshots = append(snapshots, name)
		}
	}
	slices.Sort(snapshots)
	return snapshots, nil
}

// snapshotImageEntry reads one `csi-snap-<uuid>` clone image: its size,
// create time and parent, the PVC's `csi-vol-<uuid>` volume (SourceVolume).
// The metadata reads are best-effort (a missing field stays unknown); a failed
// open is returned as is, ENOENT included, and the walk decides: an image
// deleted after the listing is omitted, any other failure lists the snapshot
// without metadata.
func (ops *nativeCephOps) snapshotImageEntry(ctx context.Context, ioctx *rados.IOContext, name string) (RBDSnapEntry, error) {
	info, err := ops.readImageInfo(ctx, ioctx, name)
	if err != nil {
		return RBDSnapEntry{}, err
	}
	return RBDSnapEntry{
		Name:         name,
		Kind:         cephcontract.RBDSnapKindClone,
		SizeBytes:    info.SizeBytes,
		CreatedAt:    info.CreatedAt,
		SourceImage:  info.SourceImage,
		SourceVolume: info.SourceImage,
	}, nil
}

// rbdNamespaces lists the pool's RBD namespaces, sorted, the default namespace
// "" always the first: librbd does not list it, and every pool has it.
func (ops *nativeCephOps) rbdNamespaces(ctx context.Context, conn *rados.Conn, poolName string) ([]string, error) {
	return withPool(ctx, ops, conn, poolName, func(_ context.Context, ioctx *rados.IOContext) ([]string, error) {
		names, err := ops.listNamespaces(ioctx)
		if err != nil {
			return nil, err
		}
		return withDefaultNamespace(names), nil
	})
}

// withDefaultNamespace sorts the namespaces librbd listed and puts the default
// one "" first, once.
func withDefaultNamespace(names []string) []string {
	out := make([]string, 0, len(names)+1)
	out = append(out, "")
	for _, n := range names {
		if n != "" {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// rbdNamespaceStats reads librbd's pool stats of one namespace: what `rbd pool
// stats --namespace` prints and what Rook tests a RADOS namespace's emptiness
// with. The IOContext is opened in the namespace first, so the counts are
// that namespace's alone.
func (ops *nativeCephOps) rbdNamespaceStats(ctx context.Context, conn *rados.Conn, poolName, namespace string) (cephcontract.RBDNamespaceStats, error) {
	return withPoolNamespace(ctx, ops, conn, poolName, namespace, func(_ context.Context, ioctx *rados.IOContext) (cephcontract.RBDNamespaceStats, error) {
		stats, err := ops.poolStats(ioctx)
		if err != nil {
			return cephcontract.RBDNamespaceStats{}, err
		}
		return cephcontract.RBDNamespaceStats{
			Images:           stats[rbd.PoolStatOptionImages],
			Snapshots:        stats[rbd.PoolStatOptionImageSnapshots],
			ProvisionedBytes: stats[rbd.PoolStatOptionImageProvisionedBytes],
			TrashImages:      stats[rbd.PoolStatOptionTrashImages],
		}, nil
	})
}
