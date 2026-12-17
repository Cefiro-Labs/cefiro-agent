package native

import (
	"context"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// rbdImageInfo carries the per-image facts the snapshot inventory needs. Fields
// are best-effort: a read that fails leaves its field at the zero value.
type rbdImageInfo struct {
	SizeBytes   *uint64 // nil when the size was not observed
	CreatedAt   time.Time
	SourceImage string // parent image name (the source volume for a CSI snapshot)
}

// Keep image inspection separate from opening the native handle so cancellation
// and best-effort metadata reads can be exercised without a running cluster.
type rbdImageMetadataReader interface {
	GetSize() (uint64, error)
	GetCreateTimestamp() (rbd.Timespec, error)
	GetParent() (*rbd.ParentInfo, error)
}

// defaultRbdReadImageInfo opens an image read-only and reads its size, create
// timestamp and parent image name. It is a single seam (rather than separate
// open/read/close hooks) so a unit test can fake a whole image without
// constructing an opaque *rbd.Image. Every read is best-effort; only a failed
// open is returned as an error.
func defaultRbdReadImageInfo(ctx context.Context, ioctx *rados.IOContext, name string) (rbdImageInfo, error) {
	if err := ctx.Err(); err != nil {
		return rbdImageInfo{}, err
	}
	img, err := rbd.OpenImageReadOnly(ioctx, name, "")
	if err != nil {
		return rbdImageInfo{}, err
	}
	defer img.Close()
	return readRbdImageInfo(ctx, img)
}

func readRbdImageInfo(ctx context.Context, img rbdImageMetadataReader) (rbdImageInfo, error) {
	var info rbdImageInfo
	if err := ctx.Err(); err != nil {
		return rbdImageInfo{}, err
	}
	if sz, err := img.GetSize(); err == nil {
		info.SizeBytes = &sz
	}
	if err := ctx.Err(); err != nil {
		return rbdImageInfo{}, err
	}
	if ts, err := img.GetCreateTimestamp(); err == nil {
		info.CreatedAt = time.Unix(int64(ts.Sec), int64(ts.Nsec))
	}
	// The CSI snapshot image is a clone of the source volume, so its parent is
	// the source `csi-vol-<uuid>` image. Best-effort: a flatten'd or parentless
	// image returns an error we ignore.
	if err := ctx.Err(); err != nil {
		return rbdImageInfo{}, err
	}
	if p, err := img.GetParent(); err == nil {
		info.SourceImage = p.Image.ImageName
	}
	return info, nil
}

// defaultRbdRemoveImageSnap removes one named snapshot from an image,
// unprotecting it first when needed (older Ceph-CSI protects the bootstrap
// snapshot on clone-v1 clusters; clone v2 never protects).
func defaultRbdRemoveImageSnap(ctx context.Context, ioctx *rados.IOContext, imageName, snapName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	img, err := rbd.OpenImage(ioctx, imageName, rbd.NoSnapshot)
	if err != nil {
		return err
	}
	defer img.Close()

	if err := ctx.Err(); err != nil {
		return err
	}
	return purgeImageSnapshot(ctx, img.GetSnapshot(snapName))
}

// defaultRbdPurgeImageSnaps removes every snapshot on an image, so the image
// itself becomes removable (librbd refuses to delete an image with snaps), and
// reports how many it removed.
func defaultRbdPurgeImageSnaps(ctx context.Context, ioctx *rados.IOContext, imageName string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	img, err := rbd.OpenImage(ioctx, imageName, rbd.NoSnapshot)
	if err != nil {
		return 0, err
	}
	defer img.Close()

	if err := ctx.Err(); err != nil {
		return 0, err
	}
	snaps, err := img.GetSnapshotNames()
	if err != nil {
		return 0, err
	}
	snapshots := make([]rbdSnapshotRemover, 0, len(snaps))
	for _, s := range snaps {
		snapshots = append(snapshots, img.GetSnapshot(s.Name))
	}
	return purgeSnapshots(ctx, snapshots)
}

// defaultRbdCountImageChildren opens an image read-only at its head and counts
// the images cloned from its snapshots: at the head, rbd_list_children3 lists
// the children of every snapshot, those in the trash namespace included, and
// counts clone v1 and v2 children and children in the image trash alike.
func defaultRbdCountImageChildren(ctx context.Context, ioctx *rados.IOContext, imageName string) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	img, err := rbd.OpenImageReadOnly(ioctx, imageName, rbd.NoSnapshot)
	if err != nil {
		return 0, err
	}
	defer img.Close()

	if err := ctx.Err(); err != nil {
		return 0, err
	}
	children, err := img.ListChildrenAttributes()
	if err != nil {
		return 0, err
	}
	return len(children), nil
}

type rbdSnapshotRemover interface {
	IsProtected() (bool, error)
	Unprotect() error
	Remove() error
}

// purgeSnapshots removes each snapshot in turn and reports how many it
// removed. A failure after the first removal leaves the image partly purged.
func purgeSnapshots(ctx context.Context, snapshots []rbdSnapshotRemover) (int, error) {
	for i, snapshot := range snapshots {
		if err := purgeImageSnapshot(ctx, snapshot); err != nil {
			if i > 0 {
				return i, cephcontract.AfterMutation(err)
			}
			return 0, err
		}
	}
	return len(snapshots), nil
}

// purgeImageSnapshot unprotects (when needed) and removes one snapshot. A
// failure after the unprotect leaves the snapshot unprotected, so it is marked
// as raised after a mutation.
func purgeImageSnapshot(ctx context.Context, snapshot rbdSnapshotRemover) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if protected, err := snapshot.IsProtected(); err == nil && protected {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := snapshot.Unprotect(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return cephcontract.AfterMutation(err)
		}
		return cephcontract.AfterMutation(snapshot.Remove())
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return snapshot.Remove()
}
