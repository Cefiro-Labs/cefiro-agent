// RBD CSI-snapshot removal via librbd. The destructive counterpart of
// rbd_snapshots.go's inventory: it deletes the Ceph-side objects behind one CSI
// snapshot, in either shape Ceph-CSI produces ("clone" child image or "direct"
// snap on the volume image). Wired through the admin-command path and gated
// API-side behind the orphaned-snapshot endpoint.

package native

import (
	"context"
	"fmt"

	"github.com/ceph/go-ceph/rados"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// rbdSnapshotRemove deletes one CSI RBD snapshot. For kind "clone" it removes
// the `csi-snap-<uuid>` child image (purging the image's own bootstrap
// snapshots first — librbd refuses to remove an image that still has snaps)
// and then the same-named snapshot on the parent volume image, which must go
// second because it cannot be removed while the clone child exists. A clone
// image whose snapshots back clone children (volumes restored from the
// snapshot) is refused as not started before anything changes. For kind
// "direct" it removes the snapshot from the source volume image. Every step
// treats ENOENT as already-done so a delete retried against a stale inventory
// row succeeds instead of erroring.
//
// The IOContext is opened in the snapshot's RBD namespace ("" is the default
// one) before the image and the snapshot are resolved, so a snapshot that is
// not in that namespace is found nowhere and answers as already removed.
func (ops *nativeCephOps) rbdSnapshotRemove(ctx context.Context, conn *rados.Conn, poolName, namespace, name, kind, source string) error {
	_, err := withPoolNamespace(ctx, ops, conn, poolName, namespace, func(ctx context.Context, ioctx *rados.IOContext) (struct{}, error) {
		switch kind {
		case cephcontract.RBDSnapKindDirect:
			return struct{}{}, ops.removeDirectSnapshot(ctx, ioctx, source, name)
		case cephcontract.RBDSnapKindClone:
			return struct{}{}, ops.removeCloneSnapshot(ctx, ioctx, source, name)
		default:
			return struct{}{}, fmt.Errorf("unknown RBD snapshot kind %q", kind)
		}
	})
	return err
}

func (ops *nativeCephOps) removeDirectSnapshot(ctx context.Context, ioctx *rados.IOContext, source, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ops.removeImageSnap(ctx, ioctx, source, name); err != nil && !cephcontract.IsNotFound(err) {
		return fmt.Errorf("removing snapshot %q on image %q: %w", name, source, err)
	}
	return nil
}

func (ops *nativeCephOps) removeCloneSnapshot(ctx context.Context, ioctx *rados.IOContext, source, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// librbd moves a snapshot that backs clone v2 children to the trash and
	// reports success, and then never removes the image while a child is
	// attached: every attempt would fail after changing something. A clone
	// image that is gone has no children, and the steps below find it gone.
	children, err := ops.countImageChildren(ctx, ioctx, name)
	switch {
	case cephcontract.IsNotFound(err):
	case err != nil:
		return cephcontract.NotStarted("checking the clone children of image %q: %w; nothing was executed", name, err)
	case children > 0:
		return cephcontract.NotStarted("snapshot image %q has %d clone children (volumes restored from it); flatten or remove them first; nothing was executed", name, children)
	}
	purged, err := ops.purgeImageSnaps(ctx, ioctx, name)
	if err != nil && !cephcontract.IsNotFound(err) {
		return fmt.Errorf("purging snapshots of clone image %q: %w", name, err)
	}
	// Once a step changed something, any later failure leaves the snapshot
	// partly removed, so its outcome is unknown.
	changed := purged > 0
	afterChange := func(err error) error {
		if changed {
			return cephcontract.AfterMutation(err)
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return afterChange(err)
	}
	switch err := ops.removeImage(ioctx, name); {
	case err == nil:
		changed = true
	case !cephcontract.IsNotFound(err):
		return afterChange(fmt.Errorf("removing clone image %q: %w", name, err))
	}
	if source == "" {
		return nil
	}
	if err := ops.removeDirectSnapshot(ctx, ioctx, source, name); err != nil {
		return afterChange(fmt.Errorf("clone image removed but parent snapshot %q on %q remains: %w", name, source, err))
	}
	return nil
}
