// The newest mirror snapshot of an image, read with librbd: what Ceph keeps of
// a demotion, made here or received, once the status text has moved on
// (docs/specs/mirroring-failover.md, criteria 21 and 22). go-ceph 0.41 lists an
// image's snapshots and tells a snapshot's namespace type, but binds neither
// the mirror namespace's type nor rbd_snap_get_mirror_namespace, and keeps the
// image handle to itself, so the calls are made here on a handle of their own.
// Read-only: nothing here writes to Ceph.

package native

/*
#cgo LDFLAGS: -lrbd
#include <errno.h>
#include <stdlib.h>
#include <rbd/librbd.h>
*/
import "C"

import (
	"context"
	"fmt"
	"slices"
	"unsafe"

	"github.com/ceph/go-ceph/rados"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// rbdMirrorSnapshotReader is the open image the newest mirror snapshot is read
// from. It is apart from opening the native handle so the choice of the
// snapshot is exercised without a cluster.
type rbdMirrorSnapshotReader interface {
	// snapshotIDs lists the image's snapshots of every namespace, as
	// rbd snap ls --all does.
	snapshotIDs() ([]uint64, error)
	// isMirrorSnapshot says a snapshot is in the mirror namespace.
	isMirrorSnapshot(id uint64) (bool, error)
	// mirrorSnapshot reads a snapshot of the mirror namespace.
	mirrorSnapshot(id uint64) (cephcontract.MirrorSnapshot, error)
}

// newestMirrorSnapshot is the image's snapshot of the mirror namespace with the
// highest ID, the one librbd itself judges the image's promotion state by; nil
// when the image has none (journal mode). Any failed read is an error: a
// snapshot that cannot be read is never skipped for an older one, which could
// be an old demotion a later snapshot has overtaken.
func newestMirrorSnapshot(ctx context.Context, img rbdMirrorSnapshotReader) (*cephcontract.MirrorSnapshot, error) {
	ids, err := img.snapshotIDs()
	if err != nil {
		return nil, err
	}
	ids = slices.Clone(ids)
	slices.Sort(ids)
	for _, id := range slices.Backward(ids) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		mirror, err := img.isMirrorSnapshot(id)
		if err != nil {
			return nil, err
		}
		if !mirror {
			continue
		}
		snap, err := img.mirrorSnapshot(id)
		if err != nil {
			return nil, err
		}
		return &snap, nil
	}
	return nil, nil
}

// mirrorSnapshotStateFromCode maps librbd's rbd_snap_mirror_state_t to the
// contract's words. A value this build does not know is unknown, and unknown
// proves nothing.
func mirrorSnapshotStateFromCode(code int) string {
	switch code {
	case int(C.RBD_SNAP_MIRROR_STATE_PRIMARY):
		return cephcontract.MirrorSnapshotPrimary
	case int(C.RBD_SNAP_MIRROR_STATE_PRIMARY_DEMOTED):
		return cephcontract.MirrorSnapshotPrimaryDemoted
	case int(C.RBD_SNAP_MIRROR_STATE_NON_PRIMARY):
		return cephcontract.MirrorSnapshotNonPrimary
	case int(C.RBD_SNAP_MIRROR_STATE_NON_PRIMARY_DEMOTED):
		return cephcontract.MirrorSnapshotNonPrimaryDemoted
	default:
		return cephcontract.MirrorSnapshotUnknown
	}
}

// defaultRbdNewestMirrorSnapshot opens the image read-only on a handle of its
// own and reads its newest mirror snapshot. It is one seam, as
// defaultRbdReadImageInfo is, so a unit test fakes a whole image.
func defaultRbdNewestMirrorSnapshot(ctx context.Context, ioctx *rados.IOContext, image string) (*cephcontract.MirrorSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	img, err := openRbdRawImageReadOnly(ioctx, image)
	if err != nil {
		return nil, err
	}
	defer img.close()
	return newestMirrorSnapshot(ctx, img)
}

// rbdRawImage is a librbd image handle of this package's own, for the calls
// go-ceph does not bind.
type rbdRawImage struct {
	image C.rbd_image_t
}

// openRbdRawImageReadOnly opens the image at its head, read-only, in the
// IOContext's pool and namespace.
func openRbdRawImageReadOnly(ioctx *rados.IOContext, name string) (*rbdRawImage, error) {
	if ioctx == nil || ioctx.Pointer() == nil {
		return nil, fmt.Errorf("rbd open image: invalid IOContext")
	}
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))
	var image C.rbd_image_t
	if ret := C.rbd_open_read_only(C.rados_ioctx_t(ioctx.Pointer()), cName, &image, nil); ret < 0 {
		return nil, nativeError{op: "open image", code: int(ret)}
	}
	return &rbdRawImage{image: image}, nil
}

func (r *rbdRawImage) close() {
	C.rbd_close(r.image)
}

// maxImageSnapshots bounds the buffer grown on ERANGE.
const maxImageSnapshots = 1 << 16

// snapshotIDs lists the image's snapshots of every namespace (rbd_snap_list
// does not filter by namespace; rbd snap ls filters its output). librbd
// answers ERANGE with the size it needs, one more than the snapshots; the
// buffer grows to that size.
func (r *rbdRawImage) snapshotIDs() ([]uint64, error) {
	size := 16
	for {
		snaps := make([]C.rbd_snap_info_t, size)
		count := C.int(size)
		ret := C.rbd_snap_list(r.image, &snaps[0], &count)
		if ret == -C.ERANGE && int(count) > size && int(count) <= maxImageSnapshots {
			size = int(count)
			continue
		}
		if ret < 0 {
			return nil, nativeError{op: "snap list", code: int(ret)}
		}
		ids := make([]uint64, 0, int(ret))
		for _, s := range snaps[:int(ret)] {
			ids = append(ids, uint64(s.id))
		}
		C.rbd_snap_list_end(&snaps[0])
		return ids, nil
	}
}

func (r *rbdRawImage) isMirrorSnapshot(id uint64) (bool, error) {
	var nsType C.rbd_snap_namespace_type_t
	if ret := C.rbd_snap_get_namespace_type(r.image, C.uint64_t(id), &nsType); ret < 0 {
		return false, nativeError{op: "snap get namespace type", code: int(ret)}
	}
	return nsType == C.RBD_SNAP_NAMESPACE_TYPE_MIRROR, nil
}

func (r *rbdRawImage) mirrorSnapshot(id uint64) (cephcontract.MirrorSnapshot, error) {
	var ns C.rbd_snap_mirror_namespace_t
	size := C.size_t(C.sizeof_rbd_snap_mirror_namespace_t)
	if ret := C.rbd_snap_get_mirror_namespace(r.image, C.uint64_t(id), &ns, size); ret < 0 {
		return cephcontract.MirrorSnapshot{}, nativeError{op: "snap get mirror namespace", code: int(ret)}
	}
	// primary_mirror_uuid and primary_snap_id name, on a non-primary snapshot,
	// the pool and the snapshot it is the copy of: what binds a received
	// demotion to the one the other side made. The strings are librbd's until
	// the cleanup, so they are copied first.
	out := cephcontract.MirrorSnapshot{ID: id, State: mirrorSnapshotStateFromCode(int(ns.state)), Complete: bool(ns.complete),
		PrimarySnapID: uint64(ns.primary_snap_id)}
	if ns.primary_mirror_uuid != nil {
		out.PrimaryMirrorUUID = C.GoString(ns.primary_mirror_uuid)
	}
	C.rbd_snap_mirror_namespace_cleanup(&ns, size)
	return out, nil
}
