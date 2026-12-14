// librbd trash listing that keeps each entry's source. go-ceph's
// rbd.GetTrashList drops rbd_trash_image_info_t.source, and the source is what
// separates an image a user deleted from one live migration or mirroring parked
// in the trash; `rbd trash purge` only ever removes the former.

package native

/*
#cgo LDFLAGS: -lrbd
#include <errno.h>
#include <stdlib.h>
#include <rbd/librbd.h>
*/
import "C"

import (
	"fmt"
	"time"

	"github.com/ceph/go-ceph/rados"
)

// rbdTrashSource mirrors rbd_trash_image_source_t.
type rbdTrashSource int

const (
	rbdTrashSourceUser rbdTrashSource = iota
	rbdTrashSourceMirroring
	rbdTrashSourceMigration
	rbdTrashSourceRemoving
	rbdTrashSourceUserParent
	rbdTrashSourceUnknown rbdTrashSource = -1
)

func (s rbdTrashSource) String() string {
	switch s {
	case rbdTrashSourceUser:
		return "user"
	case rbdTrashSourceMirroring:
		return "mirroring"
	case rbdTrashSourceMigration:
		return "migration"
	case rbdTrashSourceRemoving:
		return "removing"
	case rbdTrashSourceUserParent:
		return "user_parent"
	default:
		return "unknown"
	}
}

// userTrashed reports whether `rbd trash purge` would consider the entry: only
// images a user moved to the trash (directly, or as the parent of a clone).
func (s rbdTrashSource) userTrashed() bool {
	return s == rbdTrashSourceUser || s == rbdTrashSourceUserParent
}

// rbdTrashEntry is one trash entry with the fields the purge decides on.
type rbdTrashEntry struct {
	ID           string
	Name         string
	Source       rbdTrashSource
	DefermentEnd time.Time
}

// trashSourceFromCode maps librbd's numeric source to rbdTrashSource. Anything
// this build does not know is unknown, and unknown is never purged.
func trashSourceFromCode(code int) rbdTrashSource {
	switch code {
	case int(C.RBD_TRASH_IMAGE_SOURCE_USER):
		return rbdTrashSourceUser
	case int(C.RBD_TRASH_IMAGE_SOURCE_MIRRORING):
		return rbdTrashSourceMirroring
	case int(C.RBD_TRASH_IMAGE_SOURCE_MIGRATION):
		return rbdTrashSourceMigration
	case int(C.RBD_TRASH_IMAGE_SOURCE_REMOVING):
		return rbdTrashSourceRemoving
	case int(C.RBD_TRASH_IMAGE_SOURCE_USER_PARENT):
		return rbdTrashSourceUserParent
	default:
		return rbdTrashSourceUnknown
	}
}

// nativeError carries a negative librbd return code. ErrorCode matches the
// interface go-ceph's errors implement, so cephcontract.IsNotFound and
// cephcontract.ErrorCode treat it like any other Ceph error.
type nativeError struct {
	op   string
	code int
}

func (e nativeError) Error() string  { return fmt.Sprintf("rbd: %s: ret=%d", e.op, e.code) }
func (e nativeError) ErrorCode() int { return e.code }

// maxTrashListEntries bounds the buffer grown on ERANGE.
const maxTrashListEntries = 1 << 20

// defaultRbdGetTrashList lists the pool's trash, source included. librbd
// answers ERANGE with the size it needs; the buffer grows to that size.
func defaultRbdGetTrashList(ioctx *rados.IOContext) ([]rbdTrashEntry, error) {
	p := ioctx.Pointer()
	if p == nil {
		return nil, fmt.Errorf("rbd trash list: invalid IOContext")
	}
	size := 32
	for {
		entries := make([]C.rbd_trash_image_info_t, size)
		count := C.size_t(size)
		ret := C.rbd_trash_list(C.rados_ioctx_t(p), &entries[0], &count)
		if ret == -C.ERANGE && int(count) > size && int(count) <= maxTrashListEntries {
			size = int(count)
			continue
		}
		if ret < 0 {
			return nil, nativeError{op: "trash list", code: int(ret)}
		}
		out := make([]rbdTrashEntry, 0, int(count))
		for _, e := range entries[:count] {
			out = append(out, rbdTrashEntry{
				ID:           C.GoString(e.id),
				Name:         C.GoString(e.name),
				Source:       trashSourceFromCode(int(e.source)),
				DefermentEnd: time.Unix(int64(e.deferment_end_time), 0),
			})
		}
		C.rbd_trash_list_cleanup(&entries[0], count)
		return out, nil
	}
}
