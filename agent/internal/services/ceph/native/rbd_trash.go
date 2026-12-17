// RBD trash purge via librbd. A destructive write op (unlike the read-only
// inventory) wired through the admin-command path: it permanently removes
// trashed images whose deferment window has expired.

package native

import (
	"context"
	"syscall"
	"time"

	"github.com/ceph/go-ceph/rados"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// rbdTrashPurge permanently removes trashed RBD images the way `rbd trash
// purge` does: only entries a user moved to the trash (source USER or
// USER_PARENT) whose deferment window has expired. Entries live migration or
// mirroring parked there are left alone, as are entries whose source this build
// does not know. Images still inside their window are never touched
// (force=false is not even attempted).
//
// A parent that still has clones or snapshots (ENOTEMPTY) or an image in use
// (EBUSY) is skipped, as librbd does; any other refusal is listed as failed and
// the sweep goes on. The error is reserved for a trash that could not be read
// at all, or a sweep interrupted by ctx, whose outcome is then unknown.
//
// The sweep covers one namespace of the pool, the default one ("") when none is
// named, and never the others: librbd lists the trash of the IOContext's
// namespace only.
func (ops *nativeCephOps) rbdTrashPurge(ctx context.Context, conn *rados.Conn, poolName, namespace string) (RBDTrashPurgeResult, error) {
	return withPoolNamespace(ctx, ops, conn, poolName, namespace, ops.purgeTrash)
}

// purgeTrash is rbdTrashPurge's sweep on the opened pool. A sweep ctx
// interrupts returns what it did so far with the error.
func (ops *nativeCephOps) purgeTrash(ctx context.Context, ioctx *rados.IOContext) (RBDTrashPurgeResult, error) {
	result := RBDTrashPurgeResult{Failed: []RBDTrashPurgeItem{}, Skipped: []RBDTrashPurgeItem{}}
	list, err := ops.getTrashList(ioctx)
	if err != nil {
		return result, err
	}

	now := time.Now()
	for _, t := range list {
		if t.DefermentEnd.After(now) {
			continue // still within its protection window — never force-delete
		}
		item := RBDTrashPurgeItem{ID: t.ID, Name: t.Name}
		if !t.Source.userTrashed() {
			item.Reason = "trashed by " + t.Source.String() + ", not by a user"
			result.Skipped = append(result.Skipped, item)
			continue
		}
		if err := ctx.Err(); err != nil {
			return result, err
		}
		rmErr := ops.trashRemove(ioctx, t.ID, false)
		switch {
		case rmErr == nil:
			result.Purged++
		case cephcontract.IsNotFound(rmErr):
			item.Reason = "already removed"
			result.Skipped = append(result.Skipped, item)
		case isTrashSkip(rmErr):
			item.Reason = rmErr.Error()
			result.Skipped = append(result.Skipped, item)
		default:
			item.Reason = rmErr.Error()
			result.Failed = append(result.Failed, item)
		}
	}
	return result, nil
}

// isTrashSkip reports the refusals librbd's own purge skips: a parent that
// still has clones or snapshots, or an image that is in use.
func isTrashSkip(err error) bool {
	code, ok := cephcontract.ErrorCode(err)
	return ok && (code == -int(syscall.ENOTEMPTY) || code == -int(syscall.EBUSY))
}
