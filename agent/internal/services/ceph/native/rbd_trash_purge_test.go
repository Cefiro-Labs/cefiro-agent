package native

import (
	"context"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/require"
)

func trashPurgeOps(entries []rbdTrashEntry, rmErr map[string]error) (*nativeCephOps, *[]string) {
	ops := newNativeCephOps()
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return nil, nil }
	ops.destroyIOContext = func(*rados.IOContext) {}
	ops.getTrashList = func(*rados.IOContext) ([]rbdTrashEntry, error) { return entries, nil }
	var removed []string
	ops.trashRemove = func(_ *rados.IOContext, id string, force bool) error {
		if force {
			panic("rbd_trash_purge must never force a removal")
		}
		removed = append(removed, id)
		return rmErr[id]
	}
	return ops, &removed
}

// Like `rbd trash purge`, only images a user trashed are removed. An image
// that live migration or mirroring parked in the trash, or whose source this
// build does not know, is skipped and never reaches librbd's remove.
func TestTrashPurgeOnlyRemovesUserTrashedImages(t *testing.T) {
	past := time.Now().Add(-time.Hour)
	entries := []rbdTrashEntry{
		{ID: "u", Name: "deleted", Source: rbdTrashSourceUser, DefermentEnd: past},
		{ID: "p", Name: "parent", Source: rbdTrashSourceUserParent, DefermentEnd: past},
		{ID: "mig", Name: "migrating", Source: rbdTrashSourceMigration, DefermentEnd: past},
		{ID: "mir", Name: "mirrored", Source: rbdTrashSourceMirroring, DefermentEnd: past},
		{ID: "rm", Name: "removing", Source: rbdTrashSourceRemoving, DefermentEnd: past},
		{ID: "x", Name: "future-source", Source: rbdTrashSourceUnknown, DefermentEnd: past},
	}
	ops, removed := trashPurgeOps(entries, nil)
	result, err := ops.rbdTrashPurge(context.Background(), nil, "rbd", "")
	require.NoError(t, err)
	require.Equal(t, []string{"u", "p"}, *removed)
	require.Equal(t, 2, result.Purged)
	require.Empty(t, result.Failed)
	require.Equal(t, []RBDTrashPurgeItem{
		{ID: "mig", Name: "migrating", Reason: "trashed by migration, not by a user"},
		{ID: "mir", Name: "mirrored", Reason: "trashed by mirroring, not by a user"},
		{ID: "rm", Name: "removing", Reason: "trashed by removing, not by a user"},
		{ID: "x", Name: "future-source", Reason: "trashed by unknown, not by a user"},
	}, result.Skipped)
}

// The numeric sources are librbd's ABI (rbd_trash_image_source_t).
func TestTrashSourceCodesMatchLibrbd(t *testing.T) {
	for code, want := range map[int]rbdTrashSource{
		0: rbdTrashSourceUser, 1: rbdTrashSourceMirroring, 2: rbdTrashSourceMigration,
		3: rbdTrashSourceRemoving, 4: rbdTrashSourceUserParent, 5: rbdTrashSourceUnknown, -1: rbdTrashSourceUnknown,
	} {
		require.Equal(t, want, trashSourceFromCode(code), "code %d", code)
	}
	for _, s := range []rbdTrashSource{rbdTrashSourceMirroring, rbdTrashSourceMigration, rbdTrashSourceRemoving, rbdTrashSourceUnknown} {
		require.False(t, s.userTrashed(), s.String())
	}
}

// Every entry's outcome is reported and the count survives failures: a parent
// with clones (ENOTEMPTY) or an image in use (EBUSY) is skipped as librbd does,
// an entry removed meanwhile is skipped, and any other refusal is failed.
func TestTrashPurgeReportsEveryOutcome(t *testing.T) {
	past := time.Now().Add(-time.Hour)
	entries := []rbdTrashEntry{
		{ID: "ok", Name: "a", DefermentEnd: past},
		{ID: "parent", Name: "b", DefermentEnd: past},
		{ID: "busy", Name: "c", DefermentEnd: past},
		{ID: "gone", Name: "d", DefermentEnd: past},
		{ID: "io", Name: "e", DefermentEnd: past},
		{ID: "ok2", Name: "f", DefermentEnd: past},
	}
	ops, _ := trashPurgeOps(entries, map[string]error{
		"parent": codedErr{code: -39}, "busy": codedErr{code: -16}, "gone": codedErr{code: -2}, "io": codedErr{code: -5},
	})
	result, err := ops.rbdTrashPurge(context.Background(), nil, "rbd", "")
	require.NoError(t, err)
	require.Equal(t, 2, result.Purged)
	require.Equal(t, []RBDTrashPurgeItem{{ID: "io", Name: "e", Reason: "rados: ret=-5"}}, result.Failed)
	require.Equal(t, []RBDTrashPurgeItem{
		{ID: "parent", Name: "b", Reason: "rados: ret=-39"},
		{ID: "busy", Name: "c", Reason: "rados: ret=-16"},
		{ID: "gone", Name: "d", Reason: "already removed"},
	}, result.Skipped)
}
