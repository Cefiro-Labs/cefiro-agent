package native

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// namespaceSeams fakes the pool open and the namespace seam, recording each
// call in order, so a test pins that the IOContext is in its namespace before
// librbd resolves anything.
func namespaceSeams(ops *nativeCephOps, calls *[]string) {
	ops.openPool = func(_ *rados.Conn, pool string) (*rados.IOContext, error) {
		*calls = append(*calls, "open:"+pool)
		return &rados.IOContext{}, nil
	}
	ops.destroyIOContext = func(*rados.IOContext) { *calls = append(*calls, "destroy") }
	ops.setNamespace = func(_ *rados.IOContext, namespace string) { *calls = append(*calls, "ns:"+namespace) }
}

// Criterion 21: the namespaces are librbd's, with the default one "" first and
// listed once.
func TestRbdNamespacesListsTheDefaultNamespaceFirst(t *testing.T) {
	ops := newNativeCephOps()
	var calls []string
	namespaceSeams(ops, &calls)
	ops.listNamespaces = func(*rados.IOContext) ([]string, error) { return []string{"team-b", "team-a"}, nil }

	got, err := ops.rbdNamespaces(context.Background(), nil, "rbd")

	require.NoError(t, err)
	require.Equal(t, []string{"", "team-a", "team-b"}, got)
	require.Equal(t, []string{"open:rbd", "destroy"}, calls, "the listing runs in the pool's default namespace")

	ops.listNamespaces = func(*rados.IOContext) ([]string, error) { return nil, nil }
	got, err = ops.rbdNamespaces(context.Background(), nil, "rbd")
	require.NoError(t, err)
	require.Equal(t, []string{""}, got, "a pool without namespaces still has the default one")

	ops.listNamespaces = func(*rados.IOContext) ([]string, error) { return nil, errENOENT }
	_, err = ops.rbdNamespaces(context.Background(), nil, "gone")
	require.True(t, cephcontract.IsNotFound(err), "a removed pool answers ENOENT")
}

// Criterion 22: the stats are read from an IOContext opened in the namespace.
func TestRbdNamespaceStatsAreReadInsideTheNamespace(t *testing.T) {
	ops := newNativeCephOps()
	var calls []string
	namespaceSeams(ops, &calls)
	ops.poolStats = func(*rados.IOContext) (map[rbd.PoolStatOption]uint64, error) {
		calls = append(calls, "stats")
		return map[rbd.PoolStatOption]uint64{
			rbd.PoolStatOptionImages:                   3,
			rbd.PoolStatOptionImageSnapshots:           5,
			rbd.PoolStatOptionImageProvisionedBytes:    1 << 30,
			rbd.PoolStatOptionTrashImages:              2,
			rbd.PoolStatOptionImageMaxProvisionedBytes: 99,
		}, nil
	}

	got, err := ops.rbdNamespaceStats(context.Background(), nil, "rbd", "team-a")

	require.NoError(t, err)
	require.Equal(t, cephcontract.RBDNamespaceStats{Images: 3, Snapshots: 5, ProvisionedBytes: 1 << 30, TrashImages: 2}, got)
	require.Equal(t, []string{"open:rbd", "ns:team-a", "stats", "destroy"}, calls)

	calls = nil
	_, err = ops.rbdNamespaceStats(context.Background(), nil, "rbd", "")
	require.NoError(t, err)
	require.Equal(t, []string{"open:rbd", "stats", "destroy"}, calls, "the default namespace is left as opened")

	ops.poolStats = func(*rados.IOContext) (map[rbd.PoolStatOption]uint64, error) { return nil, errors.New("EIO") }
	_, err = ops.rbdNamespaceStats(context.Background(), nil, "rbd", "team-a")
	require.Error(t, err, "an unreadable stat is an error, never a zero count")
}

// Criterion 24: the snapshot images of a unit are listed inside its namespace.
func TestSnapshotImagesAreListedInsideTheNamespace(t *testing.T) {
	ops := newNativeCephOps()
	var calls []string
	namespaceSeams(ops, &calls)
	ops.getImageNames = func(*rados.IOContext) ([]string, error) {
		calls = append(calls, "list")
		return []string{"csi-snap-b", "csi-vol-x", "csi-snap-a"}, nil
	}

	got, err := withPoolNamespace(context.Background(), ops, nil, "rbd", "team-a", func(_ context.Context, ioctx *rados.IOContext) ([]string, error) {
		return ops.snapshotImageNames(ioctx)
	})

	require.NoError(t, err)
	require.Equal(t, []string{"csi-snap-a", "csi-snap-b"}, got)
	require.Equal(t, []string{"open:rbd", "ns:team-a", "list", "destroy"}, calls)
}

// Criterion 26: rbd_snap_rm opens the IOContext in the namespace before it
// resolves the image and the snapshot, and what the namespace does not have
// answers as already removed.
func TestRbdSnapshotRemoveResolvesInTheNamespaceAndAMissingSnapshotIsAlreadyRemoved(t *testing.T) {
	ops := newNativeCephOps()
	var calls []string
	swapSnapRmHooks(ops, &calls, map[string]error{
		"purge:csi-snap-a":          errENOENT,
		"image:csi-snap-a":          errENOENT,
		"snap:csi-vol-b@csi-snap-a": errENOENT,
	})
	ops.setNamespace = func(_ *rados.IOContext, namespace string) { calls = append(calls, "ns:"+namespace) }

	err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "team-a", "csi-snap-a", cephcontract.RBDSnapKindClone, "csi-vol-b")

	require.NoError(t, err, "a snapshot not found in the namespace removes nothing and is already removed")
	require.Equal(t, []string{"ns:team-a", "purge:csi-snap-a", "image:csi-snap-a", "snap:csi-vol-b@csi-snap-a"}, calls)

	calls = nil
	require.NoError(t, ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindDirect, "csi-vol-b"))
	require.Equal(t, []string{"snap:csi-vol-b@csi-snap-a"}, calls, "the default namespace sets none")
}

// Criterion 26: rbd_trash_purge sweeps the trash of the named namespace, read
// after the IOContext is in it, and never the pool's other namespaces.
func TestRbdTrashPurgeSweepsOnlyTheNamedNamespace(t *testing.T) {
	ops := newNativeCephOps()
	var calls []string
	namespaceSeams(ops, &calls)
	ops.getTrashList = func(*rados.IOContext) ([]rbdTrashEntry, error) {
		calls = append(calls, "trash")
		return []rbdTrashEntry{{ID: "expired", DefermentEnd: time.Now().Add(-time.Hour)}}, nil
	}
	ops.trashRemove = func(_ *rados.IOContext, id string, _ bool) error {
		calls = append(calls, "remove:"+id)
		return nil
	}

	result, err := ops.rbdTrashPurge(context.Background(), nil, "rbd", "team-a")

	require.NoError(t, err)
	require.Equal(t, 1, result.Purged)
	require.Equal(t, []string{"open:rbd", "ns:team-a", "trash", "remove:expired", "destroy"}, calls)

	calls = nil
	_, err = ops.rbdTrashPurge(context.Background(), nil, "rbd", "")
	require.NoError(t, err)
	require.Equal(t, []string{"open:rbd", "trash", "remove:expired", "destroy"}, calls, "no namespace purges the default one, never every namespace")
}
