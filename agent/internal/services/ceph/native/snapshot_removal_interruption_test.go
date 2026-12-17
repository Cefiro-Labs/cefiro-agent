package native

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"context"
	"errors"
	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestSnapshotRemovalStopsAtFailedOrCancelledStage(t *testing.T) {
	for _, stage := range []string{"open", "purge", "parent", "cancel-before-open", "cancel-after-open", "cancel-after-purge"} {
		t.Run(stage, func(t *testing.T) {
			testSnapshotRemovalStopsAtFailedOrCancelledStageCase(t, stage)
		})
	}
	ops := newNativeCephOps()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, ops.removeDirectSnapshot(ctx, nil, "source", "snapshot"), context.Canceled)
}

func testSnapshotRemovalStopsAtFailedOrCancelledStageCase(t *testing.T, stage string) {
	t.Helper()
	ops := newNativeCephOps()
	var calls []string
	failure := errors.New("permission denied")
	failures := map[string]error{}
	if stage == "purge" {
		failures["purge:csi-snap-a"] = failure
	}
	if stage == "parent" {
		failures["snap:csi-vol-b@csi-snap-a"] = failure
	}
	swapSnapRmHooks(ops, &calls, failures)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	destroyed := false
	ops.destroyIOContext = func(*rados.IOContext) { destroyed = true }
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) {
		if stage == "open" {
			return nil, failure
		}
		if stage == "cancel-after-open" {
			cancel()
		}
		return nil, nil
	}
	if stage == "cancel-before-open" {
		cancel()
	}
	if stage == "cancel-after-purge" {
		ops.purgeImageSnaps = func(context.Context, *rados.IOContext, string) (int, error) {
			calls = append(calls, "purge:csi-snap-a")
			cancel()
			return 1, nil
		}
	}
	err := ops.rbdSnapshotRemove(ctx, nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindClone, "csi-vol-b")
	if ctx.Err() != nil {
		require.ErrorIs(t, err, context.Canceled)
	} else {
		require.ErrorIs(t, err, failure)
	}
	switch stage {
	case "open", "cancel-before-open":
		require.False(t, destroyed)
		require.Empty(t, calls)
	case "cancel-after-open":
		require.True(t, destroyed)
		require.Empty(t, calls)
	case "purge", "cancel-after-purge":
		require.True(t, destroyed)
		require.Equal(t, []string{"purge:csi-snap-a"}, calls)
	case "parent":
		require.ErrorContains(t, err, "clone image removed but parent snapshot")
		require.Equal(t, []string{"purge:csi-snap-a", "image:csi-snap-a", "snap:csi-vol-b@csi-snap-a"}, calls)
	}
}

func TestTrashCancellationStopsBeforeNextImage(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ops := newNativeCephOps()
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return nil, nil }
	ops.destroyIOContext = func(*rados.IOContext) {}
	ops.getTrashList = func(*rados.IOContext) ([]rbdTrashEntry, error) {
		return []rbdTrashEntry{{ID: "first"}, {ID: "second"}}, nil
	}
	var removed []string
	ops.trashRemove = func(_ *rados.IOContext, id string, _ bool) error { removed = append(removed, id); cancel(); return nil }
	result, err := ops.rbdTrashPurge(ctx, nil, "pool", "")
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, result.Purged)
	require.Equal(t, []string{"first"}, removed)
}

func TestCloneCancellationDoesNotDeleteAfterPurge(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ops := newNativeCephOps()
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return nil, nil }
	ops.destroyIOContext = func(*rados.IOContext) {}
	ops.countImageChildren = func(context.Context, *rados.IOContext, string) (int, error) { return 0, nil }
	ops.purgeImageSnaps = func(context.Context, *rados.IOContext, string) (int, error) { cancel(); return 1, nil }
	ops.removeImage = func(*rados.IOContext, string) error { t.Error("delete after cancellation"); return nil }
	err := ops.rbdSnapshotRemove(ctx, nil, "pool", "", "csi-snap-a", cephcontract.RBDSnapKindClone, "csi-vol-b")
	require.ErrorIs(t, err, context.Canceled)
}
