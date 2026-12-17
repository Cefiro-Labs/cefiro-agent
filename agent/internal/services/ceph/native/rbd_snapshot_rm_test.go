package native

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// codedErr mimics go-ceph's errutil errors: matching happens through the
// ErrorCode() interface, not sentinel equality.
type codedErr struct{ code int }

func (e codedErr) Error() string  { return fmt.Sprintf("rados: ret=%d", e.code) }
func (e codedErr) ErrorCode() int { return e.code }

var errENOENT = codedErr{code: -2}

// swapSnapRmHooks fakes the librbd removal seams, recording the mutating calls
// in order and failing the ones listed in fail. A purge removes one snapshot
// unless it fails; no image has clone children.
func swapSnapRmHooks(ops *nativeCephOps, calls *[]string, fail map[string]error) {
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return nil, nil }
	ops.destroyIOContext = func(*rados.IOContext) {}
	ops.countImageChildren = func(context.Context, *rados.IOContext, string) (int, error) { return 0, nil }
	ops.removeImageSnap = func(ctx context.Context, _ *rados.IOContext, img, snap string) error {
		key := "snap:" + img + "@" + snap
		*calls = append(*calls, key)
		return fail[key]
	}
	ops.purgeImageSnaps = func(ctx context.Context, _ *rados.IOContext, img string) (int, error) {
		key := "purge:" + img
		*calls = append(*calls, key)
		if err := fail[key]; err != nil {
			return 0, err
		}
		return 1, nil
	}
	ops.removeImage = func(_ *rados.IOContext, img string) error {
		key := "image:" + img
		*calls = append(*calls, key)
		return fail[key]
	}
}

func TestRbdSnapshotRemove_Direct(t *testing.T) {
	ops := newNativeCephOps()

	var calls []string
	swapSnapRmHooks(ops, &calls, nil)

	if err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindDirect, "csi-vol-b"); err != nil {
		t.Fatalf("direct remove: %v", err)
	}
	require.Equal(t, []string{"snap:csi-vol-b@csi-snap-a"}, calls)
}

func TestRbdSnapshotRemove_CloneOrderAndParentCleanup(t *testing.T) {
	ops := newNativeCephOps()

	var calls []string
	swapSnapRmHooks(ops, &calls, nil)

	if err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindClone, "csi-vol-b"); err != nil {
		t.Fatalf("clone remove: %v", err)
	}
	// The clone's own snaps must go first, the parent snapshot last (it cannot
	// be removed while the child clone exists).
	require.Equal(t, []string{"purge:csi-snap-a", "image:csi-snap-a", "snap:csi-vol-b@csi-snap-a"}, calls)
}

func TestRbdSnapshotRemove_CloneWithoutParentSkipsParentSnap(t *testing.T) {
	ops := newNativeCephOps()

	var calls []string
	swapSnapRmHooks(ops, &calls, nil)

	if err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindClone, ""); err != nil {
		t.Fatalf("clone remove without parent: %v", err)
	}
	require.Equal(t, []string{"purge:csi-snap-a", "image:csi-snap-a"}, calls, "no parent snapshot removal without a recorded source")
}

func TestRbdSnapshotRemove_NotFoundIsSuccess(t *testing.T) {
	ops := newNativeCephOps()

	var calls []string
	fail := map[string]error{
		"purge:csi-snap-a":          errENOENT,
		"image:csi-snap-a":          errENOENT,
		"snap:csi-vol-b@csi-snap-a": errENOENT,
	}
	swapSnapRmHooks(ops, &calls, fail)

	if err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindClone, "csi-vol-b"); err != nil {
		t.Fatalf("ENOENT should be treated as already-removed, got %v", err)
	}
	require.Equal(t, []string{"purge:csi-snap-a", "image:csi-snap-a", "snap:csi-vol-b@csi-snap-a"}, calls, "every step ran: each not-found counts as done")
	calls = nil
	if err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindDirect, "csi-vol-b"); err != nil {
		t.Fatalf("ENOENT should be treated as already-removed, got %v", err)
	}
	require.Equal(t, []string{"snap:csi-vol-b@csi-snap-a"}, calls)
}

func TestRbdSnapshotRemove_RealErrorsPropagate(t *testing.T) {
	ops := newNativeCephOps()

	var calls []string
	fail := map[string]error{"image:csi-snap-a": errors.New("device busy")}
	swapSnapRmHooks(ops, &calls, fail)

	err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindClone, "csi-vol-b")
	if err == nil || !strings.Contains(err.Error(), "removing clone image") {
		t.Fatalf("expected clone-image error, got %v", err)
	}
	require.Equal(t, []string{"purge:csi-snap-a", "image:csi-snap-a"}, calls, "the removal stops at the failed step")

	calls = nil
	if err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", "bogus", ""); err == nil {
		t.Fatal("unknown kind must error")
	}
	require.Empty(t, calls, "an unknown kind runs no step")
}

// Criterion 18 (ceph-admin-operations), native side: an error raised after a
// step of a clone removal already changed something is marked as such
// (cephcontract.AfterMutation); a direct snapshot whose single removal is
// refused changed nothing and is not.
func TestSnapshotRemovalMarksErrorsAfterAMutation(t *testing.T) {
	ops := newNativeCephOps()
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return nil, nil }
	ops.destroyIOContext = func(*rados.IOContext) {}
	ops.countImageChildren = func(context.Context, *rados.IOContext, string) (int, error) { return 0, nil }
	purged := 1
	ops.purgeImageSnaps = func(context.Context, *rados.IOContext, string) (int, error) { return purged, nil }
	ops.removeImage = func(*rados.IOContext, string) error { return codedErr{code: -5} }
	ops.removeImageSnap = func(context.Context, *rados.IOContext, string, string) error { return codedErr{code: -16} }
	remove := func(ctx context.Context, kind string) error {
		return ops.rbdSnapshotRemove(ctx, nil, "rbd", "", "csi-snap-1", kind, "csi-vol-1")
	}

	// Clone image snapshots purged, image removal refused.
	err := remove(context.Background(), cephcontract.RBDSnapKindClone)
	require.True(t, cephcontract.IsMutationStarted(err), "%v", err)

	// The clone image had no snapshot to purge, and its removal was refused:
	// nothing changed.
	purged = 0
	err = remove(context.Background(), cephcontract.RBDSnapKindClone)
	require.ErrorContains(t, err, "removing clone image")
	require.False(t, cephcontract.IsMutationStarted(err), "%v", err)
	require.False(t, cephcontract.IsNotStarted(err), "%v", err)

	// Clone image removed, parent snapshot refused.
	ops.removeImage = func(*rados.IOContext, string) error { return nil }
	err = remove(context.Background(), cephcontract.RBDSnapKindClone)
	require.True(t, cephcontract.IsMutationStarted(err), "%v", err)

	// The clone image was already gone and nothing was purged: the parent
	// snapshot refused is a single step that changed nothing.
	ops.removeImage = func(*rados.IOContext, string) error { return errENOENT }
	err = remove(context.Background(), cephcontract.RBDSnapKindClone)
	require.ErrorContains(t, err, "parent snapshot")
	require.False(t, cephcontract.IsMutationStarted(err), "%v", err)

	// Cancelled between the purge and the image removal.
	ctx, cancel := context.WithCancel(context.Background())
	ops.purgeImageSnaps = func(context.Context, *rados.IOContext, string) (int, error) { cancel(); return 1, nil }
	err = remove(ctx, cephcontract.RBDSnapKindClone)
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, cephcontract.IsMutationStarted(err), "%v", err)

	// A direct snapshot whose single removal is refused changed nothing.
	err = remove(context.Background(), cephcontract.RBDSnapKindDirect)
	require.Error(t, err)
	require.False(t, cephcontract.IsMutationStarted(err), "%v", err)
	require.False(t, cephcontract.IsNotStarted(err), "%v", err)
}

// Criterion 32 (ceph-admin-operations): a clone image whose snapshot backs
// clone children (volumes restored from it, kept unflattened) cannot be
// removed: librbd would move the snapshot to the trash and then always refuse
// the image. rbd_snap_rm lists the children before changing anything and
// refuses as not started, as it does when it cannot tell.
func TestRbdSnapRmRefusesSnapshotWithCloneChildren(t *testing.T) {
	for _, tc := range []struct {
		name     string
		children int
		err      error
		message  string
	}{
		{name: "restored volumes", children: 2, message: "has 2 clone children"},
		{name: "children unreadable", err: codedErr{code: -5}, message: "checking the clone children"},
		{name: "cancelled", err: context.Canceled, message: "checking the clone children"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := newNativeCephOps()
			var calls []string
			swapSnapRmHooks(ops, &calls, nil)
			var checked []string
			ops.countImageChildren = func(_ context.Context, _ *rados.IOContext, img string) (int, error) {
				checked = append(checked, img)
				return tc.children, tc.err
			}
			err := ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindClone, "csi-vol-b")
			requireNotStarted(t, err)
			require.False(t, cephcontract.IsMutationStarted(err))
			require.ErrorContains(t, err, tc.message)
			require.Equal(t, []string{"csi-snap-a"}, checked)
			require.Empty(t, calls, "nothing may change before the children were ruled out")
		})
	}

	// A clone image that is already gone has no children: the removal goes on
	// and finds every step already done.
	ops := newNativeCephOps()
	var calls []string
	swapSnapRmHooks(ops, &calls, map[string]error{"purge:csi-snap-a": errENOENT, "image:csi-snap-a": errENOENT})
	ops.countImageChildren = func(context.Context, *rados.IOContext, string) (int, error) { return 0, errENOENT }
	require.NoError(t, ops.rbdSnapshotRemove(context.Background(), nil, "rbd", "", "csi-snap-a", cephcontract.RBDSnapKindClone, "csi-vol-b"))
	require.Equal(t, []string{"purge:csi-snap-a", "image:csi-snap-a", "snap:csi-vol-b@csi-snap-a"}, calls)
}
