package native

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// swapSnapHooks fakes the librbd image-listing/read seams. names is the pool's
// full image list; infos maps a clone image name to the facts a read-only open
// returns (missing = the open fails). opened records every image read.
func swapSnapHooks(ops *nativeCephOps, names []string, infos map[string]rbdImageInfo, opened *[]string) {
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return &rados.IOContext{}, nil }
	ops.destroyIOContext = func(*rados.IOContext) {}
	ops.getImageNames = func(*rados.IOContext) ([]string, error) { return names, nil }
	ops.readImageInfo = func(_ context.Context, _ *rados.IOContext, name string) (rbdImageInfo, error) {
		if opened != nil {
			*opened = append(*opened, name)
		}
		if info, ok := infos[name]; ok {
			return info, nil
		}
		return rbdImageInfo{}, errors.New("open failed")
	}
}

// The listing keeps only the `csi-snap-` images, sorted so a walk can resume
// after the last one it read, and opens none: a `csi-vol-` volume image is
// never read for "direct" snapshots, so the walk costs one read per snapshot,
// not per PVC.
func TestRbdSnapshotImagesListsOnlySnapshotImagesInOrder(t *testing.T) {
	ops := newNativeCephOps()
	var opened []string
	swapSnapHooks(ops, []string{"csi-vol-abc", "csi-snap-uuid2", "csi-snap-uuid1", "leftover"}, nil, &opened)

	names, err := ops.snapshotImageNames(nil)
	require.NoError(t, err)
	require.Equal(t, []string{"csi-snap-uuid1", "csi-snap-uuid2"}, names)
	require.Empty(t, opened)

	ops.getImageNames = func(*rados.IOContext) ([]string, error) { return nil, errors.New("list failed") }
	_, err = ops.snapshotImageNames(nil)
	require.Error(t, err)
}

// One clone image read gives its size, create time and parent volume; a failed
// open is returned to the walk, which decides (criterion 27).
func TestRbdSnapshotImageReadsOneClone(t *testing.T) {
	ops := newNativeCephOps()
	created := time.Unix(1700000000, 0)
	gib := uint64(1 << 30)
	swapSnapHooks(ops, nil, map[string]rbdImageInfo{
		"csi-snap-uuid1": {SizeBytes: &gib, CreatedAt: created, SourceImage: "csi-vol-abc"},
	}, nil)

	entry, err := ops.snapshotImageEntry(context.Background(), nil, "csi-snap-uuid1")
	require.NoError(t, err)
	assert.Equal(t, "csi-snap-uuid1", entry.Name)
	require.NotNil(t, entry.SizeBytes)
	assert.Equal(t, uint64(1<<30), *entry.SizeBytes)
	assert.Equal(t, created, entry.CreatedAt)
	assert.Equal(t, "csi-vol-abc", entry.SourceImage)
	assert.Equal(t, "csi-vol-abc", entry.SourceVolume) // parent volume = the PVC's image
	assert.Equal(t, cephcontract.RBDSnapKindClone, entry.Kind)

	_, err = ops.snapshotImageEntry(context.Background(), nil, "csi-snap-unreadable")
	require.ErrorContains(t, err, "open failed")
}

// A size that GetSize failed to read is not a size of 0: it stays unobserved.
func TestRbdSnapshotImageWithoutAnObservedSizeKeepsItNil(t *testing.T) {
	ops := newNativeCephOps()
	swapSnapHooks(ops, nil, map[string]rbdImageInfo{"csi-snap-uuid1": {SourceImage: "csi-vol-abc"}}, nil)
	entry, err := ops.snapshotImageEntry(context.Background(), nil, "csi-snap-uuid1")
	require.NoError(t, err)
	require.Nil(t, entry.SizeBytes)
}

// Criterion 21 (ceph-admin-operations): the listing and every image read are
// separate native calls, each bounded by its own op timeout, so a pool whose
// images together take longer than one op timeout is still read completely,
// and one image that hangs costs only its own call. The caller's ctx still
// bounds each call. The reads run on synctest's fake clock.
func TestRBDSnapshotInventoryIsBoundedPerImage(t *testing.T) {
	synctest.Test(t, testRBDSnapshotInventoryIsBoundedPerImage)
}

func testRBDSnapshotInventoryIsBoundedPerImage(t *testing.T) {
	ops := newNativeCephOps()
	ops.opTimeout = 40 * time.Millisecond
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return nil, nil }
	ops.destroyIOContext = func(*rados.IOContext) {}
	var names []string
	for _, id := range strings.Split("abcdefgh", "") {
		names = append(names, cephcontract.CSISnapPrefix+id)
	}
	ops.getImageNames = func(*rados.IOContext) ([]string, error) { return names, nil }
	hang := map[string]bool{cephcontract.CSISnapPrefix + "c": true}
	ops.readImageInfo = func(_ context.Context, _ *rados.IOContext, name string) (rbdImageInfo, error) {
		if hang[name] {
			time.Sleep(200 * time.Millisecond)
		} else {
			time.Sleep(15 * time.Millisecond)
		}
		seven := uint64(7)
		return rbdImageInfo{SizeBytes: &seven, SourceImage: "csi-vol-src"}, nil
	}
	c := connectedClient(t, ops)
	defer c.Close(context.Background())

	listed, err := c.RBDSnapshotImages(context.Background(), "rbd", "")
	require.NoError(t, err)
	require.Equal(t, names, listed)
	start := time.Now()
	for _, name := range listed {
		entry, err := c.RBDSnapshotImage(context.Background(), "rbd", "", name)
		if hang[name] {
			require.ErrorIs(t, err, context.DeadlineExceeded, "the hanging image costs its own op timeout")
			continue
		}
		require.NoError(t, err)
		require.NotNil(t, entry.SizeBytes, name)
	}
	require.Greater(t, time.Since(start), ops.opTimeout, "the pool took longer than one op timeout and was still read")

	// The caller's ctx bounds a call within its op timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	_, err = c.RBDSnapshotImage(ctx, "rbd", "", names[0])
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// Criterion 27 (ceph-admin-operations): an image that is gone when it is read
// answers ENOENT, whichever library reported it, and the read passes it on so
// the walk omits the snapshot; a missing QoS key is absence too.
func TestSnapshotImageReadPassesNotFoundThrough(t *testing.T) {
	ops := newNativeCephOps()
	swapSnapHooks(ops, nil, nil, nil)
	for _, notFound := range []error{errENOENT, rados.ErrNotFound, rbd.ErrNotFound} {
		assert.True(t, cephcontract.IsNotFound(notFound), "%v", notFound)
		ops.readImageInfo = func(context.Context, *rados.IOContext, string) (rbdImageInfo, error) { return rbdImageInfo{}, notFound }
		_, err := ops.snapshotImageEntry(context.Background(), nil, "csi-snap-gone")
		require.True(t, cephcontract.IsNotFound(err), "%v", err)
	}
	ops.getPoolMetadata = func(*rados.IOContext, string) (string, error) { return "", rados.ErrNotFound }
	inv, err := ops.rbdPoolInventory(context.Background(), nil, "rbd")
	require.NoError(t, err, "a missing QoS key is absence, not a failed read")
	require.Empty(t, inv.QoS)
}
