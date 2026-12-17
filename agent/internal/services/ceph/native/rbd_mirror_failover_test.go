package native

import (
	"context"
	"errors"
	"testing"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// MonTell reaches the monitor through the same native seam as MonCommand, so
// the agent's session read is testable without a cluster: the monitor's name
// and the one JSON argument arrive as the caller gave them.
func TestMonTellSendsTheCommandToTheNamedMonitor(t *testing.T) {
	ops := newNativeCephOps()
	var gotMon string
	var gotArgs [][]byte
	ops.monCommandTarget = func(_ *rados.Conn, mon string, args [][]byte) ([]byte, string, error) {
		gotMon, gotArgs = mon, args
		return []byte(`[]`), "", nil
	}
	c := connectedClient(t, ops)
	defer c.Close(context.Background())

	buf, status, err := c.MonTell(context.Background(), "a", []byte(`{"prefix":"sessions"}`))
	require.NoError(t, err)
	require.Empty(t, status)
	require.Equal(t, `[]`, string(buf))
	require.Equal(t, "a", gotMon)
	require.Equal(t, [][]byte{[]byte(`{"prefix":"sessions"}`)}, gotArgs)
}

// fakeMirrorSnapshots is an open image for newestMirrorSnapshot: its snapshot
// IDs in the order librbd listed them, and the ones of the mirror namespace.
type fakeMirrorSnapshots struct {
	ids     []uint64
	mirror  map[uint64]cephcontract.MirrorSnapshot
	listErr error
	typeErr map[uint64]error
	readErr map[uint64]error
	// asked are the snapshots whose namespace type was read, in order.
	asked []uint64
}

func (f *fakeMirrorSnapshots) snapshotIDs() ([]uint64, error) { return f.ids, f.listErr }

func (f *fakeMirrorSnapshots) isMirrorSnapshot(id uint64) (bool, error) {
	f.asked = append(f.asked, id)
	if err := f.typeErr[id]; err != nil {
		return false, err
	}
	_, ok := f.mirror[id]
	return ok, nil
}

func (f *fakeMirrorSnapshots) mirrorSnapshot(id uint64) (cephcontract.MirrorSnapshot, error) {
	if err := f.readErr[id]; err != nil {
		return cephcontract.MirrorSnapshot{}, err
	}
	snap := f.mirror[id]
	snap.ID = id
	return snap, nil
}

// Criterion 22 of mirroring-failover: the proof of a received demotion is the
// image's newest mirror snapshot, the one with the highest ID, as librbd picks
// it for the image's promotion state. An older demotion a later snapshot has
// overtaken is never answered, and a snapshot that cannot be read is an error,
// not a reason to answer an older one.
func TestNewestMirrorSnapshotIsTheHighestIDOfTheMirrorNamespace(t *testing.T) {
	demoted := cephcontract.MirrorSnapshot{State: cephcontract.MirrorSnapshotNonPrimaryDemoted, Complete: true}
	nonPrimary := cephcontract.MirrorSnapshot{State: cephcontract.MirrorSnapshotNonPrimary, Complete: true}
	copying := cephcontract.MirrorSnapshot{State: cephcontract.MirrorSnapshotNonPrimaryDemoted}
	ctx := context.Background()

	t.Run("the copied demotion under newer user snapshots", func(t *testing.T) {
		img := &fakeMirrorSnapshots{ids: []uint64{31, 7, 12, 30}, mirror: map[uint64]cephcontract.MirrorSnapshot{7: nonPrimary, 12: demoted}}
		snap, err := newestMirrorSnapshot(ctx, img)
		require.NoError(t, err)
		require.Equal(t, &cephcontract.MirrorSnapshot{ID: 12, State: cephcontract.MirrorSnapshotNonPrimaryDemoted, Complete: true}, snap)
		require.Equal(t, []uint64{31, 30, 12}, img.asked, "read from the newest down, and no further than the first mirror snapshot")
		require.Equal(t, []uint64{31, 7, 12, 30}, img.ids, "the listing is not reordered in place")
	})
	t.Run("an old demotion a later snapshot of the peer has overtaken", func(t *testing.T) {
		img := &fakeMirrorSnapshots{ids: []uint64{12, 14}, mirror: map[uint64]cephcontract.MirrorSnapshot{12: demoted, 14: nonPrimary}}
		snap, err := newestMirrorSnapshot(ctx, img)
		require.NoError(t, err)
		require.Equal(t, uint64(14), snap.ID)
		require.Equal(t, cephcontract.MirrorSnapshotNonPrimary, snap.State)
	})
	t.Run("a demotion still being copied", func(t *testing.T) {
		img := &fakeMirrorSnapshots{ids: []uint64{12, 14}, mirror: map[uint64]cephcontract.MirrorSnapshot{12: nonPrimary, 14: copying}}
		snap, err := newestMirrorSnapshot(ctx, img)
		require.NoError(t, err)
		require.Equal(t, uint64(14), snap.ID)
		require.False(t, snap.Complete)
	})
	t.Run("no mirror snapshot (journal mode)", func(t *testing.T) {
		for _, ids := range [][]uint64{nil, {3, 4}} {
			snap, err := newestMirrorSnapshot(ctx, &fakeMirrorSnapshots{ids: ids})
			require.NoError(t, err)
			require.Nil(t, snap)
		}
	})
	t.Run("a failed read is an error, never an older snapshot", func(t *testing.T) {
		boom := errors.New("boom")
		_, err := newestMirrorSnapshot(ctx, &fakeMirrorSnapshots{listErr: boom})
		require.ErrorIs(t, err, boom)

		img := &fakeMirrorSnapshots{ids: []uint64{12, 14}, mirror: map[uint64]cephcontract.MirrorSnapshot{12: demoted}, typeErr: map[uint64]error{14: errENOENT}}
		snap, err := newestMirrorSnapshot(ctx, img)
		require.ErrorIs(t, err, errENOENT)
		require.Nil(t, snap)
		require.Equal(t, []uint64{14}, img.asked, "the older demotion is not consulted")

		img = &fakeMirrorSnapshots{ids: []uint64{12, 14}, mirror: map[uint64]cephcontract.MirrorSnapshot{12: demoted, 14: nonPrimary}, readErr: map[uint64]error{14: boom}}
		snap, err = newestMirrorSnapshot(ctx, img)
		require.ErrorIs(t, err, boom)
		require.Nil(t, snap)
	})
	t.Run("a cancelled read", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		img := &fakeMirrorSnapshots{ids: []uint64{12}, mirror: map[uint64]cephcontract.MirrorSnapshot{12: demoted}}
		_, err := newestMirrorSnapshot(cancelled, img)
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, img.asked)
	})
}

// The states are librbd's rbd_snap_mirror_state_t, in the order of its header;
// a value this build does not know proves nothing.
func TestMirrorSnapshotStatesFollowLibrbd(t *testing.T) {
	require.Equal(t, cephcontract.MirrorSnapshotPrimary, mirrorSnapshotStateFromCode(0))
	require.Equal(t, cephcontract.MirrorSnapshotPrimaryDemoted, mirrorSnapshotStateFromCode(1))
	require.Equal(t, cephcontract.MirrorSnapshotNonPrimary, mirrorSnapshotStateFromCode(2))
	require.Equal(t, cephcontract.MirrorSnapshotNonPrimaryDemoted, mirrorSnapshotStateFromCode(3))
	require.Equal(t, cephcontract.MirrorSnapshotUnknown, mirrorSnapshotStateFromCode(4))
	require.Equal(t, cephcontract.MirrorSnapshotUnknown, mirrorSnapshotStateFromCode(-1))
}

// The image's mirror read carries the newest mirror snapshot of a copy (a
// mirrored image that is not primary), in the pool namespace asked for. A
// primary, unmirrored or missing image is not read for one, and a snapshot read
// that fails leaves the image's own read standing, with the reason.
func TestImageMirrorInfoCarriesTheNewestMirrorSnapshotOfACopy(t *testing.T) {
	copyInfo := cephcontract.MirrorImageInfo{Exists: true, Mirrored: true, GlobalID: "g1", LocalState: "up+unknown", LocalDescription: "remote image is not primary",
		Mode: cephcontract.MirrorModeSnapshot, MirrorUUID: "0a0a0a0a-1111-4111-8111-111111111111"}
	demoted := &cephcontract.MirrorSnapshot{ID: 12, State: cephcontract.MirrorSnapshotNonPrimaryDemoted, Complete: true,
		PrimaryMirrorUUID: "08a5236c-2222-4222-8222-222222222222", PrimarySnapID: 41}
	type seen struct {
		pool, namespace string
		images          []string
		snapshotReads   int
	}
	client := func(t *testing.T, info cephcontract.MirrorImageInfo, infoErr error, snap *cephcontract.MirrorSnapshot, snapErr error) (*cephRadosClient, *seen) {
		ops := newNativeCephOps()
		got := &seen{}
		ops.openPool = func(_ *rados.Conn, pool string) (*rados.IOContext, error) { got.pool = pool; return nil, nil }
		ops.setNamespace = func(_ *rados.IOContext, ns string) { got.namespace = ns }
		ops.destroyIOContext = func(*rados.IOContext) {}
		ops.readMirrorImage = func(_ context.Context, _ *rados.IOContext, image string) (cephcontract.MirrorImageInfo, error) {
			got.images = append(got.images, image)
			return info, infoErr
		}
		ops.newestMirrorSnapshot = func(_ context.Context, _ *rados.IOContext, image string) (*cephcontract.MirrorSnapshot, error) {
			got.snapshotReads++
			got.images = append(got.images, image)
			return snap, snapErr
		}
		c := connectedClient(t, ops)
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		return c, got
	}

	t.Run("a copy with its copied demotion", func(t *testing.T) {
		c, got := client(t, copyInfo, nil, demoted, nil)
		out, err := c.RBDImageMirrorInfo(context.Background(), "replicapool", "tenant-a", "csi-vol-1")
		require.NoError(t, err)
		want := copyInfo
		want.NewestMirrorSnapshot = demoted
		require.Equal(t, want, out)
		require.Equal(t, seen{pool: "replicapool", namespace: "tenant-a", images: []string{"csi-vol-1", "csi-vol-1"}, snapshotReads: 1}, *got)
	})
	t.Run("a copy without a mirror snapshot", func(t *testing.T) {
		c, _ := client(t, copyInfo, nil, nil, nil)
		out, err := c.RBDImageMirrorInfo(context.Background(), "replicapool", "", "csi-vol-1")
		require.NoError(t, err)
		require.Equal(t, copyInfo, out)
	})
	t.Run("a snapshot read that fails", func(t *testing.T) {
		c, _ := client(t, copyInfo, nil, demoted, nativeError{op: "snap list", code: -110})
		out, err := c.RBDImageMirrorInfo(context.Background(), "replicapool", "", "csi-vol-1")
		require.NoError(t, err)
		require.Nil(t, out.NewestMirrorSnapshot, "a failed read answers no snapshot, which proves nothing")
		require.Equal(t, "rbd: snap list: ret=-110", out.MirrorSnapshotError)
		require.Equal(t, "remote image is not primary", out.LocalDescription)
		require.Equal(t, cephcontract.MirrorModeSnapshot, out.Mode)
	})
	t.Run("a demoted image names its own demotion", func(t *testing.T) {
		own := &cephcontract.MirrorSnapshot{ID: 41, State: cephcontract.MirrorSnapshotPrimaryDemoted, Complete: true}
		c, got := client(t, copyInfo, nil, own, nil)
		out, err := c.RBDImageMirrorInfo(context.Background(), "replicapool", "", "csi-vol-1")
		require.NoError(t, err)
		require.Equal(t, own, out.NewestMirrorSnapshot)
		require.Equal(t, "0a0a0a0a-1111-4111-8111-111111111111", out.MirrorUUID)
		require.Equal(t, 1, got.snapshotReads)
	})
	for name, info := range map[string]cephcontract.MirrorImageInfo{
		"a primary image":      {Exists: true, Mirrored: true, Primary: true, LocalState: "up+stopped", LocalDescription: "local image is primary"},
		"an unmirrored image":  {Exists: true},
		"an image that is not": {},
	} {
		t.Run(name, func(t *testing.T) {
			c, got := client(t, info, nil, demoted, nil)
			out, err := c.RBDImageMirrorInfo(context.Background(), "replicapool", "", "csi-vol-1")
			require.NoError(t, err)
			require.Equal(t, info, out)
			require.Zero(t, got.snapshotReads)
		})
	}
	t.Run("an image read that fails", func(t *testing.T) {
		boom := errors.New("boom")
		c, got := client(t, cephcontract.MirrorImageInfo{Exists: true, Mirrored: true}, boom, demoted, nil)
		_, err := c.RBDImageMirrorInfo(context.Background(), "replicapool", "", "csi-vol-1")
		require.ErrorIs(t, err, boom)
		require.Zero(t, got.snapshotReads)
	})
}

// The mode decides what proves a received demotion (criterion 22), so a mode
// this build does not know fails the read instead of passing for one it knows.
func TestMirrorModeNamesAreTheTwoModesOrAnError(t *testing.T) {
	name, err := mirrorModeName(rbd.ImageMirrorModeSnapshot)
	require.NoError(t, err)
	require.Equal(t, cephcontract.MirrorModeSnapshot, name)
	name, err = mirrorModeName(rbd.ImageMirrorModeJournal)
	require.NoError(t, err)
	require.Equal(t, cephcontract.MirrorModeJournal, name)
	name, err = mirrorModeName(rbd.ImageMirrorMode(7))
	require.Error(t, err)
	require.Empty(t, name)
}
