package native

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rbd"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

type inspectedRbdImage struct {
	called            []string
	fail, cancelAfter string
	cancel            context.CancelFunc
}

func (i *inspectedRbdImage) record(operation string) error {
	i.called = append(i.called, operation)
	if i.cancelAfter == operation {
		i.cancel()
	}
	if i.fail == operation {
		return errors.New("native read failed")
	}
	return nil
}
func (i *inspectedRbdImage) GetSize() (uint64, error) {
	if err := i.record("size"); err != nil {
		return 0, err
	}
	return 1<<54 + 1, nil
}
func (i *inspectedRbdImage) GetCreateTimestamp() (rbd.Timespec, error) {
	return rbd.Timespec{Sec: 1700000000, Nsec: 123}, i.record("created")
}
func (i *inspectedRbdImage) GetParent() (*rbd.ParentInfo, error) {
	p := &rbd.ParentInfo{}
	p.Image.ImageName = "csi-vol-source"
	return p, i.record("parent")
}

func TestRbdImageMetadataReadsAreIndependentAndPreserveExactSize(t *testing.T) {
	for _, failed := range []string{"", "size", "created", "parent"} {
		t.Run("failed="+failed, func(t *testing.T) {
			img := &inspectedRbdImage{fail: failed}
			info, err := readRbdImageInfo(context.Background(), img)
			require.NoError(t, err)
			size := uint64(1<<54 + 1)
			expected := rbdImageInfo{SizeBytes: &size, CreatedAt: time.Unix(1700000000, 123), SourceImage: "csi-vol-source"}
			switch failed {
			case "size":
				expected.SizeBytes = nil
			case "created":
				expected.CreatedAt = time.Time{}
			case "parent":
				expected.SourceImage = ""
			}
			require.Equal(t, expected, info)
			require.Equal(t, []string{"size", "created", "parent"}, img.called)
		})
	}
}

func TestRbdImageInspectionCancellationStopsSubsequentNativeReads(t *testing.T) {
	for _, after := range []string{"before", "size", "created"} {
		t.Run("metadata/"+after, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			img := &inspectedRbdImage{cancelAfter: after, cancel: cancel}
			if after == "before" {
				cancel()
			}
			info, err := readRbdImageInfo(ctx, img)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, rbdImageInfo{}, info)
			require.NotContains(t, img.called, "parent")
		})
	}
}

type removableRbdSnapshot struct {
	called            []string
	protected         bool
	fail, cancelAfter string
	cancel            context.CancelFunc
}

func (s *removableRbdSnapshot) call(operation string) error {
	s.called = append(s.called, operation)
	if operation == s.cancelAfter {
		s.cancel()
	}
	if operation == s.fail {
		return errors.New("native mutation failed")
	}
	return nil
}
func (s *removableRbdSnapshot) IsProtected() (bool, error) { return s.protected, s.call("inspect") }
func (s *removableRbdSnapshot) Unprotect() error           { return s.call("unprotect") }
func (s *removableRbdSnapshot) Remove() error              { return s.call("remove") }

func TestRbdSnapshotPurgeHonorsProtectionFailureAndCancellation(t *testing.T) {
	for _, tc := range []struct {
		name              string
		protected         bool
		fail, cancelAfter string
		calls             []string
		wantError         bool
		started           bool // the error follows a successful unprotect
	}{
		{name: "protected", protected: true, calls: []string{"inspect", "unprotect", "remove"}},
		{name: "unprotected", calls: []string{"inspect", "remove"}},
		{name: "inspection unavailable", fail: "inspect", calls: []string{"inspect", "remove"}},
		{name: "unprotect rejected", protected: true, fail: "unprotect", calls: []string{"inspect", "unprotect"}, wantError: true},
		{name: "remove rejected", fail: "remove", calls: []string{"inspect", "remove"}, wantError: true},
		{name: "already cancelled", cancelAfter: "before", wantError: true},
		{name: "cancelled before unprotect", protected: true, cancelAfter: "inspect", calls: []string{"inspect"}, wantError: true},
		{name: "cancelled before removal", protected: true, cancelAfter: "unprotect", calls: []string{"inspect", "unprotect"}, wantError: true, started: true},
		{name: "remove rejected after unprotect", protected: true, fail: "remove", calls: []string{"inspect", "unprotect", "remove"}, wantError: true, started: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			snap := &removableRbdSnapshot{protected: tc.protected, fail: tc.fail, cancelAfter: tc.cancelAfter, cancel: cancel}
			if tc.cancelAfter == "before" {
				cancel()
			}
			err := purgeImageSnapshot(ctx, snap)
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if tc.cancelAfter != "" {
				require.ErrorIs(t, err, context.Canceled)
			}
			require.Equal(t, tc.started, cephcontract.IsMutationStarted(err), "started")
			require.Equal(t, tc.calls, snap.called)
		})
	}
}

// A failure after the first snapshot of an image was removed leaves the image
// partly purged; a failure on the first one changed nothing.
func TestRbdSnapshotListPurgeMarksPartialProgress(t *testing.T) {
	first := &removableRbdSnapshot{fail: "remove"}
	removed, err := purgeSnapshots(context.Background(), []rbdSnapshotRemover{first, &removableRbdSnapshot{}})
	require.Error(t, err)
	require.False(t, cephcontract.IsMutationStarted(err))
	require.Zero(t, removed)

	second := &removableRbdSnapshot{fail: "remove"}
	removed, err = purgeSnapshots(context.Background(), []rbdSnapshotRemover{&removableRbdSnapshot{}, second})
	require.Error(t, err)
	require.True(t, cephcontract.IsMutationStarted(err))
	require.Equal(t, 1, removed)

	removed, err = purgeSnapshots(context.Background(), []rbdSnapshotRemover{&removableRbdSnapshot{}, &removableRbdSnapshot{}})
	require.NoError(t, err)
	require.Equal(t, 2, removed, "the purge reports how many snapshots it removed")
	removed, err = purgeSnapshots(context.Background(), nil)
	require.NoError(t, err)
	require.Zero(t, removed)
}
