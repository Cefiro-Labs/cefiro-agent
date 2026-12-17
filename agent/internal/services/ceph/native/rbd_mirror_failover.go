// The read-only librbd calls of mirroring failover
// (docs/specs/mirroring-failover.md, criteria 20 to 22): an image's mirror
// info, mode, global status and newest mirror snapshot, its pool's mirror
// UUID, and its watchers. Thin on purpose; the logic is in
// agent/internal/failover. Nothing here writes to Ceph.

package native

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

var _ cephcontract.MirrorFailoverClient = (*cephRadosClient)(nil)

// RBDImageMirrorInfo reads one image's mirror info and global status and, for
// a mirrored image that is not primary, its newest mirror snapshot. An image
// that does not exist answers Exists false.
func (c *cephRadosClient) RBDImageMirrorInfo(ctx context.Context, poolName, namespace, image string) (cephcontract.MirrorImageInfo, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) (cephcontract.MirrorImageInfo, error) {
		return withPoolNamespace(ctx, c.native, conn, poolName, namespace, func(ctx context.Context, ioctx *rados.IOContext) (cephcontract.MirrorImageInfo, error) {
			return readImageMirrorInfo(ctx, c.native, ioctx, image)
		})
	})
}

// readImageMirrorInfo joins the image's mirror state with its newest mirror
// snapshot. The snapshot is read only for an image that is mirrored and not
// primary: a demoted image, whose own demotion it names, or a copy, whose
// received demotion it proves. A snapshot read that fails does not fail the
// image's: the reason is carried, and the caller takes a failed read as no
// proof (it never falls back on the status for it).
func readImageMirrorInfo(ctx context.Context, ops *nativeCephOps, ioctx *rados.IOContext, image string) (cephcontract.MirrorImageInfo, error) {
	out, err := ops.readMirrorImage(ctx, ioctx, image)
	if err != nil || !out.Exists || !out.Mirrored || out.Primary {
		return out, err
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	snap, err := ops.newestMirrorSnapshot(ctx, ioctx, image)
	if err != nil {
		out.MirrorSnapshotError = err.Error()
		return out, nil
	}
	out.NewestMirrorSnapshot = snap
	return out, nil
}

// defaultRbdReadMirrorImage opens an image read-only and reads its mirror info
// and global status. It is one seam, as defaultRbdReadImageInfo is, so a unit
// test fakes a whole image.
func defaultRbdReadMirrorImage(ctx context.Context, ioctx *rados.IOContext, image string) (cephcontract.MirrorImageInfo, error) {
	if err := ctx.Err(); err != nil {
		return cephcontract.MirrorImageInfo{}, err
	}
	img, err := rbd.OpenImageReadOnly(ioctx, image, rbd.NoSnapshot)
	if errors.Is(err, rbd.ErrNotFound) {
		return cephcontract.MirrorImageInfo{}, nil
	}
	if err != nil {
		return cephcontract.MirrorImageInfo{}, err
	}
	defer func() { _ = img.Close() }()
	out := cephcontract.MirrorImageInfo{Exists: true}
	info, err := img.GetMirrorImageInfo()
	if err != nil {
		return out, err
	}
	out.Mirrored = info.State == rbd.MirrorImageEnabled
	out.Primary = info.Primary
	out.GlobalID = info.GlobalID
	if !out.Mirrored {
		return out, nil
	}
	// The mode decides what proves a received demotion and the pool's mirror
	// UUID names this side's own: a read without either fails as a whole.
	mode, err := img.GetImageMirrorMode()
	if err != nil {
		return out, err
	}
	if out.Mode, err = mirrorModeName(mode); err != nil {
		return out, err
	}
	if out.MirrorUUID, err = poolMirrorUUID(ioctx); err != nil {
		return out, err
	}
	status, err := img.GetGlobalMirrorStatus()
	if errors.Is(err, rbd.ErrNotFound) {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	for _, s := range status.SiteStatuses {
		state := siteState(s)
		if s.MirrorUUID == "" {
			out.LocalState, out.LocalDescription = state, s.Description
			if s.LastUpdate > 0 {
				out.LastUpdate = time.Unix(s.LastUpdate, 0).UTC()
			}
			continue
		}
		out.Peers = append(out.Peers, cephcontract.MirrorPeerStatus{MirrorUUID: s.MirrorUUID, State: state, Description: s.Description})
	}
	return out, nil
}

// mirrorModeName is an image's mirroring mode in the contract's words. A mode
// this build does not know is an error: the caller must not take the image
// for one of the two it knows how to prove a demotion for.
func mirrorModeName(mode rbd.ImageMirrorMode) (string, error) {
	switch mode {
	case rbd.ImageMirrorModeSnapshot:
		return cephcontract.MirrorModeSnapshot, nil
	case rbd.ImageMirrorModeJournal:
		return cephcontract.MirrorModeJournal, nil
	}
	return "", fmt.Errorf("rbd: unknown image mirror mode %d", int64(mode))
}

// siteState prints a site's status as rbd mirror image status does:
// up+replaying, up+stopped, down+unknown.
func siteState(s rbd.SiteMirrorImageStatus) string {
	if s.Up {
		return "up+" + s.State.String()
	}
	return "down+" + s.State.String()
}

// RBDImageWatchers lists the clients that have the image open; an image that
// does not exist has none.
func (c *cephRadosClient) RBDImageWatchers(ctx context.Context, poolName, namespace, image string) ([]cephcontract.ImageWatcher, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) ([]cephcontract.ImageWatcher, error) {
		return withPoolNamespace(ctx, c.native, conn, poolName, namespace, func(_ context.Context, ioctx *rados.IOContext) ([]cephcontract.ImageWatcher, error) {
			img, err := rbd.OpenImageReadOnly(ioctx, image, rbd.NoSnapshot)
			if errors.Is(err, rbd.ErrNotFound) {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			defer func() { _ = img.Close() }()
			watchers, err := img.ListWatchers()
			if err != nil {
				return nil, err
			}
			out := make([]cephcontract.ImageWatcher, 0, len(watchers))
			for _, w := range watchers {
				out = append(out, cephcontract.ImageWatcher{Addr: w.Addr, ID: w.Id, Cookie: w.Cookie})
			}
			return out, nil
		})
	})
}

var _ cephcontract.MonTellClient = (*cephRadosClient)(nil)

// MonTell sends a JSON command to one monitor by name, as `ceph tell mon.<name>`
// does, under the same timeout and drain guard as MonCommand. The agent uses it
// for the monitor's session list only.
func (c *cephRadosClient) MonTell(ctx context.Context, mon string, args []byte) ([]byte, string, error) {
	return c.runCmd(ctx, func(conn *rados.Conn) ([]byte, string, error) {
		return c.native.monCommandTarget(conn, mon, [][]byte{args})
	})
}
