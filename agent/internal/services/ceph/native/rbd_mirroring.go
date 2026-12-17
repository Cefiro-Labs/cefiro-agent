package native

import (
	"context"
	"slices"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// The librbd reads of the ceph_mirroring collection (docs/specs/mirroring.md,
// criteria 2, 4 and 6). It is thin on purpose: the glue that bounds, parses
// and cuts is CGO-free (agent/internal/services/ceph/rbd_mirroring.go).
//
// Criterion 6: a peer is read with rbd.ListMirrorPeerSite only, which returns
// its UUID, direction, site name, mirror UUID and client name. The call that
// returns a peer's attributes (the key and the monitor hosts librbd keeps per
// peer, rbd.GetAttributesMirrorPeerSite) is never made, and no such call may be
// added to this file.

var _ cephcontract.RBDMirrorReader = (*cephRadosClient)(nil)

// RBDMirrorNamespace reads one namespace's mirroring state in one bounded
// native call.
func (c *cephRadosClient) RBDMirrorNamespace(ctx context.Context, poolName, namespace string, maxImages int) (cephcontract.RBDMirrorNamespace, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) (cephcontract.RBDMirrorNamespace, error) {
		return c.native.rbdMirrorNamespace(ctx, conn, poolName, namespace, maxImages)
	})
}

func (ops *nativeCephOps) rbdMirrorNamespace(ctx context.Context, conn *rados.Conn, poolName, namespace string, maxImages int) (cephcontract.RBDMirrorNamespace, error) {
	return withPoolNamespace(ctx, ops, conn, poolName, namespace, func(ctx context.Context, ioctx *rados.IOContext) (cephcontract.RBDMirrorNamespace, error) {
		var out cephcontract.RBDMirrorNamespace
		mode, err := rbd.GetMirrorMode(ioctx)
		if err != nil {
			return out, err
		}
		out.Mode = mode.String()
		if mode == rbd.MirrorModeDisabled {
			return out, nil
		}
		if err := readMirrorSite(conn, ioctx, &out); err != nil {
			return out, err
		}
		if out.States, err = mirrorStateCounts(ioctx); err != nil {
			return out, err
		}
		mirrored, err := readMirrorImages(ctx, ioctx, maxImages, &out)
		if err != nil {
			return out, err
		}
		names, err := ops.getImageNames(ioctx)
		if err != nil {
			return out, err
		}
		out.Unmirrored = unmirroredNames(names, mirrored)
		return out, nil
	})
}

// readMirrorSite reads the local site name, the mirror UUID and the peers,
// never a peer's attributes (criterion 6).
func readMirrorSite(conn *rados.Conn, ioctx *rados.IOContext, out *cephcontract.RBDMirrorNamespace) error {
	var err error
	if out.SiteName, err = rbd.GetMirrorSiteName(conn); err != nil {
		return err
	}
	if out.MirrorUUID, err = poolMirrorUUID(ioctx); err != nil {
		return err
	}
	sites, err := rbd.ListMirrorPeerSite(ioctx)
	if err != nil {
		return err
	}
	for _, p := range sites {
		out.Peers = append(out.Peers, cephcontract.RBDMirrorPeer{
			UUID: p.UUID, SiteName: p.SiteName, MirrorUUID: p.MirrorUUID,
			Direction: peerDirection(p.Direction), ClientName: p.ClientName,
		})
	}
	return nil
}

// mirrorStateCounts is Ceph's count of mirrored images per state.
func mirrorStateCounts(ioctx *rados.IOContext) (map[string]int, error) {
	summary, err := rbd.MirrorImageStatusSummary(ioctx)
	if err != nil {
		return nil, err
	}
	states := make(map[string]int, len(summary))
	for state, n := range summary {
		states[state.String()] = int(n)
	}
	return states, nil
}

// mirrorImageFacts is what the image info list alone says of a mirrored
// image: its mode and whether it is the primary.
type mirrorImageFacts struct {
	mode    rbd.ImageMirrorMode
	primary bool
}

// mirrorImageModes maps each mirrored image's ID to its mirror mode and its
// primary flag. The flag comes from here and never from the global status
// list, whose embedded info always says false: librbd fills it without the
// extra call the promotion state needs (api/Mirror.cc, image_global_status_list),
// while the info list reads it for every image.
func mirrorImageModes(ctx context.Context, ioctx *rados.IOContext) (map[string]mirrorImageFacts, error) {
	modes := map[string]mirrorImageFacts{}
	infos := rbd.NewMirrorImageInfoIter(ioctx, nil)
	for {
		if err := ctx.Err(); err != nil {
			return modes, err
		}
		item, err := infos.Next()
		if err != nil {
			return modes, err
		}
		if item == nil {
			return modes, nil
		}
		modes[item.ID] = mirrorImageFacts{mode: item.Mode, primary: item.Info.Primary}
	}
}

// readMirrorImages counts every image with a mirror status into out, keeps
// the first maxImages of them as rows, and returns the names of all it saw.
func readMirrorImages(ctx context.Context, ioctx *rados.IOContext, maxImages int, out *cephcontract.RBDMirrorNamespace) (map[string]struct{}, error) {
	modes, err := mirrorImageModes(ctx, ioctx)
	if err != nil {
		return nil, err
	}
	mirrored := map[string]struct{}{}
	statuses := rbd.NewMirrorImageGlobalStatusIter(ioctx)
	for {
		if err := ctx.Err(); err != nil {
			return mirrored, err
		}
		item, err := statuses.Next()
		if err != nil {
			return mirrored, err
		}
		if item == nil {
			return mirrored, nil
		}
		mirrored[item.Status.Name] = struct{}{}
		out.MirroredImages++
		addMirrorRow(out, maxImages, item, modes)
	}
}

// addMirrorRow keeps the image as a row while the namespace has room. An image
// the first listing did not see (enabled between the two non-atomic reads) has
// no mode or primary flag yet: a zero value would publish it as a non-primary
// journal image, so it stays uncounted as a row and the namespace reads as
// truncated until the next observation.
func addMirrorRow(out *cephcontract.RBDMirrorNamespace, maxImages int, item *rbd.GlobalMirrorImageIDAndStatus, modes map[string]mirrorImageFacts) {
	facts, ok := modes[item.ID]
	if !ok || len(out.Images) >= maxImages {
		return
	}
	out.Images = append(out.Images, mirrorImageRow(item, facts))
}

// unmirroredNames are the images without a mirror status, sorted.
func unmirroredNames(images []string, mirrored map[string]struct{}) []string {
	out := []string{}
	for _, name := range images {
		if _, ok := mirrored[name]; !ok {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

func mirrorImageRow(item *rbd.GlobalMirrorImageIDAndStatus, facts mirrorImageFacts) cephcontract.RBDMirrorImage {
	st := item.Status
	row := cephcontract.RBDMirrorImage{
		Name:     st.Name,
		GlobalID: st.Info.GlobalID,
		Mode:     facts.mode.String(),
		Primary:  facts.primary,
		State:    imageState(st.Info.State),
	}
	for _, s := range st.SiteStatuses {
		row.Sites = append(row.Sites, cephcontract.RBDMirrorSite{
			MirrorUUID: s.MirrorUUID, State: s.State.String(), Up: s.Up,
			Description: s.Description, LastUpdate: s.LastUpdate,
		})
	}
	return row
}

func imageState(s rbd.MirrorImageState) string {
	switch s {
	case rbd.MirrorImageDisabling:
		return "disabling"
	case rbd.MirrorImageEnabled:
		return "enabled"
	case rbd.MirrorImageDisabled:
		return "disabled"
	default:
		return "enabling"
	}
}

func peerDirection(d rbd.MirrorPeerDirection) string {
	switch d {
	case rbd.MirrorPeerDirectionRx:
		return "rx-only"
	case rbd.MirrorPeerDirectionTx:
		return "tx-only"
	default:
		return "rx-tx"
	}
}
