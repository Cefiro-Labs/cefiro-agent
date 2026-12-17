package failover

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// imageRef names one RBD image.
type imageRef struct{ pool, namespace, image string }

// volumeImage is the image a PersistentVolume's volume attributes name, and
// whether it names one.
func volumeImage(pv *corev1.PersistentVolume) (imageRef, bool) {
	if pv == nil || pv.Spec.CSI == nil {
		return imageRef{}, false
	}
	a := pv.Spec.CSI.VolumeAttributes
	ref := imageRef{pool: a["pool"], namespace: a["radosNamespace"], image: a["imageName"]}
	return ref, ref.pool != "" && ref.image != ""
}

// boundVolume reads a claim live and, when it is bound, its PersistentVolume.
// Both are nil when the claim does not exist.
func (r *run) boundVolume(ctx context.Context, claimName string) (*corev1.PersistentVolumeClaim, *corev1.PersistentVolume, error) {
	pvc, err := r.kube.CoreV1().PersistentVolumeClaims(r.ns).Get(ctx, claimName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if pvc.Spec.VolumeName == "" {
		return pvc, nil, nil
	}
	pv, err := r.kube.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return pvc, nil, nil
	}
	return pvc, pv, err
}

// localImage is the image of a claim on this side: the request's record when it
// carries one, else the claim's PersistentVolume, read live. ok is false when
// neither names an image.
func (r *run) localImage(ctx context.Context, c wire.ClaimInput) (ref imageRef, ok bool, err error) {
	if c.Recovery != nil {
		return imageRef{pool: c.Recovery.Pool, namespace: c.Recovery.RadosNamespace, image: c.Recovery.Image}, true, nil
	}
	_, pv, err := r.boundVolume(ctx, c.Name)
	if err != nil {
		return imageRef{}, false, err
	}
	ref, ok = volumeImage(pv)
	return ref, ok, nil
}

// isDaemon says a watcher is a client of Ceph's own, the rbd-mirror daemon of
// this cluster or of its peer, or the manager: its global id or its full
// address, with the port and the nonce of its process, is one the cluster names
// for a daemon. The host alone never tells: on a host-network cluster a node's
// daemons and its kernel mappings share one IP.
func isDaemon(w cephcontract.ImageWatcher, daemons []cephcontract.DaemonClient) bool {
	key := cephcontract.AddrKey(w.Addr)
	for _, d := range daemons {
		if d.GlobalID != 0 && d.GlobalID == w.ID {
			return true
		}
		for _, addr := range d.Addrs {
			if cephcontract.AddrKey(addr) == key {
				return true
			}
		}
	}
	return false
}

// hostOf is the IP of a watcher address as librbd prints it, "10.1.2.3:0/123"
// or "[fd00::1]:0/123".
func hostOf(addr string) string {
	if i := strings.Index(addr, "/"); i >= 0 {
		addr = addr[:i]
	}
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return strings.Trim(addr, "[]")
}

func terminated(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

// listConsumers is the Pods of the namespace that mount a claim of the request
// and are not terminated, and the clients that have a claim's image open
// except Ceph's own rbd-mirror daemons and manager, told by what Ceph says
// they are (criterion 20), read live. The list is whole: the fence is planned
// from it, so only the consumers answer is bounded.
func (r *run) listConsumers(ctx context.Context) ([]wire.Consumer, *problem) {
	claims := map[string]bool{}
	for _, c := range r.in.Claims {
		claims[c.Name] = true
	}
	pods, err := r.kube.CoreV1().Pods(r.ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, kubeProblem(err)
	}
	var out []wire.Consumer
	for i := range pods.Items {
		p := &pods.Items[i]
		if terminated(p) {
			continue
		}
		seen := map[string]bool{}
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim == nil || !claims[v.PersistentVolumeClaim.ClaimName] || seen[v.PersistentVolumeClaim.ClaimName] {
				continue
			}
			seen[v.PersistentVolumeClaim.ClaimName] = true
			out = append(out, wire.Consumer{Claim: v.PersistentVolumeClaim.ClaimName, Kind: wire.ConsumerPod, Name: p.Name, Node: p.Spec.NodeName})
		}
	}
	daemons, err := r.sess.Daemons(ctx)
	if err != nil {
		return nil, refusal(wire.CodeCephFailure, "Cannot tell Ceph's own clients from consumers: "+truncate(err.Error(), reasonLimit))
	}
	for _, c := range r.in.Claims {
		pvc, pv, err := r.boundVolume(ctx, c.Name)
		if err != nil {
			return nil, kubeProblem(err)
		}
		// A claim that carries the UID the API saw must still be that claim: one that was replaced since the plan
		// leaves the clients of its original image unread, so the read stops instead of passing it over.
		if c.ClaimUID != "" {
			if pvc == nil || string(pvc.UID) != c.ClaimUID {
				return nil, refusal(wire.CodeUIDMismatch, "claim "+c.Name+" is not the one the request names")
			}
		}
		ref, ok := volumeImage(pv)
		if c.Recovery != nil {
			ref, ok = imageRef{pool: c.Recovery.Pool, namespace: c.Recovery.RadosNamespace, image: c.Recovery.Image}, true
		}
		if !ok {
			if c.ClaimUID != "" {
				return nil, refusal(wire.CodeClaimConflict, "the image of claim "+c.Name+" cannot be told: its clients are not read")
			}
			continue
		}
		watchers, err := r.sess.Watchers(ctx, ref.pool, ref.namespace, ref.image)
		if err != nil {
			return nil, refusal(wire.CodeCephFailure, "Cannot list the watchers of "+c.Name+": "+truncate(err.Error(), reasonLimit))
		}
		for _, w := range watchers {
			if isDaemon(w, daemons) {
				continue
			}
			out = append(out, wire.Consumer{Claim: c.Name, Kind: wire.ConsumerClient, Name: hostOf(w.Addr), Address: w.Addr})
		}
	}
	return out, nil
}

// consumers answers the consumers action.
func (r *run) consumers(ctx context.Context) *v1.MirrorFailoverResponse {
	cons, p := r.listConsumers(ctx)
	if p != nil {
		return r.refuseProblem(p, nil)
	}
	if len(cons) > wire.MaxConsumers {
		cons = cons[:wire.MaxConsumers]
	}
	return r.ok(wire.Result{Consumers: cons})
}

// demotionReceived says an image is non-primary here and the demotion of its
// peer has reached it (docs/specs/mirroring-failover.md, criterion 22). It is
// the one proof, for the promote guard and for the image_state the run's wait
// reads; this is the one place to change.
//
// In snapshot mode the proof is the image's newest mirror snapshot and the
// demotion the request names (the peer's pool mirror UUID and the ID of its
// demotion snapshot, read by the peer's own agent): a non-primary snapshot in
// state demoted, fully copied, that is the copy of the named one. Ceph keeps
// it for as long as it is true, whatever the status says by then. Anything
// else proves nothing, whatever the status says: a newest mirror snapshot of
// another kind or still being copied, the copy of another demotion (an
// earlier one the peer has since overtaken, or a third site's), a request
// that names none, a snapshot read that failed, an image with none yet.
//
// In journal mode an image has no mirror snapshot, and the status is the
// proof: up+unknown or up+stopped with a description that says the remote
// image was demoted, which rbd-mirror shows for seconds only, and no peer
// status that says its image is primary. "remote image is not primary" is
// never accepted: rbd-mirror writes it for its own demoted image and for a
// demotion whose copy was cut short too. A mode the read does not name proves
// nothing.
func demotionReceived(info cephcontract.MirrorImageInfo, named *wire.DemotionRef) bool {
	if !info.Exists || !info.Mirrored || info.Primary {
		return false
	}
	switch info.Mode {
	case cephcontract.MirrorModeSnapshot:
		return mirrorSnapshotState(info.NewestMirrorSnapshot).CopyOf(named)
	case cephcontract.MirrorModeJournal:
		if info.NewestMirrorSnapshot != nil || info.MirrorSnapshotError != "" || peerPrimary(info) {
			return false
		}
		switch info.LocalState {
		case "up+unknown", "up+stopped":
			return strings.Contains(strings.ToLower(info.LocalDescription), "demoted")
		}
	}
	return false
}

// mirrorSnapshotState is a mirror snapshot as the wire carries it. Only a
// non-primary snapshot names the pool and the snapshot it copies: librbd
// fills a primary one's with no pool and a placeholder ID.
func mirrorSnapshotState(s *cephcontract.MirrorSnapshot) *wire.MirrorSnapshotState {
	if s == nil {
		return nil
	}
	out := &wire.MirrorSnapshotState{ID: s.ID, State: s.State, Complete: s.Complete}
	if s.State == cephcontract.MirrorSnapshotNonPrimary || s.State == cephcontract.MirrorSnapshotNonPrimaryDemoted {
		out.PrimaryMirrorUUID, out.PrimarySnapID = s.PrimaryMirrorUUID, s.PrimarySnapID
	}
	return out
}

// demotionShown says, for the refusal of a promote and the wait's message,
// what the read showed of an image demotionReceived did not accept.
func demotionShown(info cephcontract.MirrorImageInfo, named *wire.DemotionRef) string {
	switch {
	case !info.Exists:
		return "the image does not exist here"
	case !info.Mirrored:
		return "the image is not mirrored"
	case info.Primary:
		return "the image is primary here"
	case info.MirrorSnapshotError != "":
		return "its mirror snapshots could not be read (" + truncate(info.MirrorSnapshotError, reasonLimit/2) + ")"
	}
	snap := info.NewestMirrorSnapshot
	switch info.Mode {
	case cephcontract.MirrorModeSnapshot:
		if snap == nil {
			return "it has no mirror snapshot yet"
		}
		return "its newest mirror snapshot is " + snapshotShown(*snap, named)
	case cephcontract.MirrorModeJournal:
		if snap != nil {
			return "it is mirrored in journal mode and has a mirror snapshot"
		}
		if peerPrimary(info) {
			return "the peer's status says its image is primary"
		}
		return statusShown(info)
	}
	return "its mirroring mode is not known"
}

// statusShown words the status of a journal-mode image that does not say the
// remote image was demoted.
func statusShown(info cephcontract.MirrorImageInfo) string {
	if info.LocalState == "" {
		return "it has no status"
	}
	if info.LocalDescription == "" {
		return "its status is " + info.LocalState
	}
	return "its status is " + info.LocalState + ", " + truncate(info.LocalDescription, reasonLimit/4)
}

// snapshotShown words a newest mirror snapshot that is not the copy of the
// named demotion.
func snapshotShown(snap cephcontract.MirrorSnapshot, named *wire.DemotionRef) string {
	switch snap.State {
	case cephcontract.MirrorSnapshotNonPrimaryDemoted:
		switch {
		case !snap.Complete:
			return "the peer's demotion, not fully copied yet"
		case named == nil || !named.Valid():
			return "a copied demotion, and the request names no demotion of the peer to tell it by (the API, or the peer's agent, is older than this check)"
		}
		return fmt.Sprintf("the copy of another demotion than the one named (snapshot %d of pool mirror %s, not snapshot %d of %s)",
			snap.PrimarySnapID, truncate(snap.PrimaryMirrorUUID, 64), named.SnapID, truncate(named.MirrorUUID, 64))
	case cephcontract.MirrorSnapshotNonPrimary:
		return "non-primary and not demoted"
	case cephcontract.MirrorSnapshotPrimaryDemoted:
		return "this side's own demotion"
	case cephcontract.MirrorSnapshotPrimary:
		return "a primary one"
	}
	return "in a state this agent does not know"
}

// peerPrimary says the status of another site shows its image primary: the
// primary side's rbd-mirror reports "local image is primary". The lab trial
// confirms the description; this is the one place to change.
func peerPrimary(info cephcontract.MirrorImageInfo) bool {
	for _, p := range info.Peers {
		if strings.Contains(strings.ToLower(p.Description), "local image is primary") {
			return true
		}
	}
	return false
}

// imageState answers the image_state action: each claim's image, read live.
func (r *run) imageState(ctx context.Context) *v1.MirrorFailoverResponse {
	var images []wire.ImageState
	for _, c := range r.in.Claims {
		ref, ok, err := r.localImage(ctx, c)
		if err != nil {
			return r.refuseProblem(kubeProblem(err), nil)
		}
		if !ok {
			return r.refuse(wire.CodeInvalidRequest, "claim "+c.Name+" has no recovery record and no volume that names an image")
		}
		info, err := r.sess.ImageInfo(ctx, ref.pool, ref.namespace, ref.image)
		if err != nil {
			return r.refuse(wire.CodeCephFailure, "Cannot read the image of "+c.Name+": "+truncate(err.Error(), reasonLimit))
		}
		st := wire.ImageState{Claim: c.Name, Pool: ref.pool, RadosNamespace: ref.namespace, Image: ref.image, Exists: info.Exists,
			Mirrored: info.Mirrored, Primary: info.Primary, GlobalID: info.GlobalID, LocalState: info.LocalState,
			LocalDescription: info.LocalDescription, DemotionReceived: demotionReceived(info, c.Demotion),
			MirrorMode: info.Mode, MirrorUUID: info.MirrorUUID, MirrorSnapshot: mirrorSnapshotState(info.NewestMirrorSnapshot)}
		if !st.DemotionReceived && info.Exists && info.Mirrored && !info.Primary {
			st.DemotionDetail = demotionShown(info, c.Demotion)
		}
		if !info.LastUpdate.IsZero() {
			t := info.LastUpdate
			st.LastUpdate = &t
		}
		images = append(images, st)
	}
	slices.SortStableFunc(images, func(a, b wire.ImageState) int { return strings.Compare(a.Claim, b.Claim) })
	return r.ok(wire.Result{Images: images})
}
