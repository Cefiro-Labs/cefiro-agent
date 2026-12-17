package failover

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

const (
	hereFSID  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	peerFSID  = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	otherFSID = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	group     = "aaaaaaaa-bbbbbbbb"
	appNS     = "app"
	cephNS    = "rook-ceph"
	agentNS   = "cefiro-storage-agent"
	clusterID = "cluster-uid-1"
	runID     = "4f6c2d7e-8a31-4d0b-9c55-0a7d3a1e2b10"
	driver    = "rook-ceph.rbd.csi.ceph.com"
	uuid1     = "11111111-2222-4333-8444-555555555555"
)

// fakeSession is one Ceph connection: images by "pool/namespace/image".
type fakeSession struct {
	fsid     string
	images   map[string]cephcontract.MirrorImageInfo
	watchers map[string][]cephcontract.ImageWatcher
	// daemons are the clients Ceph names as its own; daemonsErr fails the read.
	daemons    []cephcontract.DaemonClient
	daemonsErr error
	infoErr    error
	closed     atomic.Int32
}

func imageKey(pool, ns, image string) string { return pool + "/" + ns + "/" + image }

func (s *fakeSession) FSID(context.Context) (string, error) { return s.fsid, nil }
func (s *fakeSession) ImageInfo(_ context.Context, pool, ns, image string) (cephcontract.MirrorImageInfo, error) {
	return s.images[imageKey(pool, ns, image)], s.infoErr
}
func (s *fakeSession) Watchers(_ context.Context, pool, ns, image string) ([]cephcontract.ImageWatcher, error) {
	return s.watchers[imageKey(pool, ns, image)], nil
}
func (s *fakeSession) Daemons(context.Context) ([]cephcontract.DaemonClient, error) {
	return s.daemons, s.daemonsErr
}
func (s *fakeSession) Close(context.Context) error { s.closed.Add(1); return nil }

type fakeCeph struct {
	session *fakeSession
	err     error
	opened  atomic.Int32
}

func (f *fakeCeph) OpenMirrorFailover(context.Context, string) (cephcontract.MirrorFailoverSession, error) {
	f.opened.Add(1)
	return f.session, f.err
}

type harness struct {
	t       *testing.T
	kube    *kubefake.Clientset
	dyn     *dynamicfake.FakeDynamicClient
	session *fakeSession
	ceph    *fakeCeph
	exec    *Executor
}

var listKinds = map[schema.GroupVersionResource]string{
	replicationGVR:      "VolumeReplicationList",
	replicationClassGVR: "VolumeReplicationClassList",
	fenceGVR:            "NetworkFenceList",
	fenceClassGVR:       "NetworkFenceClassList",
	mappingGVR:          "ClientProfileMappingList",
	cephClusterGVR:      "CephClusterList",
}

func cluster() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ceph.rook.io/v1", "kind": "CephCluster",
		"metadata": map[string]any{"name": "rook-ceph", "namespace": cephNS, "uid": clusterID},
		"spec":     map[string]any{},
	}}
}

// newHarness builds an executor over fakes holding typed and dynamic objects;
// the CephCluster is always there.
func newHarness(t *testing.T, typed []runtime.Object, dynamicObjs ...runtime.Object) *harness {
	t.Helper()
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, append([]runtime.Object{cluster()}, dynamicObjs...)...)
	kube := kubefake.NewSimpleClientset(typed...)
	session := &fakeSession{fsid: hereFSID, images: map[string]cephcontract.MirrorImageInfo{}, watchers: map[string][]cephcontract.ImageWatcher{}}
	ceph := &fakeCeph{session: session}
	return &harness{t: t, kube: kube, dyn: dyn, session: session, ceph: ceph,
		exec: New(kube, dyn, ceph, Config{AgentNamespace: agentNS, AgentPodName: "agent-0"})}
}

// request is a request of this side with the common fields filled.
func request(action string, in wire.Input) *v1.MirrorFailoverRequest {
	in.Protocol = wire.Protocol
	data, _ := json.Marshal(in)
	return &v1.MirrorFailoverRequest{Action: action, Namespace: appNS, CephNamespace: cephNS, ClusterName: "rook-ceph", ClusterUid: clusterID,
		ExpectedFsid: hereFSID, PeerFsid: peerFSID, Group: group, RunId: runID, JsonInput: string(data)}
}

func (h *harness) do(req *v1.MirrorFailoverRequest) (*v1.MirrorFailoverResponse, wire.Result) {
	h.t.Helper()
	resp := h.exec.Execute(context.Background(), req)
	var res wire.Result
	require.NoError(h.t, json.Unmarshal([]byte(resp.GetJsonOutput()), &res))
	return resp, res
}

// writes are the actions of both fake clients that change something.
func (h *harness) writes() []string {
	var out []string
	for _, actions := range [][]ktesting.Action{h.kube.Actions(), h.dyn.Actions()} {
		for _, a := range actions {
			switch a.GetVerb() {
			case "create", "update", "patch", "delete":
				out = append(out, a.GetVerb()+" "+a.GetResource().Resource)
			}
		}
	}
	return out
}

func (h *harness) requireRefused(resp *v1.MirrorFailoverResponse, res wire.Result, code string) {
	h.t.Helper()
	require.True(h.t, resp.GetNotStarted(), "a refusal sets not_started: %s", resp.GetError())
	require.Equal(h.t, code, res.Code, res.Message)
	require.Empty(h.t, h.writes(), "a refusal writes nothing")
}

func (h *harness) requireOK(resp *v1.MirrorFailoverResponse, res wire.Result) {
	h.t.Helper()
	require.False(h.t, resp.GetNotStarted(), resp.GetError())
	require.Empty(h.t, resp.GetError())
	require.Empty(h.t, res.Code)
}

func (h *harness) dynamicGet(gvr schema.GroupVersionResource, ns, name string) *unstructured.Unstructured {
	h.t.Helper()
	obj, err := h.dyn.Resource(gvr).Namespace(ns).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(h.t, err)
	return obj
}

func imageName(uuid string) string { return "csi-vol-" + uuid }

func handle(uuid string) string { return "0001-0009-rook-ceph-0000000000000001-" + uuid }

// rbdVolume is a bound RBD PersistentVolume of claim, uuid names its image.
func rbdVolume(pvName, claim, uuid string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName, UID: types.UID("pv-uid-" + claim)},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName:              "rbd",
			ClaimRef:                      &corev1.ObjectReference{Namespace: appNS, Name: claim},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: driver, VolumeHandle: handle(uuid), FSType: "ext4",
				VolumeAttributes: map[string]string{"pool": "replicapool", "imageName": imageName(uuid), "clusterID": "rook-ceph"},
			}},
		},
	}
}

func boundClaim(name, pvName string) *corev1.PersistentVolumeClaim {
	class := "rbd"
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: appNS, UID: types.UID("claim-uid-" + name)},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName, StorageClassName: &class},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
}

func rbdClass() *storagev1.StorageClass {
	return &storagev1.StorageClass{
		ObjectMeta: metav1.ObjectMeta{Name: "rbd"}, Provisioner: driver,
		Parameters: map[string]string{
			"clusterID": "rook-ceph",
			"csi.storage.k8s.io/provisioner-secret-name":            "rook-csi-rbd-provisioner",
			"csi.storage.k8s.io/provisioner-secret-namespace":       cephNS,
			"csi.storage.k8s.io/node-stage-secret-name":             "rook-csi-rbd-node",
			"csi.storage.k8s.io/node-stage-secret-namespace":        cephNS,
			"csi.storage.k8s.io/controller-expand-secret-name":      "${pvc.name}-expand",
			"csi.storage.k8s.io/controller-expand-secret-namespace": cephNS,
		},
	}
}

func csiDriver() *storagev1.CSIDriver {
	return &storagev1.CSIDriver{ObjectMeta: metav1.ObjectMeta{Name: driver}}
}

func pod(name, ns, node string, claims ...string) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Spec: corev1.PodSpec{NodeName: node}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	for _, c := range claims {
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: c, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: c}}})
	}
	return p
}

func node(name, ip string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: ip}}}}
}

func recordFor(claim, uuid string) *wire.RecoveryRecord {
	return &wire.RecoveryRecord{Protocol: wire.Protocol, PersistentVolume: "pvc-" + claim, Driver: driver, VolumeHandle: handle(uuid),
		VolumeAttributes: map[string]string{"pool": "replicapool", "imageName": imageName(uuid), "clusterID": "rook-ceph"},
		FSType:           "ext4", AccessModes: []string{"ReadWriteOnce"}, Capacity: "1Gi", StorageClass: "rbd",
		Pool: "replicapool", Image: imageName(uuid), ClusterID: "rook-ceph"}
}

// replication is a VolumeReplication in the state a protect left it, with Cefiro's labels.
func replication(claim, state string, labelled bool) *unstructured.Unstructured {
	return replicationOf(claim, state, labelled, wire.LegacyClassName("1h"))
}

// replicationOf is replication with the replication class it names.
func replicationOf(claim, state string, labelled bool, class string) *unstructured.Unstructured {
	rec, _ := recordFor(claim, uuid1).Encode()
	obj := replicationObject(appNS, claim, group, class, state, rec)
	obj.SetUID(types.UID("repl-uid-" + claim))
	obj.SetResourceVersion("7")
	if !labelled {
		obj.SetLabels(nil)
	}
	return obj
}

// mirrored is a journal-mode image by its status: the mode in which the status
// is the proof of a received demotion (criterion 22). withSnapshot and
// snapshotMode make it a snapshot-mode one.
func mirrored(primary bool, state, desc string) cephcontract.MirrorImageInfo {
	return cephcontract.MirrorImageInfo{Exists: true, Mirrored: true, Primary: primary, GlobalID: "g1", LocalState: state, LocalDescription: desc,
		Mode: cephcontract.MirrorModeJournal, MirrorUUID: ownMirrorUUID}
}

// The pools' mirror UUIDs and the snapshot of the peer's demotion in the
// fixtures: named() is that demotion as a request names it.
const (
	ownMirrorUUID  = "0a0a0a0a-1111-4111-8111-111111111111"
	peerMirrorUUID = "08a5236c-2222-4222-8222-222222222222"
	peerDemotionID = uint64(41)
)

func named() *wire.DemotionRef {
	return &wire.DemotionRef{MirrorUUID: peerMirrorUUID, SnapID: peerDemotionID}
}

// snapshotMode is the image mirrored in snapshot mode, with no mirror snapshot
// read.
func snapshotMode(info cephcontract.MirrorImageInfo) cephcontract.MirrorImageInfo {
	info.Mode = cephcontract.MirrorModeSnapshot
	return info
}

// withSnapshot is the snapshot-mode image with its newest mirror snapshot
// read: its state and whether it is fully copied. A non-primary one is the
// copy of the peer's demotion snapshot, the one named() names.
func withSnapshot(info cephcontract.MirrorImageInfo, state string, complete bool) cephcontract.MirrorImageInfo {
	info = snapshotMode(info)
	snap := &cephcontract.MirrorSnapshot{ID: 42, State: state, Complete: complete}
	switch state {
	case cephcontract.MirrorSnapshotNonPrimary, cephcontract.MirrorSnapshotNonPrimaryDemoted:
		snap.PrimaryMirrorUUID, snap.PrimarySnapID = peerMirrorUUID, peerDemotionID
	default:
		// librbd's placeholder on a primary snapshot (CEPH_NOSNAP), no pool.
		snap.PrimarySnapID = ^uint64(1)
	}
	info.NewestMirrorSnapshot = snap
	return info
}

// copyOf is the image whose newest mirror snapshot is the copied demotion of
// another snapshot or another pool than named() names.
func copyOf(info cephcontract.MirrorImageInfo, mirrorUUID string, snapID uint64) cephcontract.MirrorImageInfo {
	info = withSnapshot(info, cephcontract.MirrorSnapshotNonPrimaryDemoted, true)
	info.NewestMirrorSnapshot.PrimaryMirrorUUID, info.NewestMirrorSnapshot.PrimarySnapID = mirrorUUID, snapID
	return info
}

// demotedCopy is a standby image long after the peer's demotion, as the lab
// read it on 2026-11-14: the status has moved on to "remote image is not
// primary" and the newest mirror snapshot is the copied demotion.
func demotedCopy() cephcontract.MirrorImageInfo {
	return withSnapshot(mirrored(false, "up+unknown", "remote image is not primary"), cephcontract.MirrorSnapshotNonPrimaryDemoted, true)
}

var errBoom = errors.New("boom")

// errNoKind is the error an API server gives for a resource whose CRD is not installed.
func errNoKind() error {
	return apierrors.NewNotFound(schema.GroupResource{}, "")
}

func (h *harness) dynamicGetCluster(gvr schema.GroupVersionResource, name string) *unstructured.Unstructured {
	h.t.Helper()
	obj, err := h.dyn.Resource(gvr).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(h.t, err)
	return obj
}
