package failover

import (
	"context"
	"testing"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

func nsObj(name string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
}

func TestRecoveryChecksBindingBeforeWriting(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*corev1.PersistentVolume)
	}{
		{"storage class", func(v *corev1.PersistentVolume) { v.Spec.StorageClassName = "other" }},
		{"capacity", func(v *corev1.PersistentVolume) {
			v.Spec.Capacity[corev1.ResourceStorage] = resource.MustParse("999Mi")
		}},
		{"access modes", func(v *corev1.PersistentVolume) {
			v.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}
		}},
		{"volume mode", func(v *corev1.PersistentVolume) { m := corev1.PersistentVolumeBlock; v.Spec.VolumeMode = &m }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, dry := range []bool{true, false} {
				pv := rbdVolume("pvc-data", "data", uuid1)
				tc.change(pv)
				h := standby(t, pv)
				in := recoverInput("data")
				in.DryRun = dry
				resp, result := h.do(request(wire.ActionRecoverClaims, in))
				h.requireRefused(resp, result, wire.CodeClaimConflict)
			}
		})
	}
	t.Run("prebound pending claim", func(t *testing.T) {
		claim := boundClaim("data", "pvc-data")
		claim.Status.Phase = corev1.ClaimPending
		h := standby(t, rbdVolume("pvc-data", "data", uuid1), claim)
		resp, result := h.do(request(wire.ActionRecoverClaims, recoverInput("data")))
		h.requireRefused(resp, result, wire.CodeClaimConflict)
		require.Contains(t, result.Message, "Bound")
	})
	t.Run("incompatible record before creating either object", func(t *testing.T) {
		h := standby(t)
		in := recoverInput("data")
		in.Claims[0].Spec.Storage = "2Gi"
		resp, result := h.do(request(wire.ActionRecoverClaims, in))
		h.requireRefused(resp, result, wire.CodeClaimConflict)
	})
}

func recoverInput(claims ...string) wire.Input {
	in := wire.Input{}
	for _, c := range claims {
		in.Claims = append(in.Claims, wire.ClaimInput{Name: c, Recovery: recordFor(c, uuid1),
			Spec: &wire.ClaimSpec{AccessModes: []string{"ReadWriteOnce"}, Storage: "1Gi", StorageClass: "rbd", Labels: map[string]string{"app": "web"}}})
	}
	return in
}

// standby is a side with the namespace, the StorageClass and the CSIDriver.
func standby(t *testing.T, extra ...runtime.Object) *harness {
	return newHarness(t, append([]runtime.Object{nsObj(appNS), rbdClass(), csiDriver()}, extra...))
}

// Criteria 23 and 36: recovery creates the PersistentVolume, with reclaim
// policy Retain, a claimRef of namespace and name only and the class's secrets,
// and then the claim bound to it by spec.volumeName.
func TestRecoveryCreatesTheVolumeRetainedAndTheClaimBoundToIt(t *testing.T) {
	h := standby(t)
	resp, res := h.do(request(wire.ActionRecoverClaims, recoverInput("data")))
	h.requireOK(resp, res)
	require.Equal(t, wire.OutcomeCreated, res.Claims[0].Outcome)
	require.Equal(t, []string{"create persistentvolumes", "create persistentvolumeclaims"}, h.writes())

	pv, err := h.kube.CoreV1().PersistentVolumes().Get(context.Background(), "pvc-data", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, corev1.PersistentVolumeReclaimRetain, pv.Spec.PersistentVolumeReclaimPolicy, "deleting the recovered claim must never delete the image")
	require.Equal(t, &corev1.ObjectReference{Namespace: appNS, Name: "data"}, pv.Spec.ClaimRef, "the claimRef names namespace and name only")
	require.Equal(t, handle(uuid1), pv.Spec.CSI.VolumeHandle)
	require.Equal(t, &corev1.SecretReference{Name: "rook-csi-rbd-node", Namespace: cephNS}, pv.Spec.CSI.NodeStageSecretRef)
	require.Equal(t, &corev1.SecretReference{Name: "data-expand", Namespace: cephNS}, pv.Spec.CSI.ControllerExpandSecretRef)
	require.Equal(t, handle(uuid1), pv.Annotations[wire.RecoveredFromAnnotation])
	require.True(t, wire.HasCefiroLabels(pv.Labels, group))
	require.Equal(t, "ext4", pv.Spec.CSI.FSType)

	pvc, err := h.kube.CoreV1().PersistentVolumeClaims(appNS).Get(context.Background(), "data", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "pvc-data", pvc.Spec.VolumeName)
	require.Equal(t, "web", pvc.Labels["app"])
	require.True(t, wire.HasCefiroLabels(pvc.Labels, group))
	require.Equal(t, "rbd", *pvc.Spec.StorageClassName)
	require.Equal(t, handle(uuid1), pvc.Annotations[wire.RecoveredFromAnnotation])
}

// Criterion 36: a dry run checks everything and writes nothing.
func TestADryRunChecksEverythingAndWritesNothing(t *testing.T) {
	h := standby(t)
	in := recoverInput("data")
	in.DryRun = true
	resp, res := h.do(request(wire.ActionRecoverClaims, in))
	h.requireOK(resp, res)
	require.Equal(t, wire.OutcomeWouldCreate, res.Claims[0].Outcome)
	require.Empty(t, h.writes())

	h = newHarness(t, []runtime.Object{nsObj(appNS), csiDriver()})
	resp, res = h.do(request(wire.ActionRecoverClaims, in))
	h.requireRefused(resp, res, wire.CodeClassMissing)
}

// Criterion 36: every other request is refused before any write.
func TestRecoveryRefusesBeforeAnyWrite(t *testing.T) {
	otherHandle := rbdVolume("pvc-data", "data", "99999999-2222-4333-8444-555555555555")
	reservedElsewhere := rbdVolume("pvc-data", "data", uuid1)
	reservedElsewhere.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "elsewhere", Name: "other"}
	otherClass := rbdClass()
	otherClass.Provisioner = "other.rbd.csi.ceph.com"
	pendingClaim := boundClaim("data", "")
	cases := []struct {
		name  string
		typed []runtime.Object
		in    func(*wire.Input)
		code  string
	}{
		{"namespace missing", []runtime.Object{rbdClass(), csiDriver()}, nil, wire.CodeNamespaceMissing},
		{"StorageClass missing", []runtime.Object{nsObj(appNS), csiDriver()}, nil, wire.CodeClassMissing},
		{"StorageClass of another driver", []runtime.Object{nsObj(appNS), otherClass, csiDriver()}, nil, wire.CodeDriverNotOwn},
		{"driver that is not this cluster's", []runtime.Object{nsObj(appNS), rbdClass()}, nil, wire.CodeDriverNotOwn},
		{"driver that is not RBD", []runtime.Object{nsObj(appNS), rbdClass(), csiDriver()}, func(in *wire.Input) {
			in.Claims[0].Recovery.Driver = "cephfs.csi.ceph.com"
		}, wire.CodeInvalidRequest},
		{"handle that does not name the image", []runtime.Object{nsObj(appNS), rbdClass(), csiDriver()}, func(in *wire.Input) {
			in.Claims[0].Recovery.VolumeHandle = handle("99999999-2222-4333-8444-555555555555")
		}, wire.CodeInvalidRequest},
		{"volume of the name that holds another volume", []runtime.Object{nsObj(appNS), rbdClass(), csiDriver(), otherHandle}, nil, wire.CodeClaimConflict},
		{"volume reserved for another claim", []runtime.Object{nsObj(appNS), rbdClass(), csiDriver(), reservedElsewhere}, nil, wire.CodeClaimConflict},
		{"claim of the name not bound to the volume", []runtime.Object{nsObj(appNS), rbdClass(), csiDriver(), pendingClaim}, nil, wire.CodeClaimConflict},
		{"no spec", []runtime.Object{nsObj(appNS), rbdClass(), csiDriver()}, func(in *wire.Input) { in.Claims[0].Spec = nil }, wire.CodeInvalidRequest},
		{"capacity that is not a quantity", []runtime.Object{nsObj(appNS), rbdClass(), csiDriver()}, func(in *wire.Input) {
			in.Claims[0].Recovery.Capacity = "lots"
		}, wire.CodeInvalidRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.typed)
			in := recoverInput("data")
			if tc.in != nil {
				tc.in(&in)
			}
			resp, res := h.do(request(wire.ActionRecoverClaims, in))
			h.requireRefused(resp, res, tc.code)
		})
	}
}

// Criterion 23: a volume of the same name that holds the record's handle, and a
// claim bound to it, are success: Cefiro recovered them earlier, or they are
// the original after a relocate back.
func TestRecoveryOfWhatIsAlreadyThereIsSuccess(t *testing.T) {
	pv := rbdVolume("pvc-data", "data", uuid1)
	t.Run("volume and claim", func(t *testing.T) {
		h := standby(t, pv, boundClaim("data", "pvc-data"))
		resp, res := h.do(request(wire.ActionRecoverClaims, recoverInput("data")))
		h.requireOK(resp, res)
		require.Equal(t, wire.OutcomeExists, res.Claims[0].Outcome)
		require.Equal(t, "claim-uid-data", res.Claims[0].ClaimUID)
		require.Empty(t, h.writes())
	})
	t.Run("volume only: the claim is created", func(t *testing.T) {
		h := standby(t, pv)
		resp, res := h.do(request(wire.ActionRecoverClaims, recoverInput("data")))
		h.requireOK(resp, res)
		require.Equal(t, []string{"create persistentvolumeclaims"}, h.writes())
	})
}

func TestRecoveryChecksTheReservationOfTheLiveClaim(t *testing.T) {
	for _, dry := range []bool{true, false} {
		for _, tc := range []struct {
			name          string
			phase         corev1.PersistentVolumePhase
			uid           string
			withClaim, ok bool
		}{
			{"released", corev1.VolumeReleased, "old", false, false},
			{"failed", corev1.VolumeFailed, "", false, false},
			{"missing claim", corev1.VolumeBound, "old", false, false},
			{"replacement claim", corev1.VolumeBound, "old", true, false},
			{"current claim", corev1.VolumeBound, "claim-uid-data", true, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pv := rbdVolume("pvc-data", "data", uuid1)
				pv.Status.Phase = tc.phase
				pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
				pv.Spec.ClaimRef.UID = types.UID(tc.uid)
				objects := []runtime.Object{pv}
				if tc.withClaim {
					objects = append(objects, boundClaim("data", "pvc-data"))
				}
				h := standby(t, objects...)
				in := recoverInput("data")
				in.DryRun = dry
				resp, res := h.do(request(wire.ActionRecoverClaims, in))
				if tc.ok {
					h.requireOK(resp, res)
					require.Equal(t, wire.OutcomeExists, res.Claims[0].Outcome)
				} else {
					h.requireRefused(resp, res, wire.CodeClaimConflict)
				}
				require.Empty(t, h.writes())
			})
		}
	}
}

// Criterion 36 and D5: an existing volume is reused for a new claim only when
// its reclaim policy is Retain, in a dry run and in the real run alike;
// otherwise deleting the recovered claim would delete the primary image. A
// volume already bound to its claim stays success whatever its policy.
func TestRecoveryRefusesAnExistingVolumeThatIsNotRetained(t *testing.T) {
	for _, policy := range []corev1.PersistentVolumeReclaimPolicy{corev1.PersistentVolumeReclaimDelete, corev1.PersistentVolumeReclaimRecycle, ""} {
		for _, dry := range []bool{true, false} {
			pv := rbdVolume("pvc-data", "data", uuid1)
			pv.Spec.PersistentVolumeReclaimPolicy = policy
			h := standby(t, pv)
			in := recoverInput("data")
			in.DryRun = dry
			resp, res := h.do(request(wire.ActionRecoverClaims, in))
			h.requireRefused(resp, res, wire.CodeClaimConflict)
			require.Empty(t, h.writes())
		}
	}
	t.Run("Retain is reused", func(t *testing.T) {
		h := standby(t, rbdVolume("pvc-data", "data", uuid1))
		in := recoverInput("data")
		in.DryRun = true
		resp, res := h.do(request(wire.ActionRecoverClaims, in))
		h.requireOK(resp, res)
		require.Equal(t, wire.OutcomeWouldCreate, res.Claims[0].Outcome)
	})
	t.Run("a bound pair with Delete stays success", func(t *testing.T) {
		pv := rbdVolume("pvc-data", "data", uuid1)
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
		h := standby(t, pv, boundClaim("data", "pvc-data"))
		resp, res := h.do(request(wire.ActionRecoverClaims, recoverInput("data")))
		h.requireOK(resp, res)
		require.Equal(t, wire.OutcomeExists, res.Claims[0].Outcome)
	})
}
