package failover

import (
	"context"
	"slices"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Parameters of a StorageClass that name the Secrets of a volume's node-stage
// and controller-expand calls.
const (
	paramNodeStageName        = "csi.storage.k8s.io/node-stage-secret-name"
	paramNodeStageNamespace   = "csi.storage.k8s.io/node-stage-secret-namespace"
	paramControllerExpandName = "csi.storage.k8s.io/controller-expand-secret-name"
	paramControllerExpandNS   = "csi.storage.k8s.io/controller-expand-secret-namespace"
)

// recovery is what recover_claims decided for one claim before any write.
type recovery struct {
	claim      wire.ClaimInput
	class      *storageClassRef
	pvExists   bool
	pvRetained bool
	pvcFound   bool
	pvUID      string
	pvcUID     string
}

type storageClassRef struct{ params map[string]string }

// recoverClaims answers the recover_claims action (criteria 23 and 36): for
// each claim, a PersistentVolume of the record and a claim bound to it by
// spec.volumeName, create-only. Every claim is checked before the first write;
// a dry run checks everything and writes nothing.
func (r *run) recoverClaims(ctx context.Context) *v1.MirrorFailoverResponse {
	results := make([]wire.ClaimResult, 0, len(r.in.Claims))
	for _, c := range r.in.Claims {
		results = append(results, wire.ClaimResult{Name: c.Name})
	}
	if _, err := r.kube.CoreV1().Namespaces().Get(ctx, r.ns, metav1.GetOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			return r.refuse(wire.CodeNamespaceMissing, "the namespace "+r.ns+" does not exist on this cluster", results...)
		}
		return r.refuseProblem(kubeProblem(err), results)
	}
	plans := make([]recovery, 0, len(r.in.Claims))
	for _, c := range r.in.Claims {
		plan, p := r.planRecovery(ctx, c)
		if p != nil {
			p.claim = c.Name
			return r.refuseProblem(p, results)
		}
		plans = append(plans, plan)
	}
	res := wire.Result{Claims: results}
	for i, plan := range plans {
		c := plan.claim
		res.Claims[i].VolumeUID, res.Claims[i].ClaimUID = plan.pvUID, plan.pvcUID
		if plan.pvExists && plan.pvcFound {
			res.Claims[i].Outcome = wire.OutcomeExists
			continue
		}
		if r.in.DryRun {
			res.Claims[i].Outcome = wire.OutcomeWouldCreate
			continue
		}
		if !plan.pvExists {
			pv, err := r.kube.CoreV1().PersistentVolumes().Create(ctx, r.volumeObject(c, plan.class), metav1.CreateOptions{FieldManager: fieldManager})
			if err != nil {
				return r.writeFailed(res, i, "create the volume of", err)
			}
			res.Claims[i].VolumeUID = string(pv.UID)
		}
		pvc, err := r.kube.CoreV1().PersistentVolumeClaims(r.ns).Create(ctx, r.claimObject(c), metav1.CreateOptions{FieldManager: fieldManager})
		if err != nil {
			return r.writeFailed(res, i, "create the claim of", err)
		}
		res.Claims[i].Outcome, res.Claims[i].ClaimUID = wire.OutcomeCreated, string(pvc.UID)
	}
	return r.ok(res)
}

func (r *run) planRecovery(ctx context.Context, c wire.ClaimInput) (recovery, *problem) {
	plan := recovery{claim: c}
	rec, spec := c.Recovery, c.Spec
	if rec == nil || spec == nil {
		return plan, refusal(wire.CodeInvalidRequest, "claim "+c.Name+" needs its recovery record and spec")
	}
	if !wire.IsRBDDriver(rec.Driver) {
		return plan, refusal(wire.CodeDriverNotOwn, "the driver of "+c.Name+" is not a Ceph-CSI RBD driver")
	}
	if !wire.HandleNamesImage(rec.VolumeHandle, rec.Image) {
		return plan, refusal(wire.CodeHandleMismatch, "the volume handle of "+c.Name+" does not name its image")
	}
	if _, err := resource.ParseQuantity(rec.Capacity); err != nil {
		return plan, refusal(wire.CodeInvalidRequest, "the capacity of "+c.Name+" is not a quantity")
	}
	if _, err := resource.ParseQuantity(spec.Storage); err != nil {
		return plan, refusal(wire.CodeInvalidRequest, "the request of "+c.Name+" is not a quantity")
	}
	sc, err := r.kube.StorageV1().StorageClasses().Get(ctx, spec.StorageClass, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return plan, refusal(wire.CodeClassMissing, "the StorageClass "+spec.StorageClass+" does not exist on this cluster")
	}
	if err != nil {
		return plan, kubeProblem(err)
	}
	if sc.Provisioner != rec.Driver {
		return plan, refusal(wire.CodeDriverNotOwn, "the StorageClass "+spec.StorageClass+" is not provisioned by the volume's driver")
	}
	if _, err := r.kube.StorageV1().CSIDrivers().Get(ctx, rec.Driver, metav1.GetOptions{}); err != nil {
		if apierrors.IsNotFound(err) {
			return plan, refusal(wire.CodeDriverNotOwn, "this cluster has no CSIDriver "+rec.Driver)
		}
		return plan, kubeProblem(err)
	}
	plan.class = &storageClassRef{params: sc.Parameters}
	pv, err := r.kube.CoreV1().PersistentVolumes().Get(ctx, rec.PersistentVolume, metav1.GetOptions{})
	switch {
	case err == nil:
		if pv.DeletionTimestamp != nil || pv.Status.Phase == corev1.VolumeReleased || pv.Status.Phase == corev1.VolumeFailed {
			return plan, refusal(wire.CodeClaimConflict, "the volume "+rec.PersistentVolume+" is terminating, released or failed")
		}
		if pv.Spec.CSI == nil || pv.Spec.CSI.VolumeHandle != rec.VolumeHandle || pv.Spec.CSI.Driver != rec.Driver {
			return plan, refusal(wire.CodeClaimConflict, "a volume named "+rec.PersistentVolume+" exists that holds another volume")
		}
		if ref := pv.Spec.ClaimRef; ref != nil && (ref.Name != c.Name || ref.Namespace != r.ns) {
			return plan, refusal(wire.CodeClaimConflict, "the volume "+rec.PersistentVolume+" is reserved for another claim")
		}
		plan.pvExists, plan.pvUID = true, string(pv.UID)
		plan.pvRetained = pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain
	case apierrors.IsNotFound(err):
		pv = r.volumeObject(c, plan.class)
	default:
		return plan, kubeProblem(err)
	}
	if why := bindingConflict(pv, c); why != "" {
		return plan, refusal(wire.CodeClaimConflict, "the volume "+rec.PersistentVolume+" cannot bind claim "+c.Name+": "+why)
	}
	pvc, err := r.kube.CoreV1().PersistentVolumeClaims(r.ns).Get(ctx, c.Name, metav1.GetOptions{})
	switch {
	case err == nil:
		if pvc.DeletionTimestamp != nil || pvc.Status.Phase == corev1.ClaimLost || !plan.pvExists || pvc.Spec.VolumeName != rec.PersistentVolume {
			return plan, refusal(wire.CodeClaimConflict, "a claim named "+c.Name+" exists that is not bound to the recovered volume")
		}
		if pvc.Status.Phase != corev1.ClaimBound {
			return plan, refusal(wire.CodeClaimConflict, "claim "+c.Name+" is waiting for the volume binder; retry once its phase is Bound")
		}
		plan.pvcFound, plan.pvcUID = true, string(pvc.UID)
	case !apierrors.IsNotFound(err):
		return plan, kubeProblem(err)
	}
	if plan.pvExists && !plan.pvcFound && !plan.pvRetained {
		return plan, refusal(wire.CodeClaimConflict, "the volume "+rec.PersistentVolume+" does not have reclaim policy Retain, so deleting a claim bound to it would delete the image")
	}
	if plan.pvExists && pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.UID != "" && string(pv.Spec.ClaimRef.UID) != plan.pvcUID {
		return plan, refusal(wire.CodeClaimConflict, "the volume "+rec.PersistentVolume+" is reserved for a different claim UID")
	}
	return plan, nil
}

// bindingConflict applies the Kubernetes volume binding requirements to the
// destination: capacity and access modes may exceed what the claim requests.
func bindingConflict(pv *corev1.PersistentVolume, c wire.ClaimInput) string {
	if c.Recovery.StorageClass != c.Spec.StorageClass || pv.Spec.StorageClassName != c.Spec.StorageClass {
		return "the storage classes differ"
	}
	mode := corev1.PersistentVolumeFilesystem
	if pv.Spec.VolumeMode != nil {
		mode = *pv.Spec.VolumeMode
	}
	expected := corev1.PersistentVolumeMode(c.Spec.VolumeMode)
	if expected == "" {
		expected = corev1.PersistentVolumeFilesystem
	}
	if mode != expected || (mode != corev1.PersistentVolumeFilesystem && mode != corev1.PersistentVolumeBlock) {
		return "the volume modes are incompatible"
	}
	want, _ := resource.ParseQuantity(c.Spec.Storage)
	have := pv.Spec.Capacity[corev1.ResourceStorage]
	if want.Sign() <= 0 || have.Cmp(want) < 0 {
		return "the requested capacity is invalid or exceeds the available capacity"
	}
	if len(c.Spec.AccessModes) == 0 {
		return "the claim has no requested access modes"
	}
	for _, access := range c.Spec.AccessModes {
		if !slices.Contains(pv.Spec.AccessModes, corev1.PersistentVolumeAccessMode(access)) {
			return "the volume does not provide the requested access mode " + access
		}
	}
	return ""
}

func secretRef(params map[string]string, nameKey, nsKey, claimNS, claimName, pvName string) *corev1.SecretReference {
	name, ns := expand(params[nameKey], claimNS, claimName, pvName), expand(params[nsKey], claimNS, claimName, pvName)
	if name == "" {
		return nil
	}
	return &corev1.SecretReference{Name: name, Namespace: ns}
}

// volumeObject is the PersistentVolume of a recovery: the record's CSI source
// with the StorageClass's secret references, reclaim policy Retain so deleting
// the recovered claim never deletes the image (D5), and a claimRef of
// namespace and name only.
func (r *run) volumeObject(c wire.ClaimInput, class *storageClassRef) *corev1.PersistentVolume {
	rec := c.Recovery
	var modes []corev1.PersistentVolumeAccessMode
	for _, m := range rec.AccessModes {
		modes = append(modes, corev1.PersistentVolumeAccessMode(m))
	}
	capacity, _ := resource.ParseQuantity(rec.Capacity)
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: rec.PersistentVolume, Labels: wire.CefiroLabels(r.group),
			Annotations: map[string]string{wire.RecoveredFromAnnotation: rec.VolumeHandle}},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: capacity},
			AccessModes:                   modes,
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              c.Spec.StorageClass,
			MountOptions:                  rec.MountOptions,
			ClaimRef:                      &corev1.ObjectReference{Namespace: r.ns, Name: c.Name},
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver: rec.Driver, VolumeHandle: rec.VolumeHandle, FSType: rec.FSType, VolumeAttributes: copyAttrs(rec.VolumeAttributes),
				NodeStageSecretRef:        secretRef(class.params, paramNodeStageName, paramNodeStageNamespace, r.ns, c.Name, rec.PersistentVolume),
				ControllerExpandSecretRef: secretRef(class.params, paramControllerExpandName, paramControllerExpandNS, r.ns, c.Name, rec.PersistentVolume),
			}},
		},
	}
	if rec.VolumeMode != "" {
		mode := corev1.PersistentVolumeMode(rec.VolumeMode)
		pv.Spec.VolumeMode = &mode
	}
	return pv
}

// claimObject is the claim of a recovery: bound to the PersistentVolume by
// spec.volumeName, with the stored claim's labels plus Cefiro's.
func (r *run) claimObject(c wire.ClaimInput) *corev1.PersistentVolumeClaim {
	spec := c.Spec
	var modes []corev1.PersistentVolumeAccessMode
	for _, m := range spec.AccessModes {
		modes = append(modes, corev1.PersistentVolumeAccessMode(m))
	}
	storage, _ := resource.ParseQuantity(spec.Storage)
	labels := map[string]string{}
	for k, v := range spec.Labels {
		labels[k] = v
	}
	for k, v := range wire.CefiroLabels(r.group) {
		labels[k] = v
	}
	class := spec.StorageClass
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: c.Name, Namespace: r.ns, Labels: labels,
			Annotations: map[string]string{wire.RecoveredFromAnnotation: c.Recovery.VolumeHandle}},
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeName:       c.Recovery.PersistentVolume,
			AccessModes:      modes,
			StorageClassName: &class,
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: storage}},
		},
	}
	if spec.VolumeMode != "" {
		mode := corev1.PersistentVolumeMode(spec.VolumeMode)
		pvc.Spec.VolumeMode = &mode
	}
	return pvc
}
