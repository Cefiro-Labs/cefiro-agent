package failover

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strconv"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// replicationObject is a VolumeReplication of Cefiro's: its labels, the
// recovery annotation, and autoResync false so a resync is only ever a
// request of Cefiro's (D6).
func replicationObject(namespace, name, group, class, state, recovery string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": wire.ReplicationGroup + "/" + wire.ReplicationVersion,
		"kind":       wire.VolumeReplicationKind,
		"metadata":   map[string]any{"name": name, "namespace": namespace},
		"spec": map[string]any{
			"volumeReplicationClass": class,
			"replicationState":       state,
			"dataSource":             map[string]any{"apiGroup": "", "kind": "PersistentVolumeClaim", "name": name},
			"autoResync":             false,
		},
	}}
	obj.SetLabels(wire.CefiroLabels(group))
	obj.SetAnnotations(map[string]string{wire.RecoveryAnnotation: recovery})
	return obj
}

// sameReplication says an existing replication has the spec protect writes.
func sameReplication(obj *unstructured.Unstructured, claim, class, state string) bool {
	c, _, _ := unstructured.NestedString(obj.Object, "spec", "volumeReplicationClass")
	s, _, _ := unstructured.NestedString(obj.Object, "spec", "replicationState")
	n, _, _ := unstructured.NestedString(obj.Object, "spec", "dataSource", "name")
	k, _, _ := unstructured.NestedString(obj.Object, "spec", "dataSource", "kind")
	auto, found, _ := unstructured.NestedBool(obj.Object, "spec", "autoResync")
	return c == class && s == state && n == claim && k == "PersistentVolumeClaim" && (!found || !auto)
}

// recoveryOf builds the record of a claim's PersistentVolume (D5): the live
// volume, which must be bound to the claim and be of the RBD driver the class
// names.
func recoveryOf(pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume, driver string) (wire.RecoveryRecord, *problem) {
	if pv == nil || pvc.Status.Phase != corev1.ClaimBound {
		return wire.RecoveryRecord{}, refusal(wire.CodeClaimConflict, "claim "+pvc.Name+" is not bound to a volume")
	}
	if ref := pv.Spec.ClaimRef; ref == nil || ref.Name != pvc.Name || ref.Namespace != pvc.Namespace || ref.UID == "" || ref.UID != pvc.UID {
		return wire.RecoveryRecord{}, refusal(wire.CodeClaimConflict, "the volume of "+pvc.Name+" is not bound to it")
	}
	csi := pv.Spec.CSI
	if csi == nil || !wire.IsRBDDriver(csi.Driver) || csi.Driver != driver {
		return wire.RecoveryRecord{}, refusal(wire.CodeDriverNotOwn, "the volume of "+pvc.Name+" is not one of the class's RBD driver")
	}
	a := csi.VolumeAttributes
	mode := ""
	if pv.Spec.VolumeMode != nil {
		mode = string(*pv.Spec.VolumeMode)
	}
	var modes []string
	for _, m := range pv.Spec.AccessModes {
		modes = append(modes, string(m))
	}
	capacity := pv.Spec.Capacity[corev1.ResourceStorage]
	rec := wire.RecoveryRecord{Protocol: wire.Protocol, PersistentVolume: pv.Name, Driver: csi.Driver, VolumeHandle: csi.VolumeHandle,
		VolumeAttributes: copyAttrs(a), FSType: csi.FSType, VolumeMode: mode, AccessModes: modes, Capacity: capacity.String(),
		StorageClass: pv.Spec.StorageClassName, MountOptions: pv.Spec.MountOptions,
		Pool: a["pool"], RadosNamespace: a["radosNamespace"], Image: a["imageName"], ClusterID: a["clusterID"]}
	if !wire.HandleNamesImage(rec.VolumeHandle, rec.Image) {
		return rec, refusal(wire.CodeHandleMismatch, "the volume handle of "+pvc.Name+" does not name its image")
	}
	if err := rec.Validate(); err != nil {
		return rec, refusal(wire.CodeInvalidRequest, "claim "+pvc.Name+": "+err.Error())
	}
	return rec, nil
}

func copyAttrs(a map[string]string) map[string]string {
	out := make(map[string]string, len(a))
	for k, v := range a {
		out[k] = v
	}
	return out
}

// protectPlan is what protect found it must write, decided before any write.
type protectPlan struct {
	createClass bool
	// class is the existing replication class protect uses, when there is one.
	class   *unstructured.Unstructured
	mapping *mappingPlan
	claims  []protectClaim
}

type protectClaim struct {
	name, recovery string
	create         bool
}

// protect answers the protect action: the replication class and the
// ClientProfileMapping of this side, each created when missing, and a
// replication per claim, primary (criteria 36).
func (r *run) protect(ctx context.Context) *v1.MirrorFailoverResponse {
	plan, results, p := r.planProtect(ctx)
	if p != nil {
		return r.refuseProblem(p, results)
	}
	res := wire.Result{Claims: results}
	cls := r.in.Class
	if plan.createClass {
		_, err := r.resource(replicationClassGVR, "").Create(ctx, r.classObject(), metav1.CreateOptions{FieldManager: fieldManager})
		switch {
		case apierrors.IsAlreadyExists(err):
			// Another run created it between the plan and now: it is ours only when it is the same class.
			existing, gerr := r.get(ctx, replicationClassGVR, "", cls.Name)
			if gerr != nil {
				return r.failed(res, wire.CodeKubernetesFailure, "Cannot read the replication class: "+truncate(gerr.Error(), reasonLimit))
			}
			if existing == nil || !r.sameClass(existing) {
				return r.refuseProblem(refusal(wire.CodeConflict, "a replication class named "+cls.Name+" exists with another provisioner, interval, mode or secret"), results)
			}
			res.Prepared = append(res.Prepared, "class "+cls.Name+" exists")
			if w := r.classWarning(existing); w != "" {
				res.Prepared = append(res.Prepared, w)
			}
		case err != nil:
			return r.failed(res, wire.CodeKubernetesFailure, "Cannot create the replication class: "+truncate(err.Error(), reasonLimit))
		default:
			res.Prepared = append(res.Prepared, "class "+cls.Name+" created")
		}
	} else {
		res.Prepared = append(res.Prepared, "class "+cls.Name+" exists")
		if w := r.classWarning(plan.class); w != "" {
			res.Prepared = append(res.Prepared, w)
		}
	}
	if plan.mapping != nil {
		if msg, err := r.writeMapping(ctx, plan.mapping); err != nil {
			return r.failed(res, wire.CodeKubernetesFailure, "Cannot write the client profile mapping: "+truncate(err.Error(), reasonLimit))
		} else if msg != "" {
			res.Prepared = append(res.Prepared, msg)
		}
	}
	for i, c := range plan.claims {
		if !c.create {
			continue
		}
		obj := replicationObject(r.ns, c.name, r.group, cls.Name, wire.StatePrimary, c.recovery)
		created, err := r.resource(replicationGVR, r.ns).Create(ctx, obj, metav1.CreateOptions{FieldManager: fieldManager})
		if err != nil {
			res.Claims[i].Outcome, res.Claims[i].Code, res.Claims[i].Message = wire.OutcomeFailed, wire.CodeKubernetesFailure, truncate(err.Error(), reasonLimit)
			return r.failed(res, wire.CodeKubernetesFailure, "Cannot create the replication of "+c.name+": "+truncate(err.Error(), reasonLimit))
		}
		res.Claims[i].Outcome, res.Claims[i].ReplicationUID = wire.OutcomeCreated, string(created.GetUID())
	}
	return r.ok(res)
}

func (r *run) classObject() *unstructured.Unstructured {
	c := r.in.Class
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": wire.ReplicationGroup + "/" + wire.ReplicationVersion,
		"kind":       wire.VolumeReplicationClassKind,
		"metadata":   map[string]any{"name": c.Name},
		"spec": map[string]any{
			"provisioner": c.Provisioner,
			"parameters": map[string]any{
				wire.ReplicationParamMirroringMode:   wire.MirroringModeSnapshot,
				wire.ReplicationParamInterval:        c.Interval,
				wire.ReplicationParamSecretName:      c.SecretName,
				wire.ReplicationParamSecretNamespace: c.SecretNamespace,
			},
		},
	}}
	obj.SetLabels(wire.CefiroLabels(r.group))
	return obj
}

// sameClass reports whether an existing replication class is the one protect would give the group. A class of the
// hashed name must have the provisioner, interval, mirroring mode and replication secret protect would give it: one
// with another secret or mode belongs to another group and is a conflict. A class of the legacy name is judged by the
// earlier rule, provisioner and interval only: groups an earlier build protected share it whatever their secrets
// (criterion 17), and classWarning says what differs.
func (r *run) sameClass(existing *unstructured.Unstructured) bool {
	prov, _, _ := unstructured.NestedString(existing.Object, "spec", "provisioner")
	c := r.in.Class
	if prov != c.Provisioner || classParam(existing, wire.ReplicationParamInterval) != c.Interval {
		return false
	}
	if c.Name == wire.LegacyClassName(c.Interval) {
		return true
	}
	return classParam(existing, wire.ReplicationParamMirroringMode) == wire.MirroringModeSnapshot &&
		classParam(existing, wire.ReplicationParamSecretName) == c.SecretName && classParam(existing, wire.ReplicationParamSecretNamespace) == c.SecretNamespace
}

func classParam(existing *unstructured.Unstructured, key string) string {
	v, _, _ := unstructured.NestedString(existing.Object, "spec", "parameters", key)
	return v
}

// classWarning is the prepared line that says a shared legacy class names another replication secret or mirroring
// mode than the group's StorageClass ("" when it does not): its replications run with that class's secret.
func (r *run) classWarning(existing *unstructured.Unstructured) string {
	c := r.in.Class
	if existing == nil || c.Name != wire.LegacyClassName(c.Interval) {
		return ""
	}
	secret := classParam(existing, wire.ReplicationParamSecretNamespace) + "/" + classParam(existing, wire.ReplicationParamSecretName)
	mode := classParam(existing, wire.ReplicationParamMirroringMode)
	if secret == c.SecretNamespace+"/"+c.SecretName && mode == wire.MirroringModeSnapshot {
		return ""
	}
	return fmt.Sprintf("warning: class %s is shared with groups an earlier build protected and names the secret %s and mode %s, not the secret %s and mode %s of this group's StorageClass; its replications use the class's",
		c.Name, secret, mode, c.SecretNamespace+"/"+c.SecretName, wire.MirroringModeSnapshot)
}

// planProtect reads everything protect depends on and refuses before the first
// write.
func (r *run) planProtect(ctx context.Context) (protectPlan, []wire.ClaimResult, *problem) {
	var plan protectPlan
	cls := r.in.Class
	if cls.SecretName == "" || cls.SecretNamespace == "" {
		return plan, nil, refusal(wire.CodeInvalidRequest, "protect needs the replication secret's name and namespace")
	}
	existing, err := r.get(ctx, replicationClassGVR, "", cls.Name)
	if err != nil {
		return plan, nil, kubeProblem(err)
	}
	if existing == nil {
		plan.createClass = true
	} else {
		if !r.sameClass(existing) {
			return plan, nil, refusal(wire.CodeConflict, "a replication class named "+cls.Name+" exists with another provisioner, interval, mode or secret")
		}
		plan.class = existing
	}
	if r.in.Mapping != nil {
		mp, p := r.planMapping(ctx, *r.in.Mapping)
		if p != nil {
			return plan, nil, p
		}
		plan.mapping = mp
	}
	results := make([]wire.ClaimResult, 0, len(r.in.Claims))
	for _, c := range r.in.Claims {
		results = append(results, wire.ClaimResult{Name: c.Name})
	}
	for i, c := range r.in.Claims {
		pc, p := r.planProtectClaim(ctx, c)
		if p != nil {
			p.claim = c.Name
			return plan, results, p
		}
		if !pc.create {
			results[i].Outcome = wire.OutcomeExists
		}
		plan.claims = append(plan.claims, pc)
	}
	return plan, results, nil
}

func (r *run) planProtectClaim(ctx context.Context, c wire.ClaimInput) (protectClaim, *problem) {
	pvc, pv, err := r.boundVolume(ctx, c.Name)
	if err != nil {
		return protectClaim{}, kubeProblem(err)
	}
	if pvc == nil {
		return protectClaim{}, refusal(wire.CodeUIDMismatch, "claim "+c.Name+" does not exist")
	}
	if c.ClaimUID == "" || string(pvc.UID) != c.ClaimUID {
		return protectClaim{}, refusal(wire.CodeUIDMismatch, "claim "+c.Name+" is not the one the request names")
	}
	rec, p := recoveryOf(pvc, pv, r.in.Class.Provisioner)
	if p != nil {
		return protectClaim{}, p
	}
	encoded, err := rec.Encode()
	if err != nil {
		return protectClaim{}, refusal(wire.CodeInvalidRequest, err.Error())
	}
	live, err := r.get(ctx, replicationGVR, r.ns, c.Name)
	if err != nil {
		return protectClaim{}, kubeProblem(err)
	}
	switch {
	case live == nil:
		return protectClaim{name: c.Name, recovery: encoded, create: true}, nil
	case !hasCefiroLabels(live, r.group):
		return protectClaim{}, refusal(wire.CodeNotCefiro, "a replication named "+c.Name+" exists that Cefiro did not make")
	case !sameReplication(live, c.Name, r.in.Class.Name, wire.StatePrimary):
		return protectClaim{}, refusal(wire.CodeConflict, "the replication of "+c.Name+" exists with another spec")
	}
	stored, err := wire.ParseRecovery(live.GetAnnotations()[wire.RecoveryAnnotation])
	if err != nil {
		return protectClaim{}, refusal(wire.CodeConflict, "the replication of "+c.Name+" has a missing or invalid recovery record; review it against the bound volume")
	}
	if !sameRecovery(stored, rec) {
		return protectClaim{}, refusal(wire.CodeConflict, "the recovery record of "+c.Name+" differs from the bound volume; review the existing replication")
	}
	return protectClaim{name: c.Name}, nil
}

func sameRecovery(stored, live wire.RecoveryRecord) bool {
	a, errA := resource.ParseQuantity(stored.Capacity)
	b, errB := resource.ParseQuantity(live.Capacity)
	if errA != nil || errB != nil || a.Cmp(b) != 0 {
		return false
	}
	stored.Capacity = live.Capacity
	for _, record := range []*wire.RecoveryRecord{&stored, &live} {
		if record.VolumeMode == "" {
			record.VolumeMode = string(corev1.PersistentVolumeFilesystem)
		}
		record.AccessModes = slices.Clone(record.AccessModes)
		slices.Sort(record.AccessModes)
		record.AccessModes = slices.Compact(record.AccessModes)
	}
	return apiequality.Semantic.DeepEqual(stored, live)
}

// mappingPlan is the ClientProfileMapping protect writes.
type mappingPlan struct {
	in       wire.MappingInput
	existing *unstructured.Unstructured
}

// mappingSpec is the spec of the ClientProfileMapping. The CRD of the CSI
// operator types each pool ID of blockPoolIdMapping as a string, so the IDs go
// out as strings (an integer is refused by the API server, and one stored
// beside the CRD breaks the operator's own listing).
func mappingSpec(m wire.MappingInput) map[string]any {
	pairs := make([]any, 0, len(m.PoolIDs))
	for _, p := range m.PoolIDs {
		pairs = append(pairs, []any{strconv.Itoa(p[0]), strconv.Itoa(p[1])})
	}
	return map[string]any{"mappings": []any{map[string]any{
		"localClientProfile":  m.LocalClientProfile,
		"remoteClientProfile": m.RemoteClientProfile,
		"blockPoolIdMapping":  pairs,
	}}}
}

func (r *run) planMapping(ctx context.Context, m wire.MappingInput) (*mappingPlan, *problem) {
	switch {
	case m.Name != wire.MappingName(r.group):
		return nil, refusal(wire.CodeInvalidRequest, "the mapping's name is not Cefiro's for the group")
	case !wire.ValidName(m.Namespace) || r.scope.ReservedNamespace(m.Namespace):
		return nil, refusal(wire.CodeInvalidRequest, "the mapping's namespace is invalid or reserved")
	case !wire.ValidName(m.LocalClientProfile) || !wire.ValidName(m.RemoteClientProfile) || len(m.PoolIDs) == 0:
		return nil, refusal(wire.CodeInvalidRequest, "the mapping needs both client profiles and at least one pool ID pair")
	}
	existing, err := r.get(ctx, mappingGVR, m.Namespace, m.Name)
	if err != nil {
		return nil, kubeProblem(err)
	}
	if existing != nil && !hasCefiroLabels(existing, r.group) {
		return nil, refusal(wire.CodeNotCefiro, "a client profile mapping named "+m.Name+" exists that Cefiro did not make")
	}
	return &mappingPlan{in: m, existing: existing}, nil
}

// writeMapping creates the mapping or, when it is Cefiro's and differs,
// updates it; it says what it did ("" when nothing changed).
func (r *run) writeMapping(ctx context.Context, p *mappingPlan) (string, error) {
	spec := mappingSpec(p.in)
	if p.existing == nil {
		obj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": wire.ClientProfileMappingGroup + "/" + wire.ClientProfileMappingVersion,
			"kind":       wire.ClientProfileMappingKind,
			"metadata":   map[string]any{"name": p.in.Name, "namespace": p.in.Namespace},
			"spec":       spec,
		}}
		obj.SetLabels(wire.CefiroLabels(r.group))
		_, err := r.resource(mappingGVR, p.in.Namespace).Create(ctx, obj, metav1.CreateOptions{FieldManager: fieldManager})
		return "mapping " + p.in.Name + " created", err
	}
	current, _, _ := unstructured.NestedMap(p.existing.Object, "spec")
	if reflect.DeepEqual(current, spec) {
		return "mapping " + p.in.Name + " exists", nil
	}
	updated := p.existing.DeepCopy()
	updated.Object["spec"] = spec
	_, err := r.resource(mappingGVR, p.in.Namespace).Update(ctx, updated, metav1.UpdateOptions{FieldManager: fieldManager})
	return "mapping " + p.in.Name + " updated", err
}

// unprotect answers the unprotect action: each replication is deleted by the
// UID the request names, only when it carries Cefiro's labels (criterion 36).
func (r *run) unprotect(ctx context.Context) *v1.MirrorFailoverResponse {
	type step struct {
		name, uid string
		absent    bool
	}
	results := make([]wire.ClaimResult, 0, len(r.in.Claims))
	steps := make([]step, 0, len(r.in.Claims))
	for _, c := range r.in.Claims {
		results = append(results, wire.ClaimResult{Name: c.Name})
	}
	for _, c := range r.in.Claims {
		live, err := r.get(ctx, replicationGVR, r.ns, c.Name)
		if err != nil {
			return r.refuseProblem(kubeProblem(err), results)
		}
		switch {
		case live == nil:
			steps = append(steps, step{name: c.Name, absent: true})
		case !hasCefiroLabels(live, r.group):
			return r.refuseProblem(&problem{code: wire.CodeNotCefiro, message: "the replication of " + c.Name + " is not Cefiro's", claim: c.Name}, results)
		case c.ReplicationUID == "" || string(live.GetUID()) != c.ReplicationUID:
			return r.refuseProblem(&problem{code: wire.CodeUIDMismatch, message: "the replication of " + c.Name + " is not the one the request names", claim: c.Name}, results)
		default:
			steps = append(steps, step{name: c.Name, uid: c.ReplicationUID})
		}
	}
	res := wire.Result{Claims: results}
	for i, s := range steps {
		if s.absent {
			res.Claims[i].Outcome = wire.OutcomeAbsent
			continue
		}
		uid := types.UID(s.uid)
		err := r.resource(replicationGVR, r.ns).Delete(ctx, s.name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		switch {
		case err == nil:
			res.Claims[i].Outcome, res.Claims[i].ReplicationUID = wire.OutcomeDeleted, s.uid
		case apierrors.IsNotFound(err):
			res.Claims[i].Outcome = wire.OutcomeAbsent
		default:
			res.Claims[i].Outcome, res.Claims[i].Code, res.Claims[i].Message = wire.OutcomeFailed, wire.CodeKubernetesFailure, truncate(err.Error(), reasonLimit)
			return r.failed(res, wire.CodeKubernetesFailure, "Cannot delete the replication of "+s.name+": "+truncate(err.Error(), reasonLimit))
		}
	}
	return r.ok(res)
}
