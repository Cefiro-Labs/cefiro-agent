package kube

import (
	"context"
	"fmt"
	"strings"

	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// KindAbsenceConfirmer confirms that a kind reported as unknown
// (CRDNotFoundError) is really not installed. A CRDNotFoundError comes from
// cached discovery, which can briefly omit a whole CRD group (an HA apiserver
// restart, a failing aggregated group); a caller about to act on an absence —
// a full scan whose trailer lets the API sweep that kind's rows — must confirm
// it first.
type KindAbsenceConfirmer interface {
	// ConfirmKindAbsent returns nil only when the kind's CRD is confirmed
	// absent. Any other outcome (the CRD exists, the read failed, the kind is
	// built in) is an error: the absence is unproven.
	ConfirmKindAbsent(ctx context.Context, gvk schema.GroupVersionKind) error
}

var _ KindAbsenceConfirmer = (*ResourceManager)(nil)

// ConfirmAbsent is the one decision whether a CRDNotFoundError may be read as
// "this kind is not installed" (nil) or must fail its caller: the full scan's
// sources, the capacity census and the CephCluster watch all ask it. A
// built-in kind (IsBuiltinGroup) is never absent, whatever the reader says; a
// CRD kind is absent only when r confirms its CRD is gone.
func ConfirmAbsent(ctx context.Context, r KindAbsenceConfirmer, gvk schema.GroupVersionKind) error {
	if IsBuiltinGroup(gvk.Group) {
		return fmt.Errorf("%s is a built-in kind: a mapping miss is a discovery failure, not an absence", gvk.String())
	}
	if r == nil {
		return fmt.Errorf("cannot confirm %s is absent: no resource reader", gvk.String())
	}
	return r.ConfirmKindAbsent(ctx, gvk)
}

// builtinGroups are Kubernetes' own API groups whose names contain a dot.
// Their kinds are served by the apiserver, not by CRDs, so a direct CRD read
// answers NotFound even while they exist: that answer proves nothing.
// snapshot.storage.k8s.io and groupsnapshot.storage.k8s.io are CRDs and stay
// confirmable.
var builtinGroups = map[string]bool{
	"admissionregistration.k8s.io": true,
	"apiextensions.k8s.io":         true,
	"apiregistration.k8s.io":       true,
	"authentication.k8s.io":        true,
	"authorization.k8s.io":         true,
	"certificates.k8s.io":          true,
	"coordination.k8s.io":          true,
	"discovery.k8s.io":             true,
	"events.k8s.io":                true,
	"flowcontrol.apiserver.k8s.io": true,
	"internal.apiserver.k8s.io":    true,
	"networking.k8s.io":            true,
	"node.k8s.io":                  true,
	"rbac.authorization.k8s.io":    true,
	"resource.k8s.io":              true,
	"scheduling.k8s.io":            true,
	"storage.k8s.io":               true,
	"storagemigration.k8s.io":      true,
}

// IsBuiltinGroup reports whether a group's kinds are served by the apiserver
// itself: every group without a dot (CRD groups must contain one) and
// Kubernetes' own dotted groups. Such a kind is never absent; a mapping miss
// for it is a discovery failure.
func IsBuiltinGroup(group string) bool {
	return !strings.Contains(group, ".") || builtinGroups[group]
}

// CRDName is the CustomResourceDefinition name ConfirmKindAbsent reads for a
// kind: "<plural>.<group>", with the plural guessed from the kind (discovery,
// which knows the real plural, is exactly what failed). A wrong guess reads a
// CRD that does not exist and would confirm a live kind absent, so every CRD
// kind the agent scans is checked against its real name in the discovery tests.
func CRDName(gvk schema.GroupVersionKind) string {
	plural, _ := meta.UnsafeGuessKindToResource(gvk)
	return plural.Resource + "." + gvk.Group
}

// ConfirmAbsenceAccess is the access ConfirmKindAbsent reads with (any CRD,
// by the name CRDName guesses), for the pre-flight.
var ConfirmAbsenceAccess = Access{Verb: "get", Group: "apiextensions.k8s.io", Resource: "customresourcedefinitions"}

// ConfirmKindAbsent reads the kind's CustomResourceDefinition directly (a
// quorum read, not discovery). NotFound confirms the absence. A CRD that exists
// means discovery is lagging, and the absence is refused: the remembered
// mapping miss is dropped and, once the CRD is Established (discovery serves
// no kind of a CRD before that), the API is rediscovered past the Mapper's
// rate limit, so the next lookup resolves the kind. The Mapper does not
// rediscover for a kind its cached discovery does not serve, so this read is
// how a CRD installed by someone else is seen before the periodic refresh. A
// built-in kind (IsBuiltinGroup) is never absent.
func (rm *ResourceManager) ConfirmKindAbsent(ctx context.Context, gvk schema.GroupVersionKind) error {
	if IsBuiltinGroup(gvk.Group) {
		return fmt.Errorf("%s is a built-in kind: a mapping miss is a discovery failure, not an absence", gvk.String())
	}
	name := CRDName(gvk)
	crd, err := rm.apiExtClient.CustomResourceDefinitions().Get(ctx, name, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cannot confirm %s is absent: reading CRD %s: %w", gvk.Kind, name, err)
	}
	rm.forgetMappingMiss(gvk)
	if crdEstablished(crd) {
		rm.resetDiscovery()
	}
	return fmt.Errorf("CRD %s (kind %s) exists but discovery does not serve it yet", crd.GetName(), crd.Spec.Names.Kind)
}
