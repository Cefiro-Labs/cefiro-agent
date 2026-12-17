package failover

import (
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktesting "k8s.io/client-go/testing"
)

// testClassName is the class protect names for the fixture's secret and the snapshot mode (criterion 17).
var testClassName = wire.ClassName("1h", wire.MirroringModeSnapshot, wire.SecretRef{Namespace: cephNS, Name: "rook-csi-rbd-provisioner"})

func protectInput(claims ...string) wire.Input {
	in := wire.Input{Class: &wire.ClassInput{Name: testClassName, Interval: "1h", Provisioner: driver,
		SecretName: "rook-csi-rbd-provisioner", SecretNamespace: cephNS}}
	for _, c := range claims {
		in.Claims = append(in.Claims, wire.ClaimInput{Name: c, ClaimUID: "claim-uid-" + c})
	}
	return in
}

func TestProtectChecksExistingRecoveryAndLiveReservation(t *testing.T) {
	other, err := recordFor("data", "99999999-2222-4333-8444-555555555555").Encode()
	require.NoError(t, err)
	for _, annotation := range []string{"", "{", other} {
		obj := replicationOf("data", wire.StatePrimary, true, testClassName)
		obj.SetAnnotations(map[string]string{wire.RecoveryAnnotation: annotation})
		h := protectHarness(t, obj)
		resp, result := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireRefused(resp, result, wire.CodeConflict)
	}
	pv := rbdVolume("pvc-data", "data", uuid1)
	pv.Spec.ClaimRef.UID = "previous-claim"
	_, problem := recoveryOf(boundClaim("data", "pvc-data"), pv, driver)
	require.NotNil(t, problem)
	require.Equal(t, wire.CodeClaimConflict, problem.code)
}

func TestProtectionAcceptsEquivalentRecoveryRecords(t *testing.T) {
	live := recordFor("data", uuid1)
	live.AccessModes = []string{"ReadWriteMany", "ReadWriteOnce"}
	stored := *live
	stored.AccessModes = []string{"ReadWriteOnce", "ReadWriteMany"}
	stored.Capacity = "1024Mi"
	stored.VolumeMode = "Filesystem"
	stored.MountOptions = []string{}
	require.True(t, sameRecovery(stored, *live))
	require.Equal(t, []string{"ReadWriteMany", "ReadWriteOnce"}, live.AccessModes)
	stored.Capacity = "512Mi"
	require.False(t, sameRecovery(stored, *live))
}

func protectHarness(t *testing.T, dyn ...runtime.Object) *harness {
	return newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), protectedVolume()}, dyn...)
}

func protectedVolume() *corev1.PersistentVolume {
	pv := rbdVolume("pvc-data", "data", uuid1)
	pv.Spec.ClaimRef.UID = "claim-uid-data"
	return pv
}

// Criterion 36: protect creates the class, the mapping and a replication named
// after the claim with Cefiro's labels, the recovery record and autoResync false.
func TestProtectCreatesTheClassTheMappingAndTheReplication(t *testing.T) {
	h := protectHarness(t)
	in := protectInput("data")
	in.Mapping = &wire.MappingInput{Name: wire.MappingName(group), Namespace: cephNS, LocalClientProfile: "local", RemoteClientProfile: "remote", PoolIDs: [][2]int{{1, 2}, {3, 4}}}
	resp, res := h.do(request(wire.ActionProtect, in))
	h.requireOK(resp, res)
	require.Equal(t, wire.OutcomeCreated, res.Claims[0].Outcome)
	require.Equal(t, []string{"create volumereplicationclasses", "create clientprofilemappings", "create volumereplications"}, h.writes())

	class := h.dynamicGetCluster(replicationClassGVR, testClassName)
	params, _, _ := unstructured.NestedStringMap(class.Object, "spec", "parameters")
	require.Equal(t, "snapshot", params["mirroringMode"])
	require.Equal(t, "1h", params["schedulingInterval"])
	require.Equal(t, "rook-csi-rbd-provisioner", params[wire.ReplicationParamSecretName])
	require.True(t, wire.HasCefiroLabels(class.GetLabels(), group))

	mapping := h.dynamicGet(mappingGVR, cephNS, wire.MappingName(group))
	mappings, _, _ := unstructured.NestedSlice(mapping.Object, "spec", "mappings")
	require.Len(t, mappings, 1)
	require.Equal(t, []any{[]any{"1", "2"}, []any{"3", "4"}}, mappings[0].(map[string]any)["blockPoolIdMapping"])

	repl := h.dynamicGet(replicationGVR, appNS, "data")
	auto, found, _ := unstructured.NestedBool(repl.Object, "spec", "autoResync")
	require.True(t, found)
	require.False(t, auto, "autoResync is false")
	state, _, _ := unstructured.NestedString(repl.Object, "spec", "replicationState")
	require.Equal(t, "primary", state)
	dsKind, _, _ := unstructured.NestedString(repl.Object, "spec", "dataSource", "kind")
	require.Equal(t, "PersistentVolumeClaim", dsKind)
	rec, err := wire.ParseRecovery(repl.GetAnnotations()[wire.RecoveryAnnotation])
	require.NoError(t, err)
	require.Equal(t, "pvc-data", rec.PersistentVolume)
	require.Equal(t, handle(uuid1), rec.VolumeHandle)
	require.Equal(t, "1Gi", rec.Capacity)
	require.True(t, wire.HasCefiroLabels(repl.GetLabels(), group))
}

// A protect without claims prepares the side and creates no replication.
func TestProtectWithoutClaimsPreparesTheSideOnly(t *testing.T) {
	h := protectHarness(t)
	resp, res := h.do(request(wire.ActionProtect, protectInput()))
	h.requireOK(resp, res)
	require.Equal(t, []string{"create volumereplicationclasses"}, h.writes())
}

// Criterion 36: protect is create-only: what exists the same is success and
// writes nothing; what exists different, or not Cefiro's, is refused.
func TestProtectIsCreateOnly(t *testing.T) {
	existingClass := func(provisioner, interval string) *unstructured.Unstructured {
		h := protectHarness(t)
		in := protectInput()
		in.Class.Provisioner, in.Class.Interval = provisioner, interval
		obj := (&run{Executor: h.exec, in: in, group: group}).classObject()
		return obj
	}
	t.Run("everything exists the same", func(t *testing.T) {
		h := protectHarness(t, existingClass(driver, "1h"), replicationOf("data", wire.StatePrimary, true, testClassName))
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireOK(resp, res)
		require.Equal(t, wire.OutcomeExists, res.Claims[0].Outcome)
		require.Empty(t, h.writes())
	})
	t.Run("a class of that name with another interval", func(t *testing.T) {
		h := protectHarness(t, existingClass(driver, "2h"))
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireRefused(resp, res, wire.CodeConflict)
	})
	t.Run("a class of that name with another provisioner", func(t *testing.T) {
		h := protectHarness(t, existingClass("other.rbd.csi.ceph.com", "1h"))
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireRefused(resp, res, wire.CodeConflict)
	})
	t.Run("a class of that name with another secret", func(t *testing.T) {
		h := protectHarness(t)
		in := protectInput()
		in.Class.SecretName = "other-provisioner-secret"
		h = protectHarness(t, (&run{Executor: h.exec, in: in, group: group}).classObject())
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireRefused(resp, res, wire.CodeConflict)
	})
	t.Run("a class of that name with another secret namespace", func(t *testing.T) {
		h := protectHarness(t)
		in := protectInput()
		in.Class.SecretNamespace = "other-ceph"
		h = protectHarness(t, (&run{Executor: h.exec, in: in, group: group}).classObject())
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireRefused(resp, res, wire.CodeConflict)
	})
	t.Run("a class of that name with another mirroring mode", func(t *testing.T) {
		obj := existingClass(driver, "1h")
		require.NoError(t, unstructured.SetNestedField(obj.Object, "journal", "spec", "parameters", wire.ReplicationParamMirroringMode))
		h := protectHarness(t, obj)
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireRefused(resp, res, wire.CodeConflict)
	})
	t.Run("a replication that is not Cefiro's", func(t *testing.T) {
		h := protectHarness(t, replication("data", wire.StatePrimary, false))
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireRefused(resp, res, wire.CodeNotCefiro)
	})
	t.Run("a replication of Cefiro's with another state", func(t *testing.T) {
		h := protectHarness(t, replication("data", wire.StateSecondary, true))
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		h.requireRefused(resp, res, wire.CodeConflict)
	})
	t.Run("a mapping that is not Cefiro's", func(t *testing.T) {
		other := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "csi.ceph.io/v1", "kind": "ClientProfileMapping",
			"metadata": map[string]any{"name": wire.MappingName(group), "namespace": cephNS}, "spec": map[string]any{}}}
		h := protectHarness(t, other)
		in := protectInput("data")
		in.Mapping = &wire.MappingInput{Name: wire.MappingName(group), Namespace: cephNS, LocalClientProfile: "a", RemoteClientProfile: "b", PoolIDs: [][2]int{{1, 1}}}
		resp, res := h.do(request(wire.ActionProtect, in))
		h.requireRefused(resp, res, wire.CodeNotCefiro)
	})
	t.Run("a mapping of another name", func(t *testing.T) {
		h := protectHarness(t)
		in := protectInput()
		in.Mapping = &wire.MappingInput{Name: "default", Namespace: cephNS, LocalClientProfile: "a", RemoteClientProfile: "b", PoolIDs: [][2]int{{1, 1}}}
		resp, res := h.do(request(wire.ActionProtect, in))
		h.requireRefused(resp, res, wire.CodeInvalidRequest)
	})
}

// A mapping of Cefiro's that differs is updated, and one that is the same is not written.
func TestProtectUpdatesOnlyAMappingOfCefirosThatDiffers(t *testing.T) {
	in := protectInput()
	in.Mapping = &wire.MappingInput{Name: wire.MappingName(group), Namespace: cephNS, LocalClientProfile: "a", RemoteClientProfile: "b", PoolIDs: [][2]int{{1, 2}}}
	mine := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "csi.ceph.io/v1", "kind": "ClientProfileMapping",
		"metadata": map[string]any{"name": wire.MappingName(group), "namespace": cephNS}, "spec": mappingSpec(*in.Mapping)}}
	mine.SetLabels(wire.CefiroLabels(group))

	h := protectHarness(t, mine.DeepCopy())
	resp, res := h.do(request(wire.ActionProtect, in))
	h.requireOK(resp, res)
	require.Equal(t, []string{"create volumereplicationclasses"}, h.writes())

	in.Mapping.PoolIDs = [][2]int{{1, 2}, {5, 6}}
	h = protectHarness(t, mine.DeepCopy())
	resp, res = h.do(request(wire.ActionProtect, in))
	h.requireOK(resp, res)
	require.Equal(t, []string{"create volumereplicationclasses", "update clientprofilemappings"}, h.writes())
}

// Criterion 36: protect reads the claim and its volume live and refuses a
// claim that is not the stored one, not bound, or not of the class's RBD driver.
func TestProtectRefusesAClaimThatIsNotTheStoredRBDOne(t *testing.T) {
	foreignPV := protectedVolume()
	foreignPV.Spec.CSI.Driver = "other.csi.example.com"
	otherDriverPV := protectedVolume()
	otherDriverPV.Spec.CSI.Driver = "other.rbd.csi.ceph.com"
	badHandle := protectedVolume()
	badHandle.Spec.CSI.VolumeHandle = handle("99999999-2222-4333-8444-555555555555")
	cases := []struct {
		name  string
		typed []runtime.Object
		in    func(*wire.Input)
		code  string
	}{
		{"claim recreated", []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)}, func(in *wire.Input) { in.Claims[0].ClaimUID = "old" }, wire.CodeUIDMismatch},
		{"claim without a UID", []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)}, func(in *wire.Input) { in.Claims[0].ClaimUID = "" }, wire.CodeUIDMismatch},
		{"claim absent", nil, func(*wire.Input) {}, wire.CodeUIDMismatch},
		{"volume of another driver", []runtime.Object{boundClaim("data", "pvc-data"), foreignPV}, func(*wire.Input) {}, wire.CodeDriverNotOwn},
		{"volume of another RBD driver", []runtime.Object{boundClaim("data", "pvc-data"), otherDriverPV}, func(*wire.Input) {}, wire.CodeDriverNotOwn},
		{"handle that does not name the image", []runtime.Object{boundClaim("data", "pvc-data"), badHandle}, func(*wire.Input) {}, wire.CodeHandleMismatch},
		{"claim not bound", []runtime.Object{func() runtime.Object { c := boundClaim("data", ""); c.Status.Phase = "Pending"; return c }()}, func(*wire.Input) {}, wire.CodeClaimConflict},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.typed)
			in := protectInput("data")
			tc.in(&in)
			resp, res := h.do(request(wire.ActionProtect, in))
			h.requireRefused(resp, res, tc.code)
		})
	}
}

// Criterion 36: unprotect deletes by UID precondition, only Cefiro's.
func TestUnprotectDeletesByUIDOnlyCefirosReplications(t *testing.T) {
	claims := func(uid string) wire.Input {
		return wire.Input{Claims: []wire.ClaimInput{{Name: "data", ReplicationUID: uid}}}
	}
	t.Run("deleted by the UID the request names", func(t *testing.T) {
		h := newHarness(t, nil, replication("data", wire.StatePrimary, true))
		resp, res := h.do(request(wire.ActionUnprotect, claims("repl-uid-data")))
		h.requireOK(resp, res)
		require.Equal(t, wire.OutcomeDeleted, res.Claims[0].Outcome)
		var preconditioned bool
		for _, a := range h.dyn.Actions() {
			if d, ok := a.(ktesting.DeleteActionImpl); ok {
				preconditioned = d.DeleteOptions.Preconditions != nil && d.DeleteOptions.Preconditions.UID != nil && string(*d.DeleteOptions.Preconditions.UID) == "repl-uid-data"
			}
		}
		require.True(t, preconditioned, "the delete carries the UID precondition")
	})
	t.Run("absent", func(t *testing.T) {
		h := newHarness(t, nil)
		resp, res := h.do(request(wire.ActionUnprotect, claims("x")))
		h.requireOK(resp, res)
		require.Equal(t, wire.OutcomeAbsent, res.Claims[0].Outcome)
		require.Empty(t, h.writes())
	})
	t.Run("not Cefiro's", func(t *testing.T) {
		h := newHarness(t, nil, replication("data", wire.StatePrimary, false))
		resp, res := h.do(request(wire.ActionUnprotect, claims("repl-uid-data")))
		h.requireRefused(resp, res, wire.CodeNotCefiro)
	})
	t.Run("another UID", func(t *testing.T) {
		h := newHarness(t, nil, replication("data", wire.StatePrimary, true))
		resp, res := h.do(request(wire.ActionUnprotect, claims("recreated")))
		h.requireRefused(resp, res, wire.CodeUIDMismatch)
	})
	t.Run("no UID named", func(t *testing.T) {
		h := newHarness(t, nil, replication("data", wire.StatePrimary, true))
		resp, res := h.do(request(wire.ActionUnprotect, claims("")))
		h.requireRefused(resp, res, wire.CodeUIDMismatch)
	})
}

// Criterion 17: the CRD of the CSI operator types the pool IDs of a mapping as
// strings, so the spec writes strings. The test reads the CRD of the bundled
// release, so the shape cannot drift from it again.
func TestMappingSpecFollowsTheBundledCRD(t *testing.T) {
	bundlePath := os.Getenv("CEFIRO_ROOK_CSI_BUNDLE")
	if bundlePath == "" {
		t.Skip("set CEFIRO_ROOK_CSI_BUNDLE to verify against a Rook CSI bundle manifest")
	}
	bundle, err := os.ReadFile(bundlePath)
	require.NoError(t, err)
	block := regexp.MustCompile(`(?s)blockPoolIdMapping:\n(.*?)\n\s+localClientProfile:`).FindSubmatch(bundle)
	require.NotNil(t, block, "the bundle's ClientProfileMapping no longer has blockPoolIdMapping")
	require.Contains(t, string(block[1]), "type: string", "the CRD no longer types the pool IDs as strings")
	require.NotContains(t, string(block[1]), "integer")

	pairs := mappingSpec(wire.MappingInput{PoolIDs: [][2]int{{7, 12}}})["mappings"].([]any)[0].(map[string]any)["blockPoolIdMapping"].([]any)
	for _, pair := range pairs {
		for _, id := range pair.([]any) {
			require.IsType(t, "", id)
		}
	}
}

// Criterion 17: a mapping an earlier build stored with integer IDs is not the
// same as the one the strings describe, so protect rewrites it; one that holds
// the strings is left alone.
func TestProtectRewritesAMappingStoredWithIntegers(t *testing.T) {
	in := protectInput()
	in.Mapping = &wire.MappingInput{Name: wire.MappingName(group), Namespace: cephNS, LocalClientProfile: "a", RemoteClientProfile: "b", PoolIDs: [][2]int{{1, 2}}}
	stored := func(ids []any) *unstructured.Unstructured {
		o := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "csi.ceph.io/v1", "kind": "ClientProfileMapping",
			"metadata": map[string]any{"name": wire.MappingName(group), "namespace": cephNS},
			"spec":     map[string]any{"mappings": []any{map[string]any{"localClientProfile": "a", "remoteClientProfile": "b", "blockPoolIdMapping": []any{ids}}}}}}
		o.SetLabels(wire.CefiroLabels(group))
		return o
	}

	h := protectHarness(t, stored([]any{int64(1), int64(2)}))
	resp, res := h.do(request(wire.ActionProtect, in))
	h.requireOK(resp, res)
	require.Equal(t, []string{"create volumereplicationclasses", "update clientprofilemappings"}, h.writes())
	updated := h.dynamicGet(mappingGVR, cephNS, wire.MappingName(group))
	mappings, _, _ := unstructured.NestedSlice(updated.Object, "spec", "mappings")
	require.Equal(t, []any{[]any{"1", "2"}}, mappings[0].(map[string]any)["blockPoolIdMapping"])

	h = protectHarness(t, stored([]any{"1", "2"}))
	resp, res = h.do(request(wire.ActionProtect, in))
	h.requireOK(resp, res)
	require.Equal(t, []string{"create volumereplicationclasses"}, h.writes())
}

// Criterion 4 and 17: the refusal of the API server for the mapping is shown to
// the operator whole when it fits, and cut at a whole word with an ellipsis when
// it does not, never in the middle of the sentence that names the type.
func TestAMappingTheAPIServerRefusesKeepsItsReasonWhole(t *testing.T) {
	in := protectInput("data")
	in.Mapping = &wire.MappingInput{Name: wire.MappingName(group), Namespace: cephNS, LocalClientProfile: "a", RemoteClientProfile: "b", PoolIDs: [][2]int{{1, 2}, {3, 4}}}
	reason := `ClientProfileMapping.csi.ceph.io "` + wire.MappingName(group) + `" is invalid: [spec.mappings[0].blockPoolIdMapping[0][0]: Invalid value: "integer": ` +
		`spec.mappings[0].blockPoolIdMapping[0][0] in body must be of type string: "integer", spec.mappings[0].blockPoolIdMapping[0][1]: Invalid value: "integer": ` +
		`spec.mappings[0].blockPoolIdMapping[0][1] in body must be of type string: "integer"]`
	h := protectHarness(t)
	h.dyn.PrependReactor("create", "clientprofilemappings", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New(reason)
	})
	_, res := h.do(request(wire.ActionProtect, in))
	require.Equal(t, wire.CodeKubernetesFailure, res.Code)
	require.Equal(t, "Cannot write the client profile mapping: "+reason, res.Message)
	require.Less(t, len(res.Message), 512)
}

// A class that appears between the plan and the create is ours only when it is the same class: protect re-reads it
// instead of announcing "created" over another interval's class.
func TestProtectRereadsAClassThatAppearedAfterThePlan(t *testing.T) {
	for _, tc := range []struct {
		interval string
		ok       bool
	}{{"1h", true}, {"2h", false}} {
		h := protectHarness(t)
		other := protectInput()
		other.Class.Interval = tc.interval
		obj := (&run{Executor: h.exec, in: other, group: group}).classObject()
		h.dyn.PrependReactor("create", "volumereplicationclasses", func(ktesting.Action) (bool, runtime.Object, error) {
			require.NoError(t, h.dyn.Tracker().Add(obj))
			return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{}, obj.GetName())
		})
		resp, res := h.do(request(wire.ActionProtect, protectInput("data")))
		if tc.ok {
			h.requireOK(resp, res)
			require.Contains(t, res.Prepared, "class "+testClassName+" exists")
		} else {
			require.True(t, resp.GetNotStarted(), resp.GetError())
			require.Equal(t, wire.CodeConflict, res.Code, res.Message)
			require.NotContains(t, h.writes(), "create volumereplications")
		}
	}
}

func TestTruncateCutsAtAWholeWordWithAnEllipsis(t *testing.T) {
	require.Equal(t, "short", truncate("short", 400))
	long := strings.Repeat("word ", 200)
	got := truncate(long, 100)
	require.LessOrEqual(t, len(got), 100)
	require.True(t, strings.HasSuffix(got, "word..."), got)
	// A multi-byte character is never split.
	multi := strings.Repeat("é", 300)
	got = truncate(multi, 101)
	require.LessOrEqual(t, len(got), 101)
	require.True(t, utf8.ValidString(got))
	require.True(t, strings.HasSuffix(got, "..."))
	// With no space near the cut, the cut is where the limit puts it.
	require.Equal(t, strings.Repeat("a", 7)+"...", truncate(strings.Repeat("a", 50), 10))
}

// Criterion 17: a group protected by an earlier build keeps its class of the legacy name cefiro-rbd-<interval>:
// protect reads it, and accepts it when it is the same class, without renaming or deleting it.
func TestProtectKeepsAClassOfTheLegacyName(t *testing.T) {
	legacy := protectInput("data")
	legacy.Class.Name = wire.LegacyClassName("1h")
	h := protectHarness(t)
	obj := (&run{Executor: h.exec, in: legacy, group: group}).classObject()
	h = protectHarness(t, obj, replicationOf("data", wire.StatePrimary, true, wire.LegacyClassName("1h")))
	resp, res := h.do(request(wire.ActionProtect, legacy))
	h.requireOK(resp, res)
	require.Equal(t, wire.OutcomeExists, res.Claims[0].Outcome)
	require.Empty(t, h.writes(), "the legacy class is read, never rewritten")
}

// Criterion 17 (audit 2026-11-18 A010, review): groups an earlier build protected share the legacy class of their
// interval whatever their secrets, so a legacy class is judged by the earlier rule, provisioner and interval only. A
// legacy class created by group A with secret A is used by group B, whose StorageClass names secret B, and the result
// warns that the class names another secret; the hashed name keeps the full comparison, and a legacy class of
// another interval is still a conflict.
func TestProtectUsesASharedLegacyClassWithAnotherSecretAndWarns(t *testing.T) {
	groupA := protectInput()
	groupA.Class.Name, groupA.Class.SecretName, groupA.Class.SecretNamespace = wire.LegacyClassName("1h"), "secret-a", "ns-a"
	groupB := protectInput("data")
	groupB.Class.Name = wire.LegacyClassName("1h")

	h := protectHarness(t)
	obj := (&run{Executor: h.exec, in: groupA, group: group}).classObject()
	h = protectHarness(t, obj)
	resp, res := h.do(request(wire.ActionProtect, groupB))
	h.requireOK(resp, res)
	require.Contains(t, res.Prepared, "class "+wire.LegacyClassName("1h")+" exists")
	warned := false
	for _, line := range res.Prepared {
		if strings.Contains(line, "ns-a/secret-a") && strings.Contains(line, cephNS+"/rook-csi-rbd-provisioner") {
			warned = true
		}
	}
	require.True(t, warned, "the secret mismatch is said: %v", res.Prepared)
	require.Contains(t, h.writes(), "create volumereplications")

	// The hashed name keeps the full comparison: the same mismatch under it is a conflict.
	hashedA := groupA
	hashedA.Class = &wire.ClassInput{Name: testClassName, Interval: "1h", Provisioner: driver, SecretName: "secret-a", SecretNamespace: "ns-a"}
	h = protectHarness(t)
	obj = (&run{Executor: h.exec, in: hashedA, group: group}).classObject()
	h = protectHarness(t, obj)
	resp, res = h.do(request(wire.ActionProtect, protectInput("data")))
	require.True(t, resp.GetNotStarted(), resp.GetError())
	require.Equal(t, wire.CodeConflict, res.Code, res.Message)

	// A legacy class of another interval is still a conflict.
	otherInterval := groupA
	otherInterval.Class = &wire.ClassInput{Name: wire.LegacyClassName("1h"), Interval: "2h", Provisioner: driver, SecretName: "secret-a", SecretNamespace: "ns-a"}
	h = protectHarness(t)
	obj = (&run{Executor: h.exec, in: otherInterval, group: group}).classObject()
	h = protectHarness(t, obj)
	resp, res = h.do(request(wire.ActionProtect, groupB))
	require.True(t, resp.GetNotStarted(), resp.GetError())
	require.Equal(t, wire.CodeConflict, res.Code, res.Message)
}
