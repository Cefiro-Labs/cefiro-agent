package resourcepolicy

import (
	"errors"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// docs/specs/kubernetes-writes.md, criterion 49: a guard judges the patch
// Kubernetes applies. Kubernetes' JSON Patch library reads exact member names
// and drops the first segment of a pointer without checking that it is empty,
// so a guard that folded case, kept the last of two members or compared an
// unrooted pointer by prefix would admit a finalizer strip it exists to refuse.

// ambiguousPatches have no single reading. Most strip finalizers in
// Kubernetes while a case-folding, last-duplicate-wins or prefix-comparing
// guard reads something harmless.
var ambiguousPatches = map[string]string{
	"op hidden behind a test":       `[{"op":"remove","path":"/metadata/finalizers","Op":"test"}]`,
	"test variant before the op":    `[{"OP":"test","op":"remove","path":"/metadata/finalizers"}]`,
	"path hidden behind a label":    `[{"op":"remove","path":"/metadata/finalizers","PATH":"/metadata/labels/x"}]`,
	"repeated path":                 `[{"op":"remove","path":"/metadata/finalizers","path":"/metadata/labels/x"}]`,
	"unrooted path":                 `[{"op":"remove","path":"x/metadata/finalizers"}]`,
	"unrooted element":              `[{"op":"remove","path":"x/metadata/finalizers/0"}]`,
	"unrooted move source":          `[{"op":"move","from":"x/metadata/finalizers","path":"/metadata/labels/x"}]`,
	"from hidden behind a variant":  `[{"op":"move","from":"/metadata/finalizers","From":"/spec/a","path":"/spec/b"}]`,
	"unknown member":                `[{"op":"remove","path":"/metadata/finalizers","comment":"x"}]`,
	"op outside RFC 6902":           `[{"op":"Remove","path":"/metadata/finalizers"}]`,
	"invalid escape":                `[{"op":"remove","path":"/metadata/finalizers~2"}]`,
	"value variant on a replace":    `[{"op":"replace","path":"/metadata/finalizers","Value":["keep"],"value":[]}]`,
	"repeated member inside value":  `[{"op":"replace","path":"/metadata","value":{"name":"x","finalizers":[],"finalizers":["keep"]}}]`,
	"trailing document after patch": `[{"op":"test","path":"/metadata/name","value":"x"}] [{"op":"remove","path":"/metadata/finalizers"}]`,
}

func TestValidateFinalizerPatchRejectsCaseVariantMembersAndNonRootedPointers(t *testing.T) {
	for name, data := range ambiguousPatches {
		t.Run(name, func(t *testing.T) {
			if err := ValidateFinalizerPatch("json", data); err == nil {
				t.Fatalf("finalizer guard admitted %s", data)
			}
			if err := ValidateGenericPatch("", "ConfigMap", "json", data); err == nil {
				t.Fatalf("generic policy admitted %s", data)
			}
			// The agent's write scope repeats the check for a legacy patch and
			// for both origins of the generic one.
			for _, cmd := range []*v1.Command{
				patch("ceph.rook.io", "CephCluster", "rook-ceph", "json", data),
				{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
					Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephCluster", Namespace: "rook-ceph", Name: "c", PatchType: "json", PatchData: data, Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}}},
			} {
				if err := ValidateCommandScope(cmd, testScope); !errors.Is(err, ErrOutsideCommandScope) {
					t.Fatalf("write scope admitted %s: %v", data, err)
				}
			}
		})
	}
}

// The recovery kinds skip the finalizer rule on the agent (the API gates them
// live), but never the decoding: the API's field allowlist judged one reading,
// so the agent refuses a patch that has another.
func TestCommandScopeRefusesAmbiguousRecoveryPatches(t *testing.T) {
	for name, tc := range map[string]struct{ kind, group, patchType, data string }{
		"reclaim policy behind a test": {"PersistentVolume", "", "json", `[{"op":"replace","path":"/spec/persistentVolumeReclaimPolicy","value":"Delete","Op":"test"}]`},
		"reclaim policy behind a path": {"PersistentVolume", "", "json", `[{"op":"replace","path":"/spec/persistentVolumeReclaimPolicy","value":"Delete","PATH":"/metadata/labels/x"}]`},
		"deletion policy behind a test": {"VolumeSnapshotContent", "snapshot.storage.k8s.io", "json",
			`[{"op":"replace","path":"/spec/deletionPolicy","value":"Delete","Op":"test"}]`},
		"repeated merge member":     {"PersistentVolume", "", "merge", `{"spec":{"claimRef":null},"spec":{"claimRef":{"name":"other"}}}`},
		"merge patch not an object": {"PersistentVolume", "", "merge", `null`},
	} {
		t.Run(name, func(t *testing.T) {
			if err := ValidateCommandScope(patch(tc.group, tc.kind, "", tc.patchType, tc.data), testScope); !errors.Is(err, ErrOutsideCommandScope) {
				t.Fatalf("write scope admitted %s: %v", tc.data, err)
			}
		})
	}
}

// A repeated member at any depth of a merge or strategic patch has no single
// reading either.
func TestValidateFinalizerPatchRejectsRepeatedMergeMembers(t *testing.T) {
	for _, data := range []string{
		`{"metadata":{"finalizers":null},"metadata":{"labels":{}}}`,
		`{"metadata":{"labels":{"a":"1","a":"2"}}}`,
		`{"spec":{"template":{"spec":{"hostNetwork":false,"hostNetwork":true}}}}`,
	} {
		for _, patchType := range []string{"merge", "strategic"} {
			if err := ValidateFinalizerPatch(patchType, data); err == nil {
				t.Fatalf("%s patch %s admitted", patchType, data)
			}
		}
	}
}
