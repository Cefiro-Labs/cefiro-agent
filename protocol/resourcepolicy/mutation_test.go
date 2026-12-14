package resourcepolicy

import (
	"errors"
	"testing"
)

func TestGenericMutationCannotBypassManagedGuards(t *testing.T) {
	for _, r := range [][2]string{{"ceph.rook.io", "CephCluster"}, {"", "PersistentVolume"}, {"snapshot.storage.k8s.io", "VolumeSnapshotContent"}, {"groupsnapshot.storage.k8s.io", "VolumeGroupSnapshotContent"}} {
		if !errors.Is(ValidateGenericMutation(r[0], r[1]), ErrManagedMutation) {
			t.Fatalf("delete allowed %v", r)
		}
		if !errors.Is(ValidateGenericPatch(r[0], r[1], "merge", `{"spec":{}}`), ErrManagedMutation) {
			t.Fatalf("patch allowed %v", r)
		}
		version := "v1"
		if r[0] != "" {
			version = r[0] + "/v1"
		}
		manifest := "apiVersion: " + version + "\nkind: " + r[1] + "\nmetadata:\n  name: test\n"
		if !errors.Is(ValidateGenericManifest(manifest), ErrManagedMutation) {
			t.Fatalf("apply allowed %v", r)
		}
	}
	for _, patch := range []struct{ kind, data string }{{"merge", `{"metadata":{"finalizers":[]}}`}, {"merge", `{"metadata":null}`}, {"json", `[{"op":"remove","path":"/metadata/finalizers"}]`}, {"json", `[{"op":"replace","path":"/metadata","value":{}}]`}, {"json", `[{"op":"move","from":"/metadata/finalizers/0","path":"/metadata/labels/x"}]`}} {
		if !errors.Is(ValidateGenericPatch("", "Pod", patch.kind, patch.data), ErrManagedMutation) {
			t.Fatalf("allowed finalizer bypass: %s", patch.data)
		}
	}
	if err := ValidateGenericPatch("apps", "Deployment", "merge", `{"spec":{"replicas":3}}`); err != nil {
		t.Fatal(err)
	}
	if err := ValidateGenericManifest("apiVersion: v1\nkind: List\nitems:\n- apiVersion: ceph.rook.io/v1\n  kind: CephCluster\n  metadata:\n    name: unsafe\n"); !errors.Is(err, ErrManagedMutation) {
		t.Fatalf("nested List bypass: %v", err)
	}
}

func TestStrategicDirectivesCannotRemoveFinalizers(t *testing.T) {
	for _, patch := range []string{
		`{"$patch":"replace","metadata":{"name":"p"}}`,
		`{"metadata":{"$patch":"replace","labels":{}}}`,
		`{"metadata":{"$retainKeys":["labels"],"labels":{}}}`,
		`{"metadata":{"$deleteFromPrimitiveList/finalizers":["kubernetes.io/pvc-protection"]}}`,
	} {
		if !errors.Is(ValidateGenericPatch("", "PersistentVolumeClaim", "strategic", patch), ErrManagedMutation) {
			t.Fatalf("allowed %s", patch)
		}
	}
}
