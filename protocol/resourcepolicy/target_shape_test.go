package resourcepolicy

import (
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Criterion 90 of docs/specs/kubernetes-writes.md: a generic write names its
// target in one spelling, and a spelling the cluster cannot resolve is refused
// as a 400 before anything is sent.
func TestValidateTargetShape(t *testing.T) {
	for name, tc := range map[string]struct{ group, version, kind string }{
		"core":              {"", "v1", "Pod"},
		"no version":        {"", "", "ConfigMap"},
		"apps":              {"apps", "v1", "Deployment"},
		"rook":              {"ceph.rook.io", "v1", "CephCluster"},
		"storage":           {"storage.k8s.io", "v1", "StorageClass"},
		"lowercase kind":    {"storage.k8s.io", "v1", "storageclass"},
		"hyphenated group":  {"snapshot-x.example.com", "v1beta1", "Thing"},
		"long numeric part": {"a1.b2", "v2alpha1", "X"},
	} {
		assert.NoError(t, ValidateTargetShape(tc.group, tc.version, tc.kind), name)
	}
	for name, tc := range map[string]struct{ group, version, kind string }{
		"upper group":       {"Apps", "v1", "Deployment"},
		"mixed case group":  {"Snapshot.Storage.K8s.io", "v1", "VolumeSnapshotClass"},
		"trailing space":    {"snapshot.storage.k8s.io ", "v1", "VolumeSnapshotClass"},
		"leading space":     {" apps", "v1", "Deployment"},
		"group with a path": {"storage.k8s.io/v1", "v1", "StorageClass"},
		"group dash first":  {"-apps", "v1", "Deployment"},
		"group dot last":    {"apps.", "v1", "Deployment"},
		"group underscore":  {"my_group", "v1", "Thing"},
		"group newline":     {"apps\n", "v1", "Deployment"},
		"group too long":    {strings.Repeat("a", 254), "v1", "Thing"},
		"empty kind":        {"", "v1", ""},
		"blank kind":        {"", "v1", "  "},
		"kind trailing":     {"", "v1", "Namespace "},
		"kind leading":      {"", "v1", " Namespace"},
		"kind newline":      {"", "v1", "Namespace\n"},
		"group and version": {"", "storage.k8s.io/v1", "StorageClass"},
		"version space":     {"", "v1 ", "Pod"},
		"version inside":    {"", "v 1", "Pod"},
		"version tab":       {"", "v1\t", "Pod"},
	} {
		err := ValidateTargetShape(tc.group, tc.version, tc.kind)
		require.ErrorIs(t, err, ErrInvalidTarget, name)
		assert.NotErrorIs(t, err, ErrManagedMutation, name+": a malformed target is a 400, not a managed mutation")
	}
}

// The three validators the API route and the agent's write scope share refuse
// the same spellings, whatever the kind: nothing reaches the cluster's REST
// mapper in a form it cannot resolve.
func TestGenericWritesRefuseANonExactTarget(t *testing.T) {
	for name, tc := range map[string]struct{ group, kind string }{
		"class, mixed case group":    {"Snapshot.Storage.K8s.io", "VolumeSnapshotClass"},
		"class, trailing space":      {"snapshot.storage.k8s.io ", "VolumeSnapshotClass"},
		"storage class, upper group": {"STORAGE.K8S.IO", "StorageClass"},
		"managed kind, upper group":  {"Ceph.Rook.Io", "CephCluster"},
		"namespace, kind padded":     {"", "Namespace "},
		"empty kind":                 {"", ""},
		"unmanaged, upper group":     {"Apps", "Deployment"},
	} {
		for op, err := range map[string]error{
			"deletion": ValidateGenericDeletion(tc.group, tc.kind),
			"mutation": ValidateGenericMutation(tc.group, tc.kind),
			"patch":    ValidateGenericPatch(tc.group, tc.kind, "merge", `{"spec":{}}`),
			"manifest": ValidateGenericManifest("apiVersion: " + tc.group + "/v1\nkind: " + strings.TrimSpace(tc.kind) + "\nmetadata:\n  name: x\n"),
		} {
			if op == "manifest" && tc.kind == "" {
				continue // the manifest check names the missing kind itself
			}
			if op == "manifest" && tc.group == "" {
				continue // an empty group is the apiVersion "v1"; covered below
			}
			require.ErrorIs(t, err, ErrInvalidTarget, name+" "+op)
		}
	}
	// A manifest of a core kind with a padded kind never reaches the policy as another kind.
	assert.ErrorIs(t, ValidateGenericMutation("", "Namespace "), ErrInvalidTarget)
	// The exact spellings are judged as before.
	assert.NoError(t, ValidateGenericDeletion("apps", "Deployment"))
	assert.NoError(t, ValidateGenericDeletion("", "ConfigMap"))
	assert.NoError(t, ValidateGenericPatch("apps", "Deployment", "merge", `{"spec":{"replicas":1}}`))
	assert.ErrorIs(t, ValidateGenericDeletion("", "Namespace"), ErrManagedMutation)
	assert.ErrorIs(t, ValidateGenericMutation("ceph.rook.io", "CephCluster"), ErrManagedMutation)
}

// The class refusal stays a 403 for every spelling of the kind in the group the class lives in, and in the
// core group, where no class exists but a request could still be aimed at one by its api_version.
func TestGenericDeleteRefusesAClassWhoseGroupIsNotExact(t *testing.T) {
	for _, group := range []string{"storage.k8s.io", "snapshot.storage.k8s.io"} {
		kind := map[string]string{"storage.k8s.io": "StorageClass", "snapshot.storage.k8s.io": "VolumeSnapshotClass"}[group]
		for _, spelled := range []string{kind, strings.ToLower(kind), strings.ToUpper(kind), strings.ToLower(kind[:1]) + kind[1:]} {
			assert.ErrorIs(t, ValidateGenericDeletion(group, spelled), ErrManagedMutation, group+" "+spelled)
			assert.ErrorIs(t, ValidateGenericDeletion("", spelled), ErrManagedMutation, "core "+spelled)
			// Any other spelling of the group is not one the cluster resolves.
			assert.ErrorIs(t, ValidateGenericDeletion(strings.ToUpper(group), spelled), ErrInvalidTarget, spelled)
			assert.ErrorIs(t, ValidateGenericDeletion(group+" ", spelled), ErrInvalidTarget, spelled)
		}
	}
	// A core ConfigMap is still deletable, and a class of an unrelated group.
	assert.NoError(t, ValidateGenericDeletion("", "ConfigMap"))
	assert.NoError(t, ValidateGenericDeletion("example.com", "StorageClass"))
}

// The agent's editor policy applies the same check, with the request's version, so an editor delete or patch
// that smuggles the group into api_version is refused as not started on the agent too.
func TestEditorWriteRefusesANonExactTarget(t *testing.T) {
	del := func(group, version, kind string) Write {
		return Write{Origin: originEditor, Effect: EffectDelete, Delete: &v1.DeleteResourceRequest{Group: group, ApiVersion: version, Kind: kind, Namespace: "apps", Name: "x"}}
	}
	patch := func(group, version, kind string) Write {
		return Write{Origin: originEditor, Effect: EffectPatch, Patch: &v1.UpdateResourceRequest{Group: group, ApiVersion: version, Kind: kind, Namespace: "apps", Name: "x", PatchType: "merge", PatchData: `{"spec":{}}`}}
	}
	for name, w := range map[string]Write{
		"delete, group in api_version":   del("", "storage.k8s.io/v1", "StorageClass"),
		"delete, upper group":            del("Snapshot.Storage.K8s.io", "v1", "VolumeSnapshotClass"),
		"delete, trailing space":         del("snapshot.storage.k8s.io ", "v1", "VolumeSnapshotClass"),
		"delete, padded kind":            del("apps", "v1", "Deployment "),
		"patch, group in api_version":    patch("", "apps/v1", "Deployment"),
		"patch, upper group":             patch("Apps", "v1", "Deployment"),
		"patch, version with whitespace": patch("apps", "v1 ", "Deployment"),
	} {
		assert.ErrorIs(t, ValidateEditorWrite(w), ErrInvalidTarget, name)
	}
	assert.NoError(t, ValidateEditorWrite(del("apps", "v1", "Deployment")))
	assert.NoError(t, ValidateEditorWrite(patch("apps", "v1", "Deployment")))
	assert.NoError(t, ValidateEditorWrite(del("", "", "ConfigMap")))
	// A feature write is bounded by the write scope, not by the editor policy.
	feature := del("", "storage.k8s.io/v1", "StorageClass")
	feature.Origin = originFeature
	assert.NoError(t, ValidateEditorWrite(feature))
}

// The monitor-specific delete guard applies only to namespaced Rook monitor
// Pods and apps Deployments, including the preferred-version form accepted by discovery.
func TestMonitorDisruptionDeleteScope(t *testing.T) {
	for _, tc := range []struct {
		group, version, kind, namespace, name string
		guarded                               bool
	}{
		{"", "v1", "Pod", "ceph", "rook-ceph-mon-a-123", true},
		{"apps", "v1", "Deployment", "ceph", "rook-ceph-mon-a", true},
		{"apps", "v1", "Pod", "ceph", "rook-ceph-mon-a", false},
		{"", "v1", "Deployment", "ceph", "rook-ceph-mon-a", false},
		{"apps", "v1beta1", "Deployment", "ceph", "rook-ceph-mon-a", true},
		{"apps", "", "Deployment", "ceph", "rook-ceph-mon-a", true},
		{"", "", "Pod", "ceph", "rook-ceph-mon-a-123", true},
		{"", "v1", "Service", "ceph", "rook-ceph-mon-a", false},
		{"", "v1", "Pod", "", "rook-ceph-mon-a", false},
		{"", "v1", "Pod", "ceph", "rook-ceph-mgr-a", false},
	} {
		req := &v1.DeleteResourceRequest{Group: tc.group, ApiVersion: tc.version, Kind: tc.kind, Namespace: tc.namespace, Name: tc.name}
		target, guarded := MonitorDisruptionTarget(&v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: req}})
		require.Equal(t, tc.guarded, guarded, "%+v", tc)
		if guarded {
			require.Equal(t, ManifestTarget{Group: tc.group, Kind: tc.kind, Namespace: tc.namespace, Name: tc.name}, target)
		}
	}
}
