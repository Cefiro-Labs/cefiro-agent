package resourcepolicy

import (
	"errors"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: rados-namespaces-and-subvolume-groups criteria 9, 10, 71, 73, 109 and 116.

const forceAnnotation = "annotations:\n    rook.io/force-deletion: \"true\"\n"

func forcedDoc(kind string) string {
	return "apiVersion: ceph.rook.io/v1\nkind: " + kind + "\nmetadata:\n  name: x\n  namespace: rook-ceph\n  " + forceAnnotation + "spec: {}\n"
}

func genericApply(yaml string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml}}}
}

func genericPatch(kind, data, patchType string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
		Group: "ceph.rook.io", ApiVersion: "v1", Kind: kind, Namespace: "rook-ceph", Name: "x", PatchType: patchType, PatchData: data}}}
}

func TestCommandScopeAdmitsThePartitionKindsInFeaturePayloads(t *testing.T) {
	for _, kind := range []string{"CephBlockPoolRadosNamespace", "CephFilesystemSubVolumeGroup"} {
		for name, cmd := range map[string]*v1.Command{
			"create wizard manifest": create(doc("ceph.rook.io/v1", kind, "rook-ceph", "spec: {}\n")),
			"patch":                  patch("ceph.rook.io", kind, "rook-ceph", "merge", `{"spec":{"quota":{"bytes":1}}}`),
			"guarded delete":         guardedDelete("ceph.rook.io", kind, "rook-ceph", false),
		} {
			assert.NoError(t, ValidateCommandScope(cmd, testScope), kind+" "+name)
		}
		assert.True(t, RequiresManagedMutation("ceph.rook.io", kind), kind)
		assert.True(t, CanRead("ceph.rook.io", "v1", kind), kind)
	}
}

// A CephClient is created and changed by no feature payload. Its one write is
// the retirement of an unrecoverable cluster: a guarded delete and the removal
// of Rook's own finalizer, which the agent runs only behind the live gate that
// proves the cluster dead (criterion 109; docs/specs/kubernetes-writes.md,
// criterion 88).
func TestCommandScopeAdmitsACephClientOnlyInARetirement(t *testing.T) {
	finalizer := RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "cephclient.ceph.rook.io"})
	for name, cmd := range map[string]*v1.Command{
		"create":                   create(doc("ceph.rook.io/v1", "CephClient", "rook-ceph", "spec: {}\n")),
		"apply":                    apply(doc("ceph.rook.io/v1", "CephClient", "rook-ceph", "spec: {}\n")),
		"patch":                    patch("ceph.rook.io", "CephClient", "rook-ceph", "merge", `{"spec":{"caps":{}}}`),
		"finalizer list patch":     patch("ceph.rook.io", "CephClient", "rook-ceph", "merge", `{"metadata":{"finalizers":null}}`),
		"name-only delete":         nameOnlyDelete("ceph.rook.io", "CephClient", "rook-ceph", false),
		"forced guarded delete":    guardedDelete("ceph.rook.io", "CephClient", "rook-ceph", true),
		"delete in the agent's ns": guardedDelete("ceph.rook.io", "CephClient", agentNamespace, false),
	} {
		err := ValidateCommandScope(cmd, testScope)
		assert.ErrorIs(t, err, ErrOutsideCommandScope, name)
	}
	assert.NoError(t, ValidateCommandScope(guardedDelete("ceph.rook.io", "CephClient", "rook-ceph", false), testScope))
	assert.NoError(t, ValidateCommandScope(patch("ceph.rook.io", "CephClient", "rook-ceph", "json", finalizer), testScope))
	// Both are the agent's live gate's, never a delete route's or the plain patch handler's.
	assert.True(t, RetirementGatedDelete("ceph.rook.io", "CephClient"))
	assert.False(t, guardedDeleteKinds[groupKind{rookGroup, "CephClient"}])
	assert.False(t, commandPatchKinds[groupKind{rookGroup, "CephClient"}])
	_, retirement := ParseRetirementFinalizerPatch("ceph.rook.io", "CephClient", "x", "json", finalizer)
	assert.True(t, retirement)
}

func TestGenericDeleteRefusesAPartitionAndACephClient(t *testing.T) {
	for _, kind := range []string{"CephBlockPoolRadosNamespace", "CephFilesystemSubVolumeGroup", "CephClient", "CephFilesystem", "CephBlockPool"} {
		err := ValidateGenericDeletion("ceph.rook.io", kind)
		require.Error(t, err, kind)
		assert.ErrorIs(t, err, ErrManagedMutation, kind)
	}
	assert.NoError(t, ValidateGenericDeletion("ceph.rook.io", "CephNFS"))
}

func TestSetsRookForceDeletion(t *testing.T) {
	obj := func(v any) map[string]any {
		return map[string]any{"metadata": map[string]any{"annotations": map[string]any{RookForceDeletionAnnotation: v}}}
	}
	assert.True(t, SetsRookForceDeletion(obj("true")))
	assert.False(t, SetsRookForceDeletion(obj("false")))
	assert.True(t, SetsRookForceDeletion(obj("True")))
	assert.True(t, SetsRookForceDeletion(obj(" TRUE ")))
	assert.False(t, SetsRookForceDeletion(obj(nil)))
	assert.False(t, SetsRookForceDeletion(map[string]any{"metadata": map[string]any{}}))
	assert.False(t, SetsRookForceDeletion(nil))
}

func TestForceDeletionAnnotationIsRefusedInEveryRookPayload(t *testing.T) {
	cmds := map[string]*v1.Command{}
	for _, kind := range []string{"CephBlockPoolRadosNamespace", "CephFilesystemSubVolumeGroup", "CephBlockPool", "CephObjectStore"} {
		cmds["feature create "+kind] = create(forcedDoc(kind))
		cmds["feature apply "+kind] = apply(forcedDoc(kind))
		cmds["editor apply "+kind] = genericApply(forcedDoc(kind))
		cmds["feature merge patch "+kind] = patch("ceph.rook.io", kind, "rook-ceph", "merge", `{"metadata":{"annotations":{"rook.io/force-deletion":"true"}}}`)
	}
	cmds["editor merge patch"] = genericPatch("CephBlockPool", `{"metadata":{"annotations":{"rook.io/force-deletion":"true"}}}`, "merge")
	cmds["editor strategic patch"] = genericPatch("CephNFS", `{"metadata":{"annotations":{"rook.io/force-deletion":"true"}}}`, "strategic")
	cmds["editor json patch pointer"] = genericPatch("CephBlockPool", `[{"op":"add","path":"/metadata/annotations/rook.io~1force-deletion","value":"true"}]`, "json")
	cmds["editor json patch parent"] = genericPatch("CephBlockPool", `[{"op":"add","path":"/metadata/annotations","value":{"rook.io/force-deletion":"true"}}]`, "json")
	cmds["editor json patch metadata"] = genericPatch("CephBlockPool", `[{"op":"replace","path":"/metadata","value":{"annotations":{"rook.io/force-deletion":"true"}}}]`, "json")
	for name, cmd := range cmds {
		err := ValidateCommandScope(cmd, testScope)
		require.Error(t, err, name)
		assert.True(t, errors.Is(err, ErrOutsideCommandScope), name)
	}
}

// Rook compares the value without regard to case, and a JSON Patch copy or move gives the object
// the annotation without naming a value: every spelling and every route is refused.
func TestForceDeletionSpellingsAndCopyMoveAreRefused(t *testing.T) {
	cmds := map[string]*v1.Command{
		"merge True":         genericPatch("CephBlockPool", `{"metadata":{"annotations":{"rook.io/force-deletion":"True"}}}`, "merge"),
		"merge padded":       genericPatch("CephBlockPool", `{"metadata":{"annotations":{"rook.io/force-deletion":" true "}}}`, "merge"),
		"json add TRUE":      genericPatch("CephBlockPool", `[{"op":"add","path":"/metadata/annotations/rook.io~1force-deletion","value":"TRUE"}]`, "json"),
		"json copy pointer":  genericPatch("CephBlockPool", `[{"op":"add","path":"/metadata/labels/x","value":"true"},{"op":"copy","from":"/metadata/labels/x","path":"/metadata/annotations/rook.io~1force-deletion"}]`, "json"),
		"json move pointer":  genericPatch("CephFilesystem", `[{"op":"move","from":"/metadata/labels/x","path":"/metadata/annotations/rook.io~1force-deletion"}]`, "json"),
		"json copy map":      genericPatch("CephBlockPool", `[{"op":"copy","from":"/spec","path":"/metadata/annotations"}]`, "json"),
		"json copy metadata": genericPatch("CephBlockPool", `[{"op":"copy","from":"/spec","path":"/metadata"}]`, "json"),
		"agent copy pointer": patch("ceph.rook.io", "CephBlockPoolRadosNamespace", "rook-ceph", "json", `[{"op":"copy","from":"/metadata/labels/x","path":"/metadata/annotations/rook.io~1force-deletion"}]`),
		"manifest True":      create(strings.Replace(forcedDoc("CephFilesystemSubVolumeGroup"), `"true"`, `"True"`, 1)),
	}
	for name, cmd := range cmds {
		err := ValidateCommandScope(cmd, testScope)
		require.Error(t, err, name)
		assert.True(t, errors.Is(err, ErrOutsideCommandScope), name)
	}
	// A copy into labels, and the annotation removal, stay admitted.
	for name, cmd := range map[string]*v1.Command{
		"copy into labels": genericPatch("CephBlockPool", `[{"op":"copy","from":"/metadata/name","path":"/metadata/labels/n"}]`, "json"),
		"remove":           genericPatch("CephBlockPool", `[{"op":"remove","path":"/metadata/annotations/rook.io~1force-deletion"}]`, "json"),
	} {
		assert.NoError(t, ValidateCommandScope(cmd, testScope), name)
	}
}

func TestForceDeletionRemovalAndOtherGroupsAreAdmitted(t *testing.T) {
	for name, cmd := range map[string]*v1.Command{
		"merge patch nulls it":    patch("ceph.rook.io", "CephBlockPool", "rook-ceph", "merge", `{"metadata":{"annotations":{"rook.io/force-deletion":null}}}`),
		"json patch removes it":   genericPatch("CephBlockPool", `[{"op":"remove","path":"/metadata/annotations/rook.io~1force-deletion"}]`, "json"),
		"editor patch false":      genericPatch("CephBlockPool", `{"metadata":{"annotations":{"rook.io/force-deletion":"false"}}}`, "merge"),
		"manifest without it":     create(doc("ceph.rook.io/v1", "CephBlockPoolRadosNamespace", "rook-ceph", "spec: {}\n")),
		"another group's pattern": apply("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: x\n  namespace: apps\n  " + forceAnnotation),
	} {
		assert.NoError(t, ValidateCommandScope(cmd, testScope), name)
	}
}

// The generic editor policy refuses the apply and patch of a block pool or filesystem: an editor write would skip
// the dedicated routes' mirroring, force-annotation, data pool and pool name gates (criterion 116).
func TestEditorWriteRefusesABlockPoolOrFilesystemApplyAndPatch(t *testing.T) {
	editorPatch := func(kind, data, patchType string) Write {
		return Write{Origin: originEditor, Effect: EffectPatch, Patch: genericPatch(kind, data, patchType).GetGenericUpdateResourceRequest()}
	}
	for name, w := range map[string]Write{
		"pool mirroring off":      editorPatch("CephBlockPool", `{"spec":{"mirroring":{"enabled":false}}}`, "merge"),
		"pool mirroring removed":  editorPatch("CephBlockPool", `[{"op":"remove","path":"/spec/mirroring"}]`, "json"),
		"pool rename":             editorPatch("cephblockpool", `{"spec":{"name":".rgw.root"}}`, "merge"),
		"filesystem data pools":   editorPatch("CephFilesystem", `{"spec":{"dataPools":[{"name":"a"}]}}`, "merge"),
		"filesystem pool removed": editorPatch("CEPHFILESYSTEM", `[{"op":"remove","path":"/spec/dataPools/1"}]`, "json"),
		"pool apply":              {Origin: originEditor, Effect: EffectApply, Manifest: doc("ceph.rook.io/v1", "CephBlockPool", "rook-ceph", "spec:\n  mirroring:\n    enabled: false\n")},
		"filesystem apply":        {Origin: originEditor, Effect: EffectApply, Manifest: doc("ceph.rook.io/v1", "CephFilesystem", "rook-ceph", "spec:\n  dataPools: []\n")},
	} {
		assert.ErrorIs(t, ValidateEditorWrite(w), ErrManagedMutation, name)
	}
	// A pool or filesystem of another group is not Rook's.
	assert.NoError(t, ValidateGenericPatch("example.com", "CephBlockPool", "merge", `{"spec":{}}`))
}

// The agent's generic editor policy refuses every CephClient write; the chart
// grants delete and patch for the retirement of an unrecoverable cluster alone.
func TestEditorWriteRefusesACephClient(t *testing.T) {
	for name, w := range map[string]Write{
		"apply":  {Origin: originEditor, Effect: EffectApply, Manifest: doc("ceph.rook.io/v1", "CephClient", "rook-ceph", "spec: {}\n")},
		"create": {Origin: originEditor, Effect: EffectCreate, Manifest: doc("ceph.rook.io/v1", "CephClient", "rook-ceph", "spec: {}\n")},
		"delete": {Origin: originEditor, Effect: EffectDelete, Delete: &v1.DeleteResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephClient", Namespace: "rook-ceph", Name: "x"}},
		"patch":  {Origin: originEditor, Effect: EffectPatch, Patch: genericPatch("CephClient", `{"spec":{"caps":{}}}`, "merge").GetGenericUpdateResourceRequest()},
	} {
		assert.ErrorIs(t, ValidateEditorWrite(w), ErrManagedMutation, name)
	}
}
