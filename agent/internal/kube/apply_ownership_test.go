package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	kt "k8s.io/client-go/testing"
)

// docs/specs/kubernetes-writes.md, criterion 51: the agent's creates and
// patches record its ownership as cefiro-storage-agent/Update, which Kubernetes
// treats as another manager than its cefiro-storage-agent/Apply. The agent moves only
// that ownership of its own to its Apply manager, pinned to the object it
// created or read, and never anyone else's. The apiserver's side of it is
// proven by TestWriteOwnershipWithKubeAPIServer (envtest).

const ownUpdateConflict = `conflict with "cefiro-storage-agent" using v1`

func ownUpdateEntry(fields string) metav1.ManagedFieldsEntry {
	return metav1.ManagedFieldsEntry{Manager: fieldManagerName, Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "v1",
		FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(fields)}
}

// applyConflict is the apiserver's answer to an unforced apply that conflicts,
// with one cause per conflicting field (managedfields NewConflictError).
func applyConflict(managers ...string) error {
	causes := []metav1.StatusCause{}
	for _, manager := range managers {
		causes = append(causes, metav1.StatusCause{Type: metav1.CauseTypeFieldManagerConflict, Message: manager, Field: ".data.a"})
	}
	return k8serrors.NewApplyConflict(causes, "Apply failed")
}

func configMapObject(uid, version string, managedFields ...metav1.ManagedFieldsEntry) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "cfg", "namespace": "rook-ceph"}, "data": map[string]any{"a": "1"}}}
	obj.SetUID(types.UID(uid))
	obj.SetResourceVersion(version)
	obj.SetManagedFields(managedFields)
	return obj
}

const configMapManifest = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg\n  namespace: rook-ceph\ndata:\n  a: \"2\"\n"

// migrationOps decodes an ownership migration patch and checks what it may
// touch: it tests the UID and resourceVersion first, and otherwise replaces
// only managedFields (and the resourceVersion it tested).
func migrationOps(t *testing.T, patch kt.PatchActionImpl, uid, version string) []metav1.ManagedFieldsEntry {
	t.Helper()
	require.Equal(t, types.JSONPatchType, patch.GetPatchType())
	require.Equal(t, fieldManagerName, patch.GetPatchOptions().FieldManager)
	require.Nil(t, patch.GetPatchOptions().Force)
	var ops []struct {
		Op    string          `json:"op"`
		Path  string          `json:"path"`
		Value json.RawMessage `json:"value"`
	}
	require.NoError(t, json.Unmarshal(patch.GetPatch(), &ops))
	require.GreaterOrEqual(t, len(ops), 3)
	require.Equal(t, "test", ops[0].Op)
	require.Equal(t, "/metadata/uid", ops[0].Path)
	require.JSONEq(t, `"`+uid+`"`, string(ops[0].Value))
	require.Equal(t, "test", ops[1].Op)
	require.Equal(t, "/metadata/resourceVersion", ops[1].Path)
	require.JSONEq(t, `"`+version+`"`, string(ops[1].Value))
	var entries []metav1.ManagedFieldsEntry
	for _, op := range ops[2:] {
		require.Equal(t, "replace", op.Op)
		switch op.Path {
		case "/metadata/managedFields":
			require.NoError(t, json.Unmarshal(op.Value, &entries))
		case "/metadata/resourceVersion":
			require.JSONEq(t, `"`+version+`"`, string(op.Value))
		default:
			t.Fatalf("the migration may only replace managedFields, not %s", op.Path)
		}
	}
	return entries
}

func patchActions(client interface{ Actions() []kt.Action }) []kt.PatchActionImpl {
	var out []kt.PatchActionImpl
	for _, action := range client.Actions() {
		if patch, ok := action.(kt.PatchActionImpl); ok {
			out = append(out, patch)
		}
	}
	return out
}

func TestCreateOnlyMigratesOwnershipToApply(t *testing.T) {
	rm, client := newTestResourceManager(t, bundleMapper)
	// Kubernetes records a Create as the creator's Update operation.
	client.PrependReactor("create", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
		created := action.(kt.CreateActionImpl).GetObject().(*unstructured.Unstructured).DeepCopy()
		created.SetUID("created-uid")
		created.SetResourceVersion("5")
		created.SetManagedFields([]metav1.ManagedFieldsEntry{ownUpdateEntry(`{"f:data":{".":{},"f:a":{}}}`)})
		return true, created, nil
	})
	client.PrependReactor("patch", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
		migrated := configMapObject("created-uid", "6")
		return true, migrated, nil
	})

	results, err := rm.CreateManifest(context.Background(), []byte(configMapManifest))
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Empty(t, results[0].Error)
	patches := patchActions(client)
	require.Len(t, patches, 1, "every created object gets one ownership migration")
	entries := migrationOps(t, patches[0], "created-uid", "5")
	require.Len(t, entries, 1)
	require.Equal(t, fieldManagerName, entries[0].Manager)
	require.Equal(t, metav1.ManagedFieldsOperationApply, entries[0].Operation, "the created fields belong to the agent's Apply manager")
	require.JSONEq(t, `{"f:data":{".":{},"f:a":{}}}`, entries[0].FieldsV1.GetRawString())

	// The object handed on (to the CSI ownership patch) is the migrated one,
	// so that patch tests the version the migration left.
	obj := configMapObject("", "")
	obj.SetManagedFields(nil)
	created, err := rm.createObject(context.Background(), obj)
	require.NoError(t, err)
	require.Equal(t, "6", created.GetResourceVersion())
}

func TestSelfOnlyConflictMigratesThenApplies(t *testing.T) {
	for name, cause := range map[string]string{
		"the agent's update ownership":        ownUpdateConflict,
		"the agent's timestamped ownership":   ownUpdateConflict + " at 2026-10-06T10:00:00Z",
		"two fields of the agent's ownership": ownUpdateConflict,
	} {
		t.Run(name, func(t *testing.T) {
			live := configMapObject("live-uid", "7", ownUpdateEntry(`{"f:data":{".":{},"f:a":{}}}`),
				metav1.ManagedFieldsEntry{Manager: "rook-operator", Operation: metav1.ManagedFieldsOperationUpdate, APIVersion: "v1",
					FieldsType: "FieldsV1", FieldsV1: metav1.NewFieldsV1(`{"f:metadata":{"f:labels":{"f:x":{}}}}`)})
			rm, client := newTestResourceManager(t, bundleMapper)
			causes := []string{cause}
			if name == "two fields of the agent's ownership" {
				causes = append(causes, ownUpdateConflict)
			}
			var migrated atomic.Bool
			client.PrependReactor("get", "configmaps", func(kt.Action) (bool, runtime.Object, error) {
				return true, live.DeepCopy(), nil
			})
			client.PrependReactor("patch", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
				patch := action.(kt.PatchActionImpl)
				switch {
				case patch.GetPatchType() == types.JSONPatchType:
					migrated.Store(true)
					return true, configMapObject("live-uid", "8"), nil
				case len(patch.GetPatchOptions().DryRun) > 0 && !migrated.Load():
					return true, nil, applyConflict(causes...)
				}
				return true, configMapObject("live-uid", "9"), nil
			})

			results, err := rm.ApplyManifest(context.Background(), []byte(configMapManifest))
			require.NoError(t, err)
			require.Len(t, results, 1)
			require.Empty(t, results[0].Error)

			var sequence []string
			for _, action := range client.Actions() {
				step := action.GetVerb()
				if patch, ok := action.(kt.PatchActionImpl); ok {
					step = string(patch.GetPatchType())
					if len(patch.GetPatchOptions().DryRun) > 0 {
						step += " dry-run"
					}
				}
				sequence = append(sequence, step)
			}
			require.Equal(t, []string{string(types.ApplyPatchType) + " dry-run", "get", string(types.JSONPatchType),
				string(types.ApplyPatchType) + " dry-run", string(types.ApplyPatchType)}, sequence)
			patches := patchActions(client)
			entries := migrationOps(t, patches[1], "live-uid", "7")
			require.Len(t, entries, 2, "another manager's entry is kept as it was")
			require.Equal(t, fieldManagerName, entries[0].Manager)
			require.Equal(t, metav1.ManagedFieldsOperationApply, entries[0].Operation)
			require.Equal(t, live.GetManagedFields()[1], entries[1])
			for _, patch := range patches {
				require.Equal(t, fieldManagerName, patch.GetPatchOptions().FieldManager)
				require.Nil(t, patch.GetPatchOptions().Force)
			}
		})
	}
}

func TestForeignManagerConflictWritesNothing(t *testing.T) {
	for name, conflict := range map[string]error{
		"another manager":               applyConflict(`conflict with "helm" using v1`),
		"the agent and another manager": applyConflict(ownUpdateConflict, `conflict with "helm" using v1`),
		"another applier":               applyConflict(`conflict with "rook-operator"`),
		"the agent on a subresource":    applyConflict(`conflict with "cefiro-storage-agent" with subresource "status" using v1`),
		"a look-alike manager":          applyConflict(`conflict with "cefiro-storage-agent-old" using v1`),
		"a manager quoting the agent":   applyConflict(`conflict with "x\" conflict with \"cefiro-storage-agent\" using v1"`),
		"a conflict without causes":     k8serrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, "cfg", nil),
	} {
		t.Run(name, func(t *testing.T) {
			live := configMapObject("live-uid", "7", ownUpdateEntry(`{"f:data":{".":{},"f:a":{}}}`))
			rm, client := newTestResourceManager(t, bundleMapper, live)
			var mu sync.Mutex
			writes := 0
			client.PrependReactor("patch", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
				patch := action.(kt.PatchActionImpl)
				if patch.GetPatchType() == types.ApplyPatchType && len(patch.GetPatchOptions().DryRun) > 0 {
					return true, nil, conflict
				}
				mu.Lock()
				writes++
				mu.Unlock()
				return true, live, nil
			})

			results, err := rm.ApplyManifest(context.Background(), []byte(configMapManifest))
			require.Error(t, err)
			require.Nil(t, results)
			require.Contains(t, err.Error(), "nothing was applied")
			require.Zero(t, writes, "no migration and no apply")
			for _, action := range client.Actions() {
				require.Equal(t, "patch", action.GetVerb(), "not even a read for a migration")
			}
		})
	}
}

// Criterion 51, per bundle: the migration runs only when every document's
// dry-run passed or failed on the agent's own Update ownership alone. One
// document conflicting with another manager, or failing to decode, refuses the
// bundle before any read or migration, also of the documents whose only
// conflict is the agent's own. A bundle that does not decode is refused before
// its dry-runs too (criterion 57), so only the decode failure is reported.
func TestMixedBundleRefusedBeforeAnyMigration(t *testing.T) {
	const second = "---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: other\n  namespace: rook-ceph\ndata:\n  b: \"2\"\n"
	for name, tc := range map[string]struct {
		manifest string
		reported string // the failure the refusal names
		dryRuns  bool
	}{
		"another manager's conflict": {configMapManifest + second, "ConfigMap/cfg", true},
		"a decode error":             {configMapManifest + "---\nkind: [\n", "failed to decode document", false},
	} {
		manifest := tc.manifest
		t.Run(name, func(t *testing.T) {
			rm, client := newTestResourceManager(t, bundleMapper)
			var mu sync.Mutex
			writes := 0
			client.PrependReactor("patch", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
				patch := action.(kt.PatchActionImpl)
				if patch.GetPatchType() == types.ApplyPatchType && len(patch.GetPatchOptions().DryRun) > 0 {
					if patch.GetName() == "other" {
						return true, nil, applyConflict(`conflict with "helm" using v1`)
					}
					return true, nil, applyConflict(ownUpdateConflict)
				}
				mu.Lock()
				writes++
				mu.Unlock()
				return true, configMapObject("live-uid", "8"), nil
			})

			results, err := rm.ApplyManifest(context.Background(), []byte(manifest))
			require.Error(t, err)
			require.Nil(t, results)
			require.Contains(t, err.Error(), "nothing was applied")
			require.Contains(t, err.Error(), tc.reported)
			var notStarted *NotStartedError
			require.ErrorAs(t, err, &notStarted, "only dry-runs, if anything, were sent")
			require.Zero(t, writes, "no migration of the self-only document and no apply")
			for _, action := range client.Actions() {
				require.Equal(t, "patch", action.GetVerb(), "not even a read for a migration")
			}
			if !tc.dryRuns {
				require.Empty(t, client.Actions(), "an undecodable bundle is refused before its dry-runs")
			}
		})
	}
}

// pinLost is the apiserver's answer to a JSON patch whose test failed: the
// object changed after the agent read it (422, apiserver patch.go).
func pinLost() error {
	return k8serrors.NewGenericServerResponse(422, "", schema.GroupResource{}, "", "testing value /metadata/resourceVersion failed: test failed", 0, false)
}

// Criterion 51: a migration that loses its pin to another writer reads the
// object again and retries pinned to that read, up to three attempts, never on
// another object; then the document fails with a clear error and nothing is
// applied.
func TestOwnershipMigrationRetriesAfterALostRace(t *testing.T) {
	for name, tc := range map[string]struct {
		lost     int    // migrations that lose their pin
		reread   string // UID the re-reads return
		applied  bool
		failure  string
		attempts int
	}{
		"one lost race":     {lost: 1, reread: "live-uid", applied: true, attempts: 2},
		"two lost races":    {lost: 2, reread: "live-uid", applied: true, attempts: 3},
		"every race lost":   {lost: 3, reread: "live-uid", failure: "the object changed during the ownership migration; retry", attempts: 3},
		"replaced meantime": {lost: 1, reread: "replacement-uid", failure: "was replaced during the ownership migration; retry", attempts: 1},
	} {
		t.Run(name, func(t *testing.T) {
			rm, client := newTestResourceManager(t, bundleMapper)
			var mu sync.Mutex
			reads, migrations := 0, 0
			migrated := false
			client.PrependReactor("get", "configmaps", func(kt.Action) (bool, runtime.Object, error) {
				mu.Lock()
				defer mu.Unlock()
				reads++
				uid := "live-uid"
				if reads > 1 {
					uid = tc.reread
				}
				return true, configMapObject(uid, fmt.Sprint(6+reads), ownUpdateEntry(`{"f:data":{".":{},"f:a":{}}}`)), nil
			})
			client.PrependReactor("patch", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
				mu.Lock()
				defer mu.Unlock()
				patch := action.(kt.PatchActionImpl)
				switch {
				case patch.GetPatchType() == types.JSONPatchType:
					migrations++
					if migrations <= tc.lost {
						return true, nil, pinLost()
					}
					migrated = true
					return true, configMapObject("live-uid", "20"), nil
				case len(patch.GetPatchOptions().DryRun) > 0 && !migrated:
					return true, nil, applyConflict(ownUpdateConflict)
				}
				return true, configMapObject("live-uid", "21"), nil
			})

			results, err := rm.ApplyManifest(context.Background(), []byte(configMapManifest))
			if tc.applied {
				require.NoError(t, err)
				require.Len(t, results, 1)
				require.Empty(t, results[0].Error)
			} else {
				require.Error(t, err)
				require.Nil(t, results)
				require.Contains(t, err.Error(), tc.failure)
				require.Contains(t, err.Error(), "nothing was applied")
			}
			var migrationPatches []kt.PatchActionImpl
			applies := 0
			for _, patch := range patchActions(client) {
				switch {
				case patch.GetPatchType() == types.JSONPatchType:
					migrationPatches = append(migrationPatches, patch)
				case len(patch.GetPatchOptions().DryRun) == 0:
					applies++
				}
			}
			require.Len(t, migrationPatches, tc.attempts)
			for i, patch := range migrationPatches {
				migrationOps(t, patch, "live-uid", fmt.Sprint(7+i)) // each attempt pinned to its own read
			}
			require.Equal(t, map[bool]int{true: 1, false: 0}[tc.applied], applies)
		})
	}
}

// Criteria 5, 6 and 51 on create: a migration that loses its pin right after
// the Create (on a new CRD, the API server's own status writer) reads the
// object again and retries pinned to the created UID. The object handed on is
// then the one the Create returned, so a CSI ownership patch still sees the
// change and refuses; a replacement is never migrated.
func TestCreateOnlyRetriesTheMigrationAfterALostRace(t *testing.T) {
	for name, tc := range map[string]struct {
		reread   string
		attempts int
	}{
		"same object": {reread: "created-uid", attempts: 2},
		"replaced":    {reread: "replacement-uid", attempts: 1},
	} {
		t.Run(name, func(t *testing.T) {
			rm, client := newTestResourceManager(t, bundleMapper)
			client.PrependReactor("create", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
				created := action.(kt.CreateActionImpl).GetObject().(*unstructured.Unstructured).DeepCopy()
				created.SetUID("created-uid")
				created.SetResourceVersion("5")
				created.SetManagedFields([]metav1.ManagedFieldsEntry{ownUpdateEntry(`{"f:data":{".":{},"f:a":{}}}`)})
				return true, created, nil
			})
			client.PrependReactor("get", "configmaps", func(kt.Action) (bool, runtime.Object, error) {
				return true, configMapObject(tc.reread, "6", ownUpdateEntry(`{"f:data":{".":{},"f:a":{}}}`)), nil
			})
			migrations := 0
			client.PrependReactor("patch", "configmaps", func(kt.Action) (bool, runtime.Object, error) {
				migrations++
				if migrations == 1 {
					return true, nil, pinLost()
				}
				return true, configMapObject("created-uid", "7"), nil
			})

			obj := configMapObject("", "")
			obj.SetManagedFields(nil)
			created, err := rm.createObject(context.Background(), obj)
			require.NoError(t, err, "a failed migration leaves the document created")
			require.Equal(t, "5", created.GetResourceVersion(), "the object as created, not as migrated after the change")
			patches := patchActions(client)
			require.Len(t, patches, tc.attempts)
			migrationOps(t, patches[0], "created-uid", "5")
			if tc.attempts > 1 {
				migrationOps(t, patches[1], "created-uid", "6")
			}
		})
	}
}
