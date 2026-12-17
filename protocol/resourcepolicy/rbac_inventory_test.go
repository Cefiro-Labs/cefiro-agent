package resourcepolicy

import (
	"cmp"
	"maps"
	"slices"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/specgolden"

	"github.com/stretchr/testify/require"
)

// restartKinds are written by the payload whose handler fixes the kind
// (docs/specs/kubernetes-writes.md, Inventory, and criterion 15): the restart
// annotation patch of an apps/v1 workload. The reclaim policy lookup is a
// read (docs/specs/agent-data-scope.md, criterion 15); a PersistentVolume's
// reclaim policy is changed by update_resource_request.
var restartKinds = []groupKind{{appsGroup, "Deployment"}, {appsGroup, "DaemonSet"}, {appsGroup, "StatefulSet"}}

// editorOnlyKinds are the kinds whose writes only the generic editor routes
// make, at least for some verb, which the chart lets those writes reach
// (docs/specs/agent-connection.md, "Writes only the editor routes use"): the
// Rook CRs Cefiro has no feature for, the ceph-csi-operator connection and
// profile CRs, and the create of an ObjectBucket, whose delete and patch are
// the retirement's. A CephRBDMirror left the list with the retirement: its
// create and patch are the rbdmirror wizard's, the setup's and the PATCH
// route's, and its delete is now a feature's too.
// Their verbs are what the editor policy admits less what a feature already
// has, which the agent applies to every editor write. The API sends only the delete (POST
// /agents/{id}/resources/delete) since OD-6 retired the generic apply and
// update routes; the create and patch grants stay until a change retires
// them with the agent side.
var editorOnlyKinds = []groupKind{
	{rookGroup, "CephCOSIDriver"}, {rookGroup, "CephFilesystemMirror"},
	{rookGroup, "CephNFS"}, {rookGroup, "CephNVMeOFGateway"},
	{rookGroup, "CephObjectStoreAccount"},
	{csiGroup, "CephConnection"}, {csiGroup, "ClientProfile"}, {csiGroup, "ClientProfileMapping"},
	{objectBucketGroup, "ObjectBucket"},
}

// inventoryEntry is one kind of testdata/agent_rbac_inventory.json, with the
// Kubernetes resource its RBAC rules name.
type inventoryEntry struct {
	Group    string   `json:"group"`
	Kind     string   `json:"kind"`
	Resource string   `json:"resource"`
	Verbs    []string `json:"verbs,omitempty"`
}

type rbacInventory struct {
	// Feature is every write a feature payload makes.
	Feature []inventoryEntry `json:"feature"`
	// EditorOnly is every write only the generic editor routes make.
	EditorOnly []inventoryEntry `json:"editor_only"`
	// Readable is every kind ListResources may list (CanRead).
	Readable []inventoryEntry `json:"readable"`
}

// inventoryOf turns {kind: verbs} into sorted entries.
func inventoryOf(verbs map[groupKind][]string) []inventoryEntry {
	out := make([]inventoryEntry, 0, len(verbs))
	for gk, vs := range verbs {
		var sorted []string
		if vs != nil {
			sorted = slices.Compact(slices.Sorted(slices.Values(vs)))
		}
		out = append(out, inventoryEntry{Group: gk.group, Kind: gk.kind, Resource: resourceOf(gk.kind), Verbs: sorted})
	}
	slices.SortFunc(out, func(a, b inventoryEntry) int {
		return cmp.Or(cmp.Compare(a.Group, b.Group), cmp.Compare(a.Resource, b.Resource))
	})
	return out
}

// resourceOf is the resource name RBAC rules use for kind: its lower-case
// plural, as Kubernetes and the bundled CRDs name it (CephNFS: cephnfses,
// CephNVMeOFGateway: cephnvmeofgateways, Endpoints: endpoints).
func resourceOf(kind string) string {
	r := strings.ToLower(kind)
	switch {
	case r == "endpoints":
		return r
	case strings.HasSuffix(r, "s"):
		return r + "es"
	case strings.HasSuffix(r, "y") && !strings.ContainsRune("aeiou", rune(r[len(r)-2])):
		return r[:len(r)-1] + "ies"
	}
	return r + "s"
}

// featureWrites derives the verbs each feature payload needs from the write
// scope's kind sets: a manifest kind is created and patched (server-side
// apply creates a missing object and patches an existing one; create-only
// creates it and then migrates its ownership with a JSON patch), a patch kind
// patched, a guarded or name-only delete kind deleted, and a Pod also patched
// (the guarded force delete strips its finalizers).
func featureWrites() map[groupKind][]string {
	verbs := map[groupKind][]string{}
	add := func(kinds []groupKind, vs ...string) {
		for _, gk := range kinds {
			verbs[gk] = append(verbs[gk], vs...)
		}
	}
	keys := func(set map[groupKind]bool) []groupKind { return slices.Collect(maps.Keys(set)) }
	add(keys(commandManifestKinds), "create", "patch")
	add(keys(commandPatchKinds), "patch")
	add(keys(guardedDeleteKinds), "delete")
	add(keys(nameOnlyDeleteKinds), "delete")
	// The retirement of an unrecoverable cluster deletes every retirement
	// kind and patches Rook's finalizer off one that stays Terminating
	// (docs/specs/cluster-retirement.md): the three kinds no other feature
	// deletes, and the ObjectBucket and the CephClient no other feature
	// patches, come from it.
	add(keys(retirementGatedDeleteKinds), "delete")
	for _, k := range RetirementKinds() {
		add([]groupKind{{k.Group, k.Kind}}, "patch")
	}
	add([]groupKind{{coreGroup, "Pod"}}, "patch")
	add(restartKinds, "patch")
	return verbs
}

// editorVerbs is what the generic editor routes may do to gk, judged as the
// agent judges an editor write: the editor policy (ValidateEditorWrite) and
// the write scope (ValidateCommandScope), outside the reserved namespaces.
func editorVerbs(t *testing.T, gk groupKind) []string {
	t.Helper()
	editor := v1.WriteOrigin_WRITE_ORIGIN_EDITOR
	admits := func(cmd *v1.Command) bool {
		w, ok := KubernetesWrite(cmd)
		require.True(t, ok)
		return ValidateEditorWrite(w) == nil && ValidateCommandScope(cmd, testScope) == nil
	}
	apiVersion := "v1"
	if gk.group != "" {
		apiVersion = gk.group + "/v1"
	}
	var verbs []string
	if admits(&v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{
		Yaml: doc(apiVersion, gk.kind, "rook-ceph", "spec: {}\n"), Origin: editor}}}) {
		verbs = append(verbs, "create", "patch")
	}
	if admits(&v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
		Group: gk.group, ApiVersion: "v1", Kind: gk.kind, Namespace: "rook-ceph", Name: "x", PatchType: "merge", PatchData: `{"spec":{}}`, Origin: editor}}}) {
		verbs = append(verbs, "patch")
	}
	if admits(&v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{
		Group: gk.group, ApiVersion: "v1", Kind: gk.kind, Namespace: "rook-ceph", Name: "x", Origin: editor}}}) {
		verbs = append(verbs, "delete")
	}
	return verbs
}

// Spec: docs/specs/agent-connection.md, criterion 60. testdata/
// agent_rbac_inventory.json is the Kubernetes access this policy admits: the
// writes features send, derived from the write scope's kind sets; the writes
// only the generic editor routes make, for the kinds no feature writes, as
// the editor policy admits them; and the kinds ListResources may list. The
// chart test test_rbac_matches_policy_inventory
// (tests/unit/test_helm_agent_hardening.py) checks the chart's RBAC, the
// spec's editor-only table and BASE_CLUSTER_WRITES against it, so the chart,
// the policy and the spec are no longer three hand-kept lists.
func TestAgentRBACInventoryMatchesPolicy(t *testing.T) {
	feature := featureWrites()
	editorOnly := map[groupKind][]string{}
	for _, gk := range editorOnlyKinds {
		// A feature may write a kind with fewer verbs than the editor admits (an
		// ObjectBucket is deleted and patched by the retirement and created only
		// by the editor routes): the editor-only verbs are the ones no feature has.
		verbs := slices.DeleteFunc(editorVerbs(t, gk), func(v string) bool { return slices.Contains(feature[gk], v) })
		require.NotEmpty(t, verbs, "%s has no write only the editor makes: it is not editor-only, or the editor policy refuses it", describeKind(gk.group, gk.kind))
		editorOnly[gk] = verbs
	}
	listable := map[groupKind][]string{}
	for group, kinds := range readable {
		for kind := range kinds {
			listable[groupKind{group, kind}] = nil
		}
	}
	got := rbacInventory{Feature: inventoryOf(feature), EditorOnly: inventoryOf(editorOnly), Readable: inventoryOf(listable)}

	// If the agent's Kubernetes access changed, the chart test must follow.
	specgolden.Check(t, "agent_rbac_inventory.json", got)
}
