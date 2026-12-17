package resourcepolicy

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// The admin operations exceptions of the write scope
// (docs/specs/kubernetes-writes.md, Rules; docs/specs/rgw-admin-operations.md).
// Cefiro's admin operations user lives in the agent's own namespace, which the
// scope otherwise reserves. Its create, identity-guarded capability patch and
// guarded delete are allowed there. The two CephObjectStore paths the
// enable writes are bound to the bootstrap's exact forms. All of it holds
// whatever the chart value objectStorage.adminOps.enabled says (D73).

const (
	adminUserDisplayName = "Cefiro admin operations"
	allowListPath        = "/spec/allowUsersInNamespaces"
	annotationsPath      = "/metadata/annotations"
	adminMarkPath        = annotationsPath + "/cefiro.io~1admin-operations-user"
	resourceVersionPath  = "/metadata/resourceVersion"
)

// NeedsAgentNamespace reports a command whose write scope depends on the
// agent's own namespace: the enable's CephObjectStore patch, its create of the
// admin operations user, and the delete of that user. The API does not know the
// namespace; the sender asks the agent for the one it advertises and judges the
// command with it. Without it these commands are refused, never exempted.
func NeedsAgentNamespace(cmd *v1.Command) bool {
	w, ok := KubernetesWrite(cmd)
	if !ok || w.Origin != originFeature {
		return false
	}
	switch w.Effect {
	case EffectPatch:
		r := w.Patch
		return r != nil && r.GetGroup() == rookGroup && ((isKind(r.GetKind(), agentwire.CephObjectStoreKind) && patchTouchesAdminPaths(r.GetPatchType(), r.GetPatchData())) ||
			(isKind(r.GetKind(), agentwire.CephObjectStoreUserKind) && strings.HasSuffix(r.GetName(), rgwadmin.AdminUserSuffix)))
	case EffectCreate:
		return strings.Contains(w.Manifest, agentwire.CephObjectStoreUserKind) && strings.Contains(w.Manifest, rgwadmin.AdminUserLabel)
	case EffectDelete:
		d := w.Delete
		return d != nil && d.GetGroup() == rookGroup && isKind(d.GetKind(), agentwire.CephObjectStoreUserKind) && strings.HasSuffix(d.GetName(), rgwadmin.AdminUserSuffix)
	}
	return false
}

func patchTouchesAdminPaths(patchType, data string) bool {
	if patchType != "json" {
		return touchesAdminPathsObject(data)
	}
	ops, err := DecodeJSONPatch(data)
	if err != nil {
		return true
	}
	for _, op := range ops {
		// `from` exists only on move and copy: an absent one is not the document root.
		if touchesAdminPath(op.Path) || ((op.Op == "move" || op.Op == "copy") && touchesAdminPath(op.From)) {
			return true
		}
	}
	return false
}

// UsableAdminOpsNamespace reports whether an agent namespace can hold the admin
// operations users of a store in storeNamespace: a DNS-1123 label that is not
// "*", not a Kubernetes system namespace and not the store's own.
func UsableAdminOpsNamespace(agentNamespace, storeNamespace string) bool {
	if !dns1123Label(agentNamespace) || systemNamespaces[agentNamespace] {
		return false
	}
	return agentNamespace != storeNamespace
}

// adminUserManifestAllowed reports whether manifest is exactly one admin
// operations user document in the agent's namespace.
func adminUserManifestAllowed(manifest string, scope CommandScope) bool {
	if scope.AgentNamespace == "" {
		return false
	}
	docs, err := manifestDocuments(manifest)
	if err != nil || len(docs) != 1 {
		return false
	}
	return adminUserDocument(docs[0], scope.AgentNamespace)
}

func onlyKeys(m map[string]any, keys ...string) bool {
	if len(m) != len(keys) {
		return false
	}
	for _, k := range keys {
		if _, ok := m[k]; !ok {
			return false
		}
	}
	return true
}

func adminUserDocument(obj map[string]any, agentNamespace string) bool {
	if !onlyKeys(obj, "apiVersion", "kind", "metadata", "spec") ||
		obj["apiVersion"] != "ceph.rook.io/v1" || obj["kind"] != agentwire.CephObjectStoreUserKind {
		return false
	}
	metadata, _ := obj["metadata"].(map[string]any)
	spec, _ := obj["spec"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	if !onlyKeys(metadata, "name", "namespace", "labels") || metadata["namespace"] != agentNamespace ||
		!onlyKeys(labels, "app.kubernetes.io/managed-by", rgwadmin.AdminUserLabel) ||
		labels["app.kubernetes.io/managed-by"] != "cefiro" || labels[rgwadmin.AdminUserLabel] != "true" {
		return false
	}
	store, _ := spec["store"].(string)
	clusterNS, _ := spec["clusterNamespace"].(string)
	if !onlyKeys(spec, "store", "clusterNamespace", "displayName", "capabilities") || !dns1123Label(store) ||
		metadata["name"] != rgwadmin.AdminUserName(store) || !dns1123Label(clusterNS) ||
		spec["displayName"] != adminUserDisplayName {
		return false
	}
	caps, _ := spec["capabilities"].(map[string]any)
	if caps["users"] != "read, write" || caps["metadata"] != "read" {
		return false
	}
	// With object-storage-v5 the user also holds zone read (the multisite read, criterion 343), with
	// object-storage-v6 buckets read and usage read next to it (the bucket usage and traffic, D117 and D118), and with
	// object-storage-v7 buckets read and write and ratelimit read and write (docs/specs/object-buckets.md, criterion
	// 25); an API of an earlier wave creates it without. No other combination is admitted.
	return onlyKeys(caps, "users", "metadata") ||
		(onlyKeys(caps, "users", "metadata", "zone") && caps["zone"] == "read") ||
		(onlyKeys(caps, "users", "metadata", "zone", "buckets", "usage") && caps["zone"] == "read" &&
			caps["buckets"] == "read" && caps["usage"] == "read") ||
		(onlyKeys(caps, "users", "metadata", "zone", "buckets", "usage", "ratelimit") && caps["zone"] == "read" &&
			caps["buckets"] == "read, write" && caps["usage"] == "read" && caps["ratelimit"] == "read, write")
}

// adminUserDeleteAllowed reports the guarded delete of an admin operations user
// in the agent's namespace.
func adminUserDeleteAllowed(group, kind, namespace, name string, force bool, scope CommandScope) bool {
	return !force && scope.AgentNamespace != "" && namespace == scope.AgentNamespace &&
		group == rookGroup && isKind(kind, agentwire.CephObjectStoreUserKind) &&
		strings.HasSuffix(name, rgwadmin.AdminUserSuffix)
}

// validatePatchAdminOperations binds a CephObjectStore patch that writes
// spec.allowUsersInNamespaces or the cefiro.io/admin-operations-user annotation
// to the forms of the enable and the disable; every other way to write either
// path is outside the scope.
func validatePatchAdminOperations(group, kind, name, patchType, data string, scope CommandScope) error {
	if group != rookGroup || !isKind(kind, agentwire.CephObjectStoreKind) {
		return nil
	}
	ops, err := DecodeJSONPatch(data)
	if patchType != "json" || err != nil {
		if patchType == "json" || touchesAdminPathsObject(data) {
			return fmt.Errorf("patch of %s writes a path reserved to admin operations: %w", kind, ErrOutsideCommandScope)
		}
		return nil
	}
	tested := false
	for _, op := range ops {
		if op.Op == "test" {
			if op.Path == resourceVersionPath {
				tested = true
			}
			continue
		}
		fromTouches := (op.Op == "move" || op.Op == "copy") && touchesAdminPath(op.From)
		if !touchesAdminPath(op.Path) && !fromTouches {
			continue
		}
		if !adminPatchOpAllowed(op, name, tested, ops, scope) {
			return fmt.Errorf("patch of %s writes a path reserved to admin operations: %w", kind, ErrOutsideCommandScope)
		}
	}
	return nil
}

// touchesAdminPath reports a pointer on, above or below one of the two paths.
func touchesAdminPath(pointer string) bool {
	return pointerOverlaps(pointer, allowListPath) || pointerOverlaps(pointer, adminMarkPath)
}

func pointerOverlaps(pointer, target string) bool {
	return pointer == target || strings.HasPrefix(pointer, target+"/") || strings.HasPrefix(target, pointer+"/")
}

func adminPatchOpAllowed(op JSONPatchOperation, name string, tested bool, all []JSONPatchOperation, scope CommandScope) bool {
	ns := scope.AgentNamespace
	if ns == "" {
		return false
	}
	mark := ns + "/" + rgwadmin.AdminUserName(name)
	switch {
	case op.Op == "add" && op.Path == allowListPath+"/-":
		return jsonEquals(op.Value, ns)
	case op.Op == "add" && op.Path == allowListPath:
		return tested && jsonEquals(op.Value, []string{ns})
	case op.Op == "add" && op.Path == adminMarkPath:
		return jsonEquals(op.Value, mark)
	case op.Op == "add" && op.Path == annotationsPath:
		return tested && jsonEquals(op.Value, map[string]string{"cefiro.io/admin-operations-user": mark})
	case op.Op == "remove" && op.Path == adminMarkPath:
		return markTestedBefore(op, all, mark)
	}
	return false
}

func markTestedBefore(remove JSONPatchOperation, all []JSONPatchOperation, mark string) bool {
	for _, op := range all {
		if op.Op == "remove" && op.Path == remove.Path {
			return false
		}
		if op.Op == "test" && op.Path == adminMarkPath && jsonEquals(op.Value, mark) {
			return true
		}
	}
	return false
}

func jsonEquals(raw json.RawMessage, want any) bool {
	var got any
	if json.Unmarshal(raw, &got) != nil {
		return false
	}
	var expected any
	b, _ := json.Marshal(want)
	_ = json.Unmarshal(b, &expected)
	return reflect.DeepEqual(got, expected)
}

// touchesAdminPathsObject reads a merge or strategic merge patch: it touches the
// paths when spec or metadata is null, spec names allowUsersInNamespaces, or
// metadata.annotations is null or names the annotation.
func touchesAdminPathsObject(data string) bool {
	members, err := DecodePatchObject(data)
	if err != nil {
		return true
	}
	var spec, metadata any
	if raw, ok := members["spec"]; ok {
		_ = json.Unmarshal(raw, &spec)
		m, isMap := spec.(map[string]any)
		if !isMap {
			return true
		}
		if _, has := m["allowUsersInNamespaces"]; has {
			return true
		}
	}
	if raw, ok := members["metadata"]; ok {
		_ = json.Unmarshal(raw, &metadata)
		m, isMap := metadata.(map[string]any)
		if !isMap {
			return true
		}
		if ann, has := m["annotations"]; has {
			am, isMap := ann.(map[string]any)
			if !isMap {
				return true
			}
			if _, has := am[rgwadmin.AdminOperationsAnnotation]; has {
				return true
			}
		}
	}
	return false
}

// adminUserCapsPatchAllowed admits a fixed v5, v6 or v7 capability spec for the
// named admin user in the agent's namespace. The same merge patch must include
// the UID and resourceVersion selected by the API.
func adminUserCapsPatchAllowed(group, kind, namespace, name, patchType, data string, scope CommandScope) bool {
	if scope.AgentNamespace == "" || namespace != scope.AgentNamespace || group != rookGroup || !isKind(kind, agentwire.CephObjectStoreUserKind) ||
		!strings.HasSuffix(name, rgwadmin.AdminUserSuffix) || len(name) <= len(rgwadmin.AdminUserSuffix) || patchType != "merge" {
		return false
	}
	canonical, err := CanonicalPatch(patchType, data)
	if err != nil {
		return false
	}
	return GuardedAdminCapsBody(canonical)
}

// GuardedAdminCapsBody recognizes the complete canonical patch, including both Kubernetes preconditions.
func GuardedAdminCapsBody(canonical string) bool {
	var guarded struct {
		Metadata struct {
			UID     string `json:"uid"`
			Version string `json:"resourceVersion"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(canonical), &guarded); err != nil || guarded.Metadata.UID == "" || guarded.Metadata.Version == "" {
		return false
	}
	for _, body := range []string{rgwadmin.AdminUserCapsPatch, rgwadmin.AdminUserCapsPatchV6, rgwadmin.AdminUserCapsPatchV7} {
		if canonical == rgwadmin.GuardedAdminCapsPatch(body, guarded.Metadata.UID, guarded.Metadata.Version) {
			return true
		}
	}
	return false
}
