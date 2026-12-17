package resourcepolicy

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
)

// Host access rules of the write scope: the walk of a patch for host-access
// fields (workload kinds and CephObjectStore) and the CephObjectStore manifest
// rule (docs/specs/kubernetes-writes.md, criterion 73).

// hostAccessFields are Pod spec fields that grant host access or another
// account's RBAC; a patch of a workload kind may not name any of them, at any
// depth or JSON-patch path.
var hostAccessFields = map[string]bool{
	"hostNetwork": true, "hostPID": true, "hostIPC": true, "hostPath": true,
	"privileged": true, "capabilities": true, "hostProcess": true,
	"serviceAccountName": true, "serviceAccount": true, "automountServiceAccountToken": true,
}

// validatePatchHostAccess refuses a patch of a workload kind that names a
// host-access field: the manifest rule must not be bypassed by patching an
// existing Deployment. It runs after validatePatchEncoding, so the bytes it
// walks have one reading; it also sees the members an operation ignores,
// which the canonical form drops, so it refuses at least what a walk of that
// form would.
func validatePatchHostAccess(group, kind, data string) error {
	fields := hostAccessFields
	if _, workload := podSpecPath(group, kind); !workload && (group != coreGroup || !isKind(kind, "Pod")) {
		if !objectStoreHostFields.kind(group, kind) {
			return nil
		}
		fields = objectStoreHostFields.fields
	}
	var decoded any
	if err := json.Unmarshal([]byte(data), &decoded); err != nil {
		return fmt.Errorf("patch of %s is not JSON: %w", kind, ErrOutsideCommandScope)
	}
	if namesHostAccess(decoded, fields) {
		return fmt.Errorf("patch of %s touches host access: %w", kind, ErrOutsideCommandScope)
	}
	return nil
}

func namesHostAccess(value any, fields map[string]bool) bool {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if fields[key] || namesHostAccess(child, fields) || (key == "path" || key == "from") && pointerNamesHostAccess(child, fields) {
				return true
			}
		}
	case []any:
		for _, child := range typed {
			if namesHostAccess(child, fields) {
				return true
			}
		}
	}
	return false
}

// pointerNamesHostAccess reports whether a JSON Patch pointer has a segment
// that is one of fields.
func pointerNamesHostAccess(value any, fields map[string]bool) bool {
	path, ok := value.(string)
	if !ok {
		return false
	}
	for _, segment := range strings.Split(path, "/") {
		if fields[strings.ReplaceAll(strings.ReplaceAll(segment, "~1", "/"), "~0", "~")] {
			return true
		}
	}
	return false
}

func validateDocumentNamespace(obj map[string]any, group, kind string, scope CommandScope) error {
	metadata, _ := obj["metadata"].(map[string]any)
	name, _ := metadata["name"].(string)
	namespace, _ := metadata["namespace"].(string)
	if err := validateNamespaceScope(namespace, scope); err != nil {
		return err
	}
	return validateObjectScope(group, kind, namespace, name, scope)
}

// Built-in roles a command never binds: cluster-admin, the aggregated
// user-facing roles, and every system: role.
var builtinRoles = map[string]bool{"cluster-admin": true, "admin": true, "edit": true}

var privilegedRBACVerbs = map[string]bool{"*": true, "escalate": true, "bind": true, "impersonate": true}

func validateRBACDocument(obj map[string]any, kind string, defs manifestDefinitions, scope CommandScope) error {
	kind = canonicalKind(kind, "ClusterRole", "Role", "ClusterRoleBinding", "RoleBinding")
	switch kind {
	case "ClusterRole", "Role":
		return validateRBACRole(obj, kind)
	case "ClusterRoleBinding", "RoleBinding":
		return validateRBACBinding(obj, kind, defs, scope)
	}
	return nil
}

// validateRBACRole refuses an aggregated role and a rule with a privileged
// verb or a wildcard.
func validateRBACRole(obj map[string]any, kind string) error {
	if _, aggregated := obj["aggregationRule"]; aggregated {
		return fmt.Errorf("%s aggregation: %w", kind, ErrOutsideCommandScope)
	}
	rules, _ := obj["rules"].([]any)
	for _, raw := range rules {
		rule, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid %s rule: %w", kind, ErrOutsideCommandScope)
		}
		for _, verb := range stringList(rule["verbs"]) {
			if privilegedRBACVerbs[verb] {
				return fmt.Errorf("%s grants %q: %w", kind, verb, ErrOutsideCommandScope)
			}
		}
		for _, field := range []string{"apiGroups", "resources", "nonResourceURLs"} {
			for _, value := range stringList(rule[field]) {
				if strings.Contains(value, "*") {
					return fmt.Errorf("%s grants wildcard %s: %w", kind, field, ErrOutsideCommandScope)
				}
			}
		}
	}
	return nil
}

// validateRBACBinding refuses a binding of a built-in or undefined role, and
// subjects that are not ServiceAccounts of a namespace in scope.
func validateRBACBinding(obj map[string]any, kind string, defs manifestDefinitions, scope CommandScope) error {
	roleRef, _ := obj["roleRef"].(map[string]any)
	role, _ := roleRef["name"].(string)
	roleKind, _ := roleRef["kind"].(string)
	if protectedRBACName(role) {
		return fmt.Errorf("%s binds built-in role %q: %w", kind, role, ErrOutsideCommandScope)
	}
	refNamespace := ""
	if isKind(roleKind, "Role") {
		refNamespace = documentNamespace(obj, defs.defaultNS)
	}
	if !defs.roles[roleKey(roleKind, refNamespace, role)] {
		return fmt.Errorf("%s binds %s %q, which the manifest does not define: %w", kind, roleKind, role, ErrOutsideCommandScope)
	}
	subjects, _ := obj["subjects"].([]any)
	for _, raw := range subjects {
		subject, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid %s subject: %w", kind, ErrOutsideCommandScope)
		}
		if subjectKind, _ := subject["kind"].(string); subjectKind != "ServiceAccount" {
			return fmt.Errorf("%s binds a %s: %w", kind, subjectKind, ErrOutsideCommandScope)
		}
		namespace, _ := subject["namespace"].(string)
		if err := validateNamespaceScope(namespace, scope); err != nil {
			return err
		}
	}
	return nil
}

// podSpecPaths locates the Pod template of each workload kind.
var podSpecPaths = map[groupKind][]string{
	{appsGroup, "Deployment"}:            {"spec", "template", "spec"},
	{appsGroup, "DaemonSet"}:             {"spec", "template", "spec"},
	{appsGroup, "StatefulSet"}:           {"spec", "template", "spec"},
	{appsGroup, "ReplicaSet"}:            {"spec", "template", "spec"},
	{coreGroup, "ReplicationController"}: {"spec", "template", "spec"},
	{"batch", "Job"}:                     {"spec", "template", "spec"},
	{"batch", "CronJob"}:                 {"spec", "jobTemplate", "spec", "template", "spec"},
	{coreGroup, "PodTemplate"}:           {"template", "spec"},
}

// objectStoreHostFields is the host access a CephObjectStore can render into
// its RGW gateway Pods: the host network and a hostPath volume source in
// spec.gateway.additionalVolumeMounts (docs/specs/kubernetes-writes.md,
// criterion 73). The other fields of hostAccessFields are not part of its
// schema, so a patch naming them is judged by the allowlists, not here.
var objectStoreHostFields = hostFieldRule{
	group: rookGroup, kindName: agentwire.CephObjectStoreKind,
	fields: map[string]bool{"hostNetwork": true, "hostPath": true},
}

type hostFieldRule struct {
	group, kindName string
	fields          map[string]bool
}

func (r hostFieldRule) kind(group, kind string) bool {
	return group == r.group && strings.EqualFold(kind, r.kindName)
}

// validateObjectStoreDocument refuses a CephObjectStore manifest that sets
// spec.gateway.hostNetwork (anything but an explicit false) or names a
// hostPath anywhere in its spec: the manifest side of the same rule.
// The wizard writes hostNetwork: false explicitly as its own protection; the
// rule itself refuses only a value other than false when it is set.
func validateObjectStoreDocument(obj map[string]any, group, kind string) error {
	if !objectStoreHostFields.kind(group, kind) {
		return nil
	}
	spec, _ := obj["spec"].(map[string]any)
	gateway, _ := spec["gateway"].(map[string]any)
	if network, set := gateway["hostNetwork"]; set && network != false {
		return fmt.Errorf("%s: hostNetwork: %w", kind, ErrOutsideCommandScope)
	}
	if namesHostField(spec, "hostPath") {
		return fmt.Errorf("%s: hostPath volume: %w", kind, ErrOutsideCommandScope)
	}
	return nil
}

func namesHostField(value any, name string) bool {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if key == name || namesHostField(child, name) {
				return true
			}
		}
	case []any:
		for _, child := range typed {
			if namesHostField(child, name) {
				return true
			}
		}
	}
	return false
}
