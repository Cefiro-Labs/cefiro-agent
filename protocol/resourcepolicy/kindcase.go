package resourcepolicy

import "strings"

// isKind compares kinds without case: the cluster's REST mapper also resolves
// a lowercase kind ("cephcluster") to the resource, so an exact-case policy
// would be skipped by spelling alone.
func isKind(kind, want string) bool { return strings.EqualFold(kind, want) }

// podSpecPath looks a workload kind up without case, like the cluster's REST
// mapper does, so a lowercase kind cannot skip the host-access rule.
func podSpecPath(group, kind string) ([]string, bool) {
	for gk, path := range podSpecPaths {
		if gk.group == group && strings.EqualFold(gk.kind, kind) {
			return path, true
		}
	}
	return nil, false
}

// canonicalKind returns the spelling in names that kind matches without case,
// or kind itself, so a switch or map key on it cannot be skipped by spelling.
func canonicalKind(kind string, names ...string) string {
	for _, name := range names {
		if isKind(kind, name) {
			return name
		}
	}
	return kind
}
