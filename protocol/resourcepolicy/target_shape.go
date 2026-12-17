package resourcepolicy

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/usererror"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

// ErrInvalidTarget refuses a write whose target is not named in the one
// spelling the cluster's REST mapper resolves (docs/specs/kubernetes-writes.md,
// criterion 90). It is a plain bad request, not a managed mutation: the route
// answers 400 and sends nothing.
var ErrInvalidTarget = usererror.New("the target of a write must name its group, version and kind exactly")

// validVersion is the rule of CanRead for the wire field api_version: a bare
// version ("v1") or nothing, never a "group/version" and never white space.
func validVersion(version string) bool { return !strings.ContainsAny(version, "/ \t\r\n") }

// validateGroupKind requires a kind that is not empty and not padded, and a
// group that is empty (the core group) or a lowercase, trimmed DNS subdomain.
// Kubernetes group names are exact, so any other spelling can only fail on the
// agent, after a command was sent; the policies below also compare the group
// exactly, so such a spelling would otherwise slip past them.
func validateGroupKind(group, kind string) error {
	if kind == "" || kind != strings.TrimSpace(kind) {
		return usererror.Errorf("kind %q must be set, without leading or trailing space: %w", kind, ErrInvalidTarget)
	}
	if group != "" && len(validation.IsDNS1123Subdomain(group)) > 0 {
		return usererror.Errorf("group %q must be empty or a lowercase DNS name without spaces: %w", group, ErrInvalidTarget)
	}
	return nil
}

// ValidateTargetShape judges the target of a generic write by the fields of
// its request: the version as CanRead does, then the group and the kind
// (ValidateGenericDeletion, ValidateGenericPatch and ValidateGenericMutation
// judge those two themselves, since their callers hold no version). The generic
// delete route and the agent's editor policy call it first.
func ValidateTargetShape(group, version, kind string) error {
	if !validVersion(version) {
		return usererror.Errorf("api_version %q must be a version such as v1, with the group in group: %w", version, ErrInvalidTarget)
	}
	return validateGroupKind(group, kind)
}
