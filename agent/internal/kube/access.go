package kube

import (
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Access is one Kubernetes permission a component needs, in every namespace
// or, when Namespace is set, in that namespace: Verb on Resource (its
// Subresource when set) in Group, on the object Name when set. A resourceNames grant authorizes a list or watch whose field
// selector is that metadata.name, so a component that selects one object by
// name declares the name. The pre-flight reviews each declared access
// (docs/specs/agent-connection.md, criterion 29); Optional access only
// degrades its feature when denied, and Degrades says what the denial costs
// when that is not the full scan's kinds.
type Access struct {
	Verb, Group, Resource, Subresource, Name string
	// Namespace scopes the review to one namespace; empty reviews every
	// namespace (docs/specs/agent-connection.md, criterion 92).
	Namespace string
	Optional  bool
	Degrades  string
}

// PodLogAccess is what pod log reads need: the on-demand reads and, with
// logs.enabled, log shipping. A denial loses the logs and nothing else, so
// it is optional (docs/specs/agent-log-access.md).
var PodLogAccess = Access{Verb: "get", Resource: "pods", Subresource: "log", Optional: true,
	Degrades: "pod logs cannot be read: on-demand log reads fail and no log is shipped until it is granted"}

// ReadAccess is the access to read gvk with the given verbs. The resource is
// the plural guessed from the kind, as CRDName does; the name is the one a
// "metadata.name=<name>" field selector selects, if that is the whole
// selector.
func ReadAccess(gvk schema.GroupVersionKind, fieldSelector string, optional bool, verbs ...string) []Access {
	plural, _ := meta.UnsafeGuessKindToResource(gvk)
	name, ok := strings.CutPrefix(fieldSelector, "metadata.name=")
	if !ok || strings.ContainsAny(name, ",=!") {
		name = ""
	}
	out := make([]Access, 0, len(verbs))
	for _, verb := range verbs {
		out = append(out, Access{Verb: verb, Group: gvk.Group, Resource: plural.Resource, Name: name, Optional: optional})
	}
	return out
}
