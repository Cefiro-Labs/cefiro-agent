// Package resourceerrors preserves Kubernetes query failure semantics across the agent wire.
package resourceerrors

import (
	"errors"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// QueryError identifies the requested resource without classifying a transport,
// authorization or discovery failure as an absent capability.
type QueryError struct {
	Code                 v1.ResourceQueryError_Code
	Group, Version, Kind string
	Message              string
}

func (e *QueryError) Error() string { return e.Message }

// FromListResponse retains typed details supplied by modern agents. A legacy
// agent supplies only text; its compatibility classification lives in IsKindUnavailable.
func FromListResponse(response *v1.ListResourcesResponse) error {
	if response == nil {
		return errors.New("missing resource list response")
	}
	if detail := response.GetErrorDetail(); detail != nil {
		message := response.GetError()
		if message == "" {
			message = "resource query failed"
		}
		return &QueryError{Code: detail.Code, Group: detail.Group, Version: detail.Version, Kind: detail.Kind, Message: message}
	}
	if response.GetError() == "" {
		return nil
	}
	return &legacyListError{message: response.GetError()}
}

// IsKindUnavailable prioritizes the typed verdict, including a negative verdict.
// Text matching is used only for agents predating ResourceQueryError.
func IsKindUnavailable(err error) bool {
	if err == nil {
		return false
	}
	var query *QueryError
	if errors.As(err, &query) {
		return query.Code == v1.ResourceQueryError_RESOURCE_KIND_UNAVAILABLE
	}
	var legacy *legacyListError
	if errors.As(err, &legacy) {
		return legacyMissingKind(legacy.message)
	}
	return false
}

// IsOutsideReadScope reports the agent's refusal of a list outside its read
// scope (agentwire.ReadScopeRefusal; docs/specs/agent-data-scope.md, criterion
// 17): nothing was read, which is neither a failed read nor an absent kind.
// The refusal's bytes never change, so its prefix classifies it for every
// agent that sends it.
func IsOutsideReadScope(err error) bool {
	var query *QueryError
	if errors.As(err, &query) {
		return strings.HasPrefix(query.Message, agentwire.ReadScopeRefusal)
	}
	var legacy *legacyListError
	if errors.As(err, &legacy) {
		return strings.HasPrefix(legacy.message, agentwire.ReadScopeRefusal)
	}
	return false
}

// IsAccessForbidden reports a list the Kubernetes API refused to the agent's
// account, its RBAC (docs/specs/agent-commands.md, criterion 38): the typed
// RESOURCE_ACCESS_FORBIDDEN verdict, whatever the message. An agent from
// before that verdict answers such a list QUERY_FAILED, or untyped, with the
// Kubernetes message, which legacyForbidden reads: a compatibility branch of
// the version window (docs/specs/agent-connection.md). A missing kind is never
// forbidden.
func IsAccessForbidden(err error) bool {
	var query *QueryError
	if errors.As(err, &query) {
		switch query.Code {
		case v1.ResourceQueryError_RESOURCE_ACCESS_FORBIDDEN:
			return true
		case v1.ResourceQueryError_QUERY_FAILED:
			return legacyForbidden(query.Message)
		}
		return false
	}
	var legacy *legacyListError
	if errors.As(err, &legacy) {
		return legacyForbidden(legacy.message)
	}
	return false
}

// Only the legacy list decoder may authorize text classification; unrelated
// transport and application errors must never imply a missing cluster API.
type legacyListError struct{ message string }

func (e *legacyListError) Error() string { return e.message }

func legacyForbidden(message string) bool {
	s := strings.ToLower(message)
	return strings.Contains(s, "forbidden") || strings.Contains(s, "cannot list resource")
}

func legacyMissingKind(message string) bool {
	s := strings.ToLower(message)
	return strings.Contains(s, "could not find the requested resource") ||
		strings.Contains(s, "no matches for kind") || strings.Contains(s, "crd for gvk") ||
		strings.Contains(s, "the server doesn't have a resource type")
}
