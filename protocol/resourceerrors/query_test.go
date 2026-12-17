package resourceerrors

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"errors"
	"fmt"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestListFailureRoundTripPreservesVerdictAndGVK(t *testing.T) {
	for _, tt := range []struct {
		name, message string
		detail        *v1.ResourceQueryError
		missing       bool
	}{
		{"missing typed", "wording no longer matters", &v1.ResourceQueryError{Code: v1.ResourceQueryError_RESOURCE_KIND_UNAVAILABLE, Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshot"}, true},
		{"query failed with misleading legacy words", "proxy: no matches for kind in upstream error", &v1.ResourceQueryError{Code: v1.ResourceQueryError_QUERY_FAILED, Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshot"}, false},
		{"unknown future code stays failure", "CRD for GVK", &v1.ResourceQueryError{Code: 99}, false},
		{"old agent missing", "CRD for GVK snapshot not found", nil, true},
		{"old agent forbidden", "forbidden", nil, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assertListFailureRoundTrip(t, tt.message, tt.detail, tt.missing)
		})
	}
	if FromListResponse(&v1.ListResourcesResponse{}) != nil || IsKindUnavailable(nil) {
		t.Fatal("success must not be an error")
	}
}

func assertListFailureRoundTrip(t *testing.T, message string, detail *v1.ResourceQueryError, missing bool) {
	t.Helper()
	raw, err := proto.Marshal(&v1.ListResourcesResponse{Error: message, ErrorDetail: detail})
	if err != nil {
		t.Fatal(err)
	}
	response := new(v1.ListResourcesResponse)
	if err = proto.Unmarshal(raw, response); err != nil {
		t.Fatal(err)
	}
	decoded := FromListResponse(response)
	if got := IsKindUnavailable(fmt.Errorf("query: %w", decoded)); got != missing {
		t.Fatalf("missing=%t want %t", got, missing)
	}
	if detail == nil {
		return
	}
	var typed *QueryError
	if !errors.As(decoded, &typed) || typed.Group != detail.Group || typed.Version != detail.Version || typed.Kind != detail.Kind {
		t.Fatalf("lost detail: %#v", decoded)
	}
}

func TestLegacyClassificationRequiresLegacyListOrigin(t *testing.T) {
	message := "upstream: no matches for kind VolumeSnapshot"
	if IsKindUnavailable(errors.New(message)) {
		t.Fatal("transport text must not imply missing cluster API")
	}
	if !IsKindUnavailable(FromListResponse(&v1.ListResourcesResponse{Error: message})) {
		t.Fatal("legacy list compatibility lost")
	}
	if FromListResponse(&v1.ListResourcesResponse{ErrorDetail: &v1.ResourceQueryError{Code: v1.ResourceQueryError_QUERY_FAILED}}) == nil {
		t.Fatal("structured error without text must fail")
	}
}

// Spec: agent-data-scope criterion 17. The agent's read scope refusal is
// recognised by its fixed prefix, typed or from an agent without the typed
// detail, wrapped or not; no other list failure, and no other error, is.
func TestIsOutsideReadScope(t *testing.T) {
	message := agentwire.ReadScopeRefusal + `: ConfigMap in namespace "apps"`
	for _, detail := range []*v1.ResourceQueryError{nil, {Code: v1.ResourceQueryError_QUERY_FAILED, Version: "v1", Kind: "ConfigMap"}} {
		err := FromListResponse(&v1.ListResourcesResponse{Error: message, ErrorDetail: detail})
		if !IsOutsideReadScope(err) || !IsOutsideReadScope(fmt.Errorf("wrapped: %w", err)) {
			t.Errorf("refusal with detail %v not recognised", detail)
		}
		if IsKindUnavailable(err) {
			t.Errorf("a refusal is no absent kind")
		}
	}
	for _, err := range []error{
		nil,
		errors.New(message),
		FromListResponse(&v1.ListResourcesResponse{Error: "forbidden: " + message}),
		FromListResponse(&v1.ListResourcesResponse{Error: "no matches for kind", ErrorDetail: &v1.ResourceQueryError{Code: v1.ResourceQueryError_RESOURCE_KIND_UNAVAILABLE}}),
	} {
		if IsOutsideReadScope(err) {
			t.Errorf("%v classified as a read scope refusal", err)
		}
	}
}

// docs/specs/agent-commands.md, criterion 38: a list the agent's RBAC refused
// is forbidden by its typed verdict whatever the message; an agent from before
// that verdict answers QUERY_FAILED, or untyped, with Kubernetes' message, which
// is read (the version window's compatibility branch); a missing kind, a read
// scope refusal and a plain error are never forbidden.
func TestIsAccessForbidden(t *testing.T) {
	list := func(message string, code v1.ResourceQueryError_Code, typed bool) error {
		response := &v1.ListResourcesResponse{Error: message}
		if typed {
			response.ErrorDetail = &v1.ResourceQueryError{Code: code, Kind: "VolumeSnapshotContent"}
		}
		return FromListResponse(response)
	}
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"typed, any message":                {list("wording no longer matters", v1.ResourceQueryError_RESOURCE_ACCESS_FORBIDDEN, true), true},
		"typed, wrapped":                    {fmt.Errorf("probe: %w", list("x", v1.ResourceQueryError_RESOURCE_ACCESS_FORBIDDEN, true)), true},
		"query failed with Kubernetes text": {list(`volumesnapshotcontents is forbidden: User "x" cannot list resource`, v1.ResourceQueryError_QUERY_FAILED, true), true},
		"untyped with Kubernetes text":      {list("cannot list resource volumesnapshotcontents", 0, false), true},
		"query failed otherwise":            {list("timeout", v1.ResourceQueryError_QUERY_FAILED, true), false},
		"missing kind with forbidden text":  {list("forbidden", v1.ResourceQueryError_RESOURCE_KIND_UNAVAILABLE, true), false},
		"plain error":                       {errors.New("forbidden"), false},
		"no error":                          {nil, false},
	} {
		if got := IsAccessForbidden(tc.err); got != tc.want {
			t.Errorf("%s: forbidden=%t, want %t", name, got, tc.want)
		}
	}
}
