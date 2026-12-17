package resourcepolicy

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
)

// The CephBucketTopic credential rule of the write scope: a topic endpoint
// URI never carries userinfo. A manifest, a merge patch and a JSON patch are
// all judged by what they carry; the broker credentials stay in the Secrets
// the CRD references (docs/specs/object-storage.md, criterion 202).

// topicURIKey is the member that holds a topic endpoint URI.
const topicURIKey = "uri"

func isBucketTopic(group, kind string) bool {
	return group == rookGroup && isKind(kind, agentwire.CephBucketTopicKind)
}

// topicURIAllowed reports whether value is a string URI without userinfo.
func topicURIAllowed(value any) bool {
	s, ok := value.(string)
	if !ok {
		return false
	}
	u, err := url.Parse(s)
	if err != nil || u.User != nil {
		return false
	}
	return !strings.Contains(u.Opaque, "@")
}

// validateBucketTopicDocument refuses a CephBucketTopic manifest with a
// non-string, unparsable or credential-carrying URI under spec.endpoint.
func validateBucketTopicDocument(obj map[string]any, group, kind string) error {
	if !isBucketTopic(group, kind) {
		return nil
	}
	spec, _ := obj["spec"].(map[string]any)
	if endpoint, set := spec["endpoint"]; set && namesCredentialURI(endpoint) {
		return fmt.Errorf("%s: endpoint URI carries credentials: %w", kind, ErrOutsideCommandScope)
	}
	return nil
}

// validatePatchTopicURI refuses a patch of a CephBucketTopic that carries a
// URI with userinfo anywhere in its decoded body, or that moves or copies a
// subtree into or out of the document, the spec or the endpoint.
func validatePatchTopicURI(group, kind, data string) error {
	if !isBucketTopic(group, kind) {
		return nil
	}
	var decoded any
	if err := json.Unmarshal([]byte(data), &decoded); err != nil {
		return fmt.Errorf("patch of %s is not JSON: %w", kind, ErrOutsideCommandScope)
	}
	if namesCredentialURI(decoded) || movesEndpointSubtree(decoded) {
		return fmt.Errorf("patch of %s carries an endpoint URI with credentials: %w", kind, ErrOutsideCommandScope)
	}
	return nil
}

// namesCredentialURI walks the decoded body: every value under a uri member
// must be a URI without userinfo, and so must the value of a JSON patch
// operation whose path ends in uri.
func namesCredentialURI(value any) bool {
	switch typed := value.(type) {
	case map[string]any:
		if pathEndsInURI(typed["path"]) && typed["value"] != nil && !topicURIAllowed(typed["value"]) {
			return true
		}
		for key, child := range typed {
			if strings.EqualFold(key, topicURIKey) && child != nil && !topicURIAllowed(child) {
				return true
			}
			if namesCredentialURI(child) {
				return true
			}
		}
	case []any:
		for _, child := range typed {
			if namesCredentialURI(child) {
				return true
			}
		}
	}
	return false
}

func pathEndsInURI(path any) bool {
	s, ok := path.(string)
	return ok && strings.EqualFold(pointerSegments(s)[len(pointerSegments(s))-1], topicURIKey)
}

func pointerSegments(pointer string) []string {
	parts := strings.Split(pointer, "/")
	for i, part := range parts {
		parts[i] = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
	}
	return parts
}

// endpointSubtreePointer reports whether a pointer is the whole document,
// /spec, /spec/endpoint or below it.
func endpointSubtreePointer(value any) bool {
	s, ok := value.(string)
	if !ok {
		return false
	}
	if s == "" {
		return true
	}
	segments := pointerSegments(s)
	return len(segments) >= 2 && segments[1] == "spec" && (len(segments) == 2 || segments[2] == "endpoint")
}

// movesEndpointSubtree refuses a JSON patch move or copy whose path or from
// reaches the endpoint subtree: a moved subtree could carry a uri from
// anywhere in the document.
func movesEndpointSubtree(decoded any) bool {
	ops, _ := decoded.([]any)
	for _, raw := range ops {
		op, _ := raw.(map[string]any)
		if kind, _ := op["op"].(string); kind != "move" && kind != "copy" {
			continue
		}
		if endpointSubtreePointer(op["path"]) || endpointSubtreePointer(op["from"]) {
			return true
		}
	}
	return false
}
