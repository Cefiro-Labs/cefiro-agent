package resourcepolicy

import (
	"encoding/json"
	"fmt"
	"strings"
)

// RookForceDeletionAnnotation makes Rook answer a blocked delete of a
// CephBlockPool, RADOS namespace or subvolume group with a Job that removes
// every image, snapshot or subvolume inside it. Only the value "true" arms it.
const RookForceDeletionAnnotation = "rook.io/force-deletion"

const rookForceDeletionPointer = "rook.io~1force-deletion"

// forceDeletionValue reports whether an annotation value arms Rook's cascade. Rook compares the
// value without regard to case, so "True", "TRUE" and padded spellings count; refusing more than
// Rook honours is safe.
func forceDeletionValue(value any) bool {
	switch typed := value.(type) {
	case string:
		return strings.EqualFold(strings.TrimSpace(typed), "true")
	case bool:
		return typed
	}
	return false
}

// SetsRookForceDeletion reports whether the object's metadata.annotations
// carries the force annotation with the value "true" (any case, spaces
// trimmed). A removal (absent key, null or any other value) does not set it.
func SetsRookForceDeletion(obj map[string]any) bool {
	metadata, _ := obj["metadata"].(map[string]any)
	annotations, _ := metadata["annotations"].(map[string]any)
	return forceDeletionValue(annotations[RookForceDeletionAnnotation])
}

// validateForceDeletionManifest refuses a ceph.rook.io document that sets the
// force annotation, feature and editor manifests alike: no Cefiro write arms
// a cascading delete (docs/specs/rados-namespaces-and-subvolume-groups.md,
// criterion 71).
func validateForceDeletionManifest(obj map[string]any, group string) error {
	if group == rookGroup && SetsRookForceDeletion(obj) {
		return fmt.Errorf("manifest sets %s: %w", RookForceDeletionAnnotation, ErrOutsideCommandScope)
	}
	return nil
}

// validatePatchForceDeletion refuses a ceph.rook.io patch that can set the force
// annotation, whatever its type: see PatchSetsForceDeletion. A patch that nulls
// or removes the annotation passes.
func validatePatchForceDeletion(group, data string) error {
	if group != rookGroup {
		return nil
	}
	if PatchSetsForceDeletion(data) {
		return fmt.Errorf("patch sets %s: %w", RookForceDeletionAnnotation, ErrOutsideCommandScope)
	}
	return nil
}

// PatchSetsForceDeletion reports whether a canonical patch body can give an object the force
// annotation: a merge or strategic member carrying a true value, or a JSON Patch operation that
//   - adds or replaces the annotation pointer, or a parent whose value carries it, with a true value;
//   - copies or moves anything onto the annotation pointer or onto /metadata or /metadata/annotations
//     (the source is not judged: it may be a value the object already holds).
//
// An unreadable patch is not judged here; the encoding rules refuse it.
func PatchSetsForceDeletion(data string) bool {
	var decoded any
	if json.Unmarshal([]byte(data), &decoded) != nil {
		return false
	}
	return patchSetsForceDeletion(decoded)
}

// copyOrMoveReachesAnnotations reports whether a copy or move lands where it could write the
// annotation: the metadata itself, its annotations map, or one annotation.
func copyOrMoveReachesAnnotations(path string) bool {
	return path == "/metadata" || path == "/metadata/annotations" || strings.HasPrefix(path, "/metadata/annotations/")
}

func patchSetsForceDeletion(value any) bool {
	switch typed := value.(type) {
	case map[string]any:
		if forceDeletionValue(typed[RookForceDeletionAnnotation]) {
			return true
		}
		op, _ := typed["op"].(string)
		path, _ := typed["path"].(string)
		switch op {
		case "add", "replace":
			if strings.HasSuffix(path, "/"+rookForceDeletionPointer) && forceDeletionValue(typed["value"]) {
				return true
			}
		case "copy", "move":
			if copyOrMoveReachesAnnotations(path) {
				return true
			}
		}
		for _, child := range typed {
			if patchSetsForceDeletion(child) {
				return true
			}
		}
	case []any:
		for _, child := range typed {
			if patchSetsForceDeletion(child) {
				return true
			}
		}
	}
	return false
}
