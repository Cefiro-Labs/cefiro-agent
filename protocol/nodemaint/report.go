package nodemaint

// The Node the agent reports (criterion 42). Discovery reports every Node of
// the agent's cluster through the full scan, the watch and the echo of its own
// writes, each reduced to what the API reads from a stored Node row: the
// maintenance markers of node and mount maintenance (the attention queue, the
// health card's maintenance context and the OSD retirement plan), the
// hostname label (an OSD's CRUSH host back to its node), the cordon and the
// Ready condition. Nothing else of a Node leaves the cluster: no address, no
// image list, no capacity, no other label, annotation or taint
// (docs/specs/agent-data-scope.md, criterion 34).

const (
	// MountMarkerAnnotation is the mount maintenance marker, which blocks an
	// OSD retirement of the node's OSDs as the node maintenance marker does.
	MountMarkerAnnotation = "cefiro.io/cephx-mount-maintenance"
	// HostnameLabel is the label Rook names a node's CRUSH host by.
	HostnameLabel = "kubernetes.io/hostname"
)

// reportedAnnotations are the Node annotations a reported Node keeps.
var reportedAnnotations = []string{MarkerAnnotation, SinceAnnotation, MountMarkerAnnotation}

// ReportedNode returns the document the agent reports for the Node obj: its
// apiVersion and kind; its name, UID and resourceVersion (the API's guard
// against a full-scan page older than a watch event keys on it); the
// hostname label and the three marker annotations when present; spec.unschedulable
// when true; and the type and status of its Ready condition. obj is not
// modified, and nothing of the result aliases it.
func ReportedNode(obj map[string]any) map[string]any {
	out := map[string]any{"apiVersion": "v1", "kind": "Node"}
	meta, _ := obj["metadata"].(map[string]any)
	m := map[string]any{}
	for _, key := range []string{"name", "uid", "resourceVersion"} {
		if v, ok := meta[key].(string); ok && v != "" {
			m[key] = v
		}
	}
	if labels, ok := meta["labels"].(map[string]any); ok {
		if v, ok := labels[HostnameLabel].(string); ok {
			m["labels"] = map[string]any{HostnameLabel: v}
		}
	}
	if annotations, ok := meta["annotations"].(map[string]any); ok {
		kept := map[string]any{}
		for _, key := range reportedAnnotations {
			if v, ok := annotations[key].(string); ok {
				kept[key] = v
			}
		}
		if len(kept) > 0 {
			m["annotations"] = kept
		}
	}
	out["metadata"] = m
	if spec, ok := obj["spec"].(map[string]any); ok {
		if v, ok := spec["unschedulable"].(bool); ok && v {
			out["spec"] = map[string]any{"unschedulable": true}
		}
	}
	if status, ok := obj["status"].(map[string]any); ok {
		if conditions, ok := status["conditions"].([]any); ok {
			for _, c := range conditions {
				cond, ok := c.(map[string]any)
				if !ok || cond["type"] != "Ready" {
					continue
				}
				s, _ := cond["status"].(string)
				out["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": s}}}
				break
			}
		}
	}
	return out
}
