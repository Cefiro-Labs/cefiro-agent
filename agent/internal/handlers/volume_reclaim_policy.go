package handlers

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
)

// readPolicyResource uses an exact Kubernetes field selector. A continued,
// ambiguous or malformed result never becomes evidence about a different object.
func readPolicyResource(ctx context.Context, rm kube.ResourceLister, kind, namespace, name string) (*unstructured.Unstructured, error) {
	list, err := rm.ListResources(ctx, schema.GroupVersionKind{Version: "v1", Kind: kind}, kube.ListOptions{Namespace: namespace, SinglePage: true, Limit: 2, FieldSelector: fields.OneTermEqualSelector("metadata.name", name).String()})
	if err != nil {
		return nil, err
	}
	if list == nil || list.GetContinue() != "" || len(list.Items) > 1 {
		return nil, fmt.Errorf("resource identity unavailable")
	}
	if len(list.Items) == 0 {
		return nil, nil
	}
	obj := &list.Items[0]
	if obj.GetName() != name || obj.GetNamespace() != namespace || obj.GetUID() == "" || len(obj.GetUID()) > 128 || obj.GetResourceVersion() == "" || len(obj.GetResourceVersion()) > 256 {
		return nil, fmt.Errorf("invalid resource identity")
	}
	return obj, nil
}

// HandleVolumeReclaimPolicy reads a claim's identity and its bound volume's
// reclaim policy: a read, bounded like the other on-demand reads to a
// namespace scope allows (docs/specs/agent-data-scope.md, criterion 15), and
// refused before any read otherwise (agentwire.ReclaimPolicyOutOfScope).
func HandleVolumeReclaimPolicy(ctx context.Context, cmdID string, rm kube.ResourceLister, req *pb.VolumeReclaimPolicyRequest, scope ReadScope) *pb.CommandResult {
	out := &pb.VolumeReclaimPolicyResponse{}
	result := &pb.CommandResult{CommandId: cmdID, Payload: &pb.CommandResult_VolumeReclaimPolicyResponse{VolumeReclaimPolicyResponse: out}}
	if req == nil || req.Namespace == "" || len(validation.IsDNS1123Label(req.Namespace)) > 0 || req.ClaimName == "" || len(validation.IsDNS1123Subdomain(req.ClaimName)) > 0 || req.ExpectedClaimUid == "" || len(req.ExpectedClaimUid) > 128 {
		out.ErrorCode = "BAD_REQUEST"
		return result
	}
	if !scope.Allows(req.Namespace) {
		out.ErrorCode = agentwire.ReclaimPolicyOutOfScope
		return result
	}
	claim, err := readPolicyResource(ctx, rm, "PersistentVolumeClaim", req.Namespace, req.ClaimName)
	if err != nil {
		out.ErrorCode = policyReadErrorCode(err)
		return result
	}
	if claim == nil {
		out.ErrorCode = "NOT_FOUND"
		return result
	}
	if string(claim.GetUID()) != req.ExpectedClaimUid {
		out.ErrorCode = "CONFLICT"
		return result
	}
	if _, ok := claim.Object["spec"].(map[string]any); !ok {
		out.ErrorCode = "DEPENDENCY"
		return result
	}
	name, _, err := unstructured.NestedString(claim.Object, "spec", "volumeName")
	if err != nil {
		out.ErrorCode = "DEPENDENCY"
		return result
	}
	out.ClaimUid = string(claim.GetUID())
	out.ClaimResourceVersion = claim.GetResourceVersion()
	if name == "" {
		out.State = "unbound"
		return result
	}
	if len(validation.IsDNS1123Subdomain(name)) > 0 {
		out.ErrorCode = "DEPENDENCY"
		return result
	}
	volume, err := readPolicyResource(ctx, rm, "PersistentVolume", "", name)
	if err != nil {
		out.ErrorCode = policyReadErrorCode(err)
		return result
	}
	if volume == nil {
		out.ErrorCode = "CONFLICT"
		return result
	}
	for key, expected := range map[string]string{"uid": req.ExpectedClaimUid, "name": req.ClaimName, "namespace": req.Namespace} {
		value, _, readErr := unstructured.NestedString(volume.Object, "spec", "claimRef", key)
		if readErr != nil || value != expected {
			out.ErrorCode = "CONFLICT"
			return result
		}
	}
	policy, _, err := unstructured.NestedString(volume.Object, "spec", "persistentVolumeReclaimPolicy")
	if err != nil || (policy != "Delete" && policy != "Retain" && policy != "Recycle") {
		out.ErrorCode = "DEPENDENCY"
		return result
	}
	out.State = "bound"
	out.Policy = policy
	out.VolumeName = name
	out.VolumeUid = string(volume.GetUID())
	out.VolumeResourceVersion = volume.GetResourceVersion()
	return result
}

func policyReadErrorCode(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "TIMEOUT"
	}
	return "DEPENDENCY"
}
