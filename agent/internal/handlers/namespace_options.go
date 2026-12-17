package handlers

import (
	"context"
	"encoding/json"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
)

// HandleNamespaceOptions returns a single bounded identity projection. Keeping
// this separate from ListResources prevents legacy agents ignoring its bounds.
func HandleNamespaceOptions(ctx context.Context, cmdID string, rm kube.ResourceLister, req *pb.NamespaceOptionsRequest) *pb.CommandResult {
	res := &pb.ListResourcesResponse{}
	result := &pb.CommandResult{CommandId: cmdID, Payload: &pb.CommandResult_ListResourcesResponse{ListResourcesResponse: res}}
	if req == nil || req.PageSize < 1 || req.PageSize > 50 || len(req.ContinueToken) > 8192 || (req.ExactName != "" && (len(validation.IsDNS1123Label(req.ExactName)) > 0 || req.ContinueToken != "")) {
		res.Error = "invalid namespace option query"
		return result
	}
	opts := kube.ListOptions{SinglePage: true, Limit: int64(req.PageSize), Continue: req.ContinueToken}
	if req.ExactName != "" {
		opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", req.ExactName).String()
	}
	list, err := rm.ListResources(ctx, schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}, opts)
	if err != nil {
		res.Error = "namespace inventory unavailable"
		return result
	}
	if list == nil || list.GetResourceVersion() == "" || len(list.GetResourceVersion()) > 256 || len(list.Items) > int(req.PageSize) || len(list.GetContinue()) > 8192 || (list.GetContinue() != "" && list.GetContinue() == req.ContinueToken) {
		res.Error = "invalid namespace option page"
		return result
	}
	items := make([]map[string]any, 0, len(list.Items))
	seen := map[string]bool{}
	for _, item := range list.Items {
		name, uid := item.GetName(), string(item.GetUID())
		if name == "" || len(validation.IsDNS1123Label(name)) > 0 || uid == "" || len(uid) > 128 || seen[name] || (req.ExactName != "" && name != req.ExactName) {
			res.Error = "invalid namespace identity"
			return result
		}
		seen[name] = true
		items = append(items, map[string]any{"metadata": map[string]string{"name": name, "uid": uid}})
	}
	raw, err := json.Marshal(items)
	if err != nil {
		res.Error = "namespace serialization failed"
		return result
	}
	res.JsonOutput = string(raw)
	res.ContinueToken = list.GetContinue()
	res.ResourceVersion = list.GetResourceVersion()
	return result
}
