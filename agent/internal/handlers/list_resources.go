package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Legacy full lists use internal paging. Interactive requests opt into a single
// page; both paths reject oversized payloads instead of failing the gRPC stream.
const maxListItems = 1000
const maxListJSONBytes = 8 * 1024 * 1024

const listTooLarge = "resource list exceeds 8 MiB; request a smaller page or narrower selector"

// answerPageBytes strips a legacy full list's page as it arrives, as the
// answer does, and returns a lower bound of the JSON it adds to the answer
// (an item and its comma). A listing that this count takes past
// maxListJSONBytes is refused once marshalled, so reading stops there
// (docs/specs/agent-commands.md, criterion 24).
func answerPageBytes(items []unstructured.Unstructured) int {
	n := 0
	for i := range items {
		stripListNoise(&items[i])
		n += kube.MinJSONBytes(items[i].Object) + 1
	}
	return n
}

// stripListNoise drops metadata.managedFields and the kubectl last-applied
// annotation from a listed object — together 30-70% of a pod's bytes, and no
// consumer of ListResources reads either. An ObjectBucket also loses
// spec.authentication (agent-data-scope criterion 24), on a copy of its maps.
func stripListNoise(obj *unstructured.Unstructured) {
	obj.Object, _ = resourcepolicy.WithoutObjectBucketAuthentication(obj.Object)
	obj.Object, _ = resourcepolicy.WithoutBucketTopicUserinfo(obj.Object)
	obj.Object, _ = resourcepolicy.WithoutMultisiteUserinfo(obj.Object)
	obj.SetManagedFields(nil)
	ann := obj.GetAnnotations()
	if _, ok := ann["kubectl.kubernetes.io/last-applied-configuration"]; ok {
		delete(ann, "kubectl.kubernetes.io/last-applied-configuration")
		if len(ann) == 0 {
			ann = nil
		}
		obj.SetAnnotations(ann)
	}
}

// ReadScope bounds the on-demand reads whose data the namespace decides
// (docs/specs/agent-data-scope.md, On-demand reads): a list of a Pod,
// ConfigMap or Event (resourcepolicy.NamespaceScopedRead) and a reclaim
// policy lookup. They read only the namespaces Namespaces returns (the
// tracked ones, those holding Ceph-backed claims and those of the RADOS
// connections), never one Command reserves (a Kubernetes system namespace or
// the agent's own). Nil Namespaces, or none returned yet, refuses them all.
type ReadScope struct {
	Command    resourcepolicy.CommandScope
	Namespaces func() []string
}

// Allows reports whether such a read may name namespace.
func (s ReadScope) Allows(namespace string) bool {
	if namespace == "" || s.Command.ReservedNamespace(namespace) || s.Namespaces == nil {
		return false
	}
	return slices.Contains(s.Namespaces(), namespace)
}

// AllowsProbe reports whether an existence probe (exact_name) of such a kind
// may name namespace: any one namespace but a reserved one, read scope or
// not. The probe answers only the identity of an object its caller named, so
// it ships nothing of what the read scope guards (docs/specs/agent-data-scope.md,
// criterion 16).
func (s ReadScope) AllowsProbe(namespace string) bool {
	return namespace != "" && !s.Command.ReservedNamespace(namespace)
}

// HandleListResources lists one readable kind (resourcepolicy.CanRead). A
// Pod, ConfigMap or Event is listed only in a namespace scope allows, and
// refused before any read otherwise (agentwire.ReadScopeRefusal), unless the
// request is an existence probe (exact_name) of a namespace AllowsProbe
// admits. A probe lists only the object of that name and answers its
// identity alone.
func HandleListResources(ctx context.Context, cmdID string, rm kube.ResourceLister, req *pb.ListResourcesRequest, scope ReadScope) *pb.CommandResult {
	res := &pb.ListResourcesResponse{}
	defer func() { ensureListErrorDetail(res, req) }()
	if req == nil {
		res.Error = "request cannot be nil"
		return listCommandResult(cmdID, res)
	}
	if resourcepolicy.MonitorSecretProbe(req.Group, req.Kind, req.Namespace, req.ExactName, scope.Command) {
		list, err := rm.ListResources(ctx, schema.GroupVersionKind{Version: req.ApiVersion, Kind: req.Kind}, kube.ListOptions{
			Namespace: req.Namespace, FieldSelector: fields.OneTermEqualSelector("metadata.name", req.ExactName).String(), MetadataOnly: true})
		populateListResponse(res, secretLifecycle(list, req.ExactName), err)
		return listCommandResult(cmdID, res)
	}
	if !resourcepolicy.CanRead(req.Group, req.ApiVersion, req.Kind) {
		res.Error = "resource kind is not permitted for monitoring"
		return listCommandResult(cmdID, res)
	}
	probe := req.ExactName != ""
	if probe && (len(req.ExactName) > maxProbeNameBytes || len(content.IsPathSegmentName(req.ExactName)) > 0) {
		res.Error = "exact_name is not a valid object name"
		return listCommandResult(cmdID, res)
	}
	if resourcepolicy.NamespaceScopedRead(req.Group, req.Kind) && !scope.Allows(req.Namespace) && (!probe || !scope.AllowsProbe(req.Namespace)) {
		res.Error = agentwire.ReadScopeRefusal + ": " + req.Kind + " in namespace " + strconv.Quote(req.Namespace)
		return listCommandResult(cmdID, res)
	}
	gvk := schema.GroupVersionKind{Group: req.Group, Version: req.ApiVersion, Kind: req.Kind}
	opts := kube.ListOptions{Namespace: req.Namespace, LabelSelector: req.LabelSelector, Limit: maxListItems}
	if probe {
		opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", req.ExactName).String()
	}
	if req.PageSize < 0 || req.PageSize > maxListItems || len(req.ContinueToken) > 8192 || (req.ContinueToken != "" && req.PageSize == 0) {
		res.Error = "page_size must be between 1 and 1000 when using continue_token"
		return listCommandResult(cmdID, res)
	}
	if req.PageSize > 0 {
		opts.SinglePage, opts.Limit, opts.Continue = true, int64(req.PageSize), req.ContinueToken
	} else {
		opts.MaxBytes, opts.PageBytes = maxListJSONBytes, answerPageBytes
	}

	list, err := rm.ListResources(ctx, gvk, opts)
	if err == nil && probe {
		list = probeIdentities(list, req.ExactName)
	}
	populateListResponse(res, list, err)
	return listCommandResult(cmdID, res)
}

// secretLifecycle reduces the metadata-only listing of the monitors' Secret to
// what a retirement reads of it: its identity, whether it is being deleted and
// its finalizers. No data, label or annotation leaves the cluster
// (docs/specs/agent-data-scope.md, criterion 35).
func secretLifecycle(list *unstructured.UnstructuredList, name string) *unstructured.UnstructuredList {
	if list == nil {
		return nil
	}
	out := &unstructured.UnstructuredList{Object: list.Object, Items: []unstructured.Unstructured{}}
	for _, item := range list.Items {
		if item.GetName() != name {
			continue
		}
		metadata := map[string]interface{}{"name": item.GetName(), "namespace": item.GetNamespace(), "uid": string(item.GetUID())}
		if deleted := item.GetDeletionTimestamp(); deleted != nil {
			metadata["deletionTimestamp"] = deleted.UTC().Format(time.RFC3339)
		}
		if finalizers := item.GetFinalizers(); len(finalizers) > 0 {
			list := make([]interface{}, len(finalizers))
			for i, f := range finalizers {
				list[i] = f
			}
			metadata["finalizers"] = list
		}
		out.Items = append(out.Items, unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "v1", "kind": "Secret", "metadata": metadata}})
	}
	return out
}

// maxProbeNameBytes bounds exact_name: no Kubernetes object name is longer.
const maxProbeNameBytes = 253

// probeIdentities reduces an existence probe's listing to the identity of the
// objects named name: apiVersion, kind, metadata.name and metadata.namespace.
// Nothing else of the object leaves the cluster.
func probeIdentities(list *unstructured.UnstructuredList, name string) *unstructured.UnstructuredList {
	if list == nil {
		return nil
	}
	out := &unstructured.UnstructuredList{Object: list.Object, Items: []unstructured.Unstructured{}}
	for _, item := range list.Items {
		if item.GetName() != name {
			continue
		}
		metadata := map[string]interface{}{"name": item.GetName()}
		if namespace := item.GetNamespace(); namespace != "" {
			metadata["namespace"] = namespace
		}
		out.Items = append(out.Items, unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": item.GetAPIVersion(), "kind": item.GetKind(), "metadata": metadata,
		}})
	}
	return out
}

func listCommandResult(commandID string, response *pb.ListResourcesResponse) *pb.CommandResult {
	return &pb.CommandResult{CommandId: commandID, Payload: &pb.CommandResult_ListResourcesResponse{ListResourcesResponse: response}}
}

func ensureListErrorDetail(response *pb.ListResourcesResponse, request *pb.ListResourcesRequest) {
	if response.Error == "" {
		return
	}
	if response.ErrorDetail == nil {
		response.ErrorDetail = &pb.ResourceQueryError{Code: pb.ResourceQueryError_QUERY_FAILED}
	}
	// A verdict that names no kind names the one requested.
	if detail := response.ErrorDetail; detail.Group == "" && detail.Version == "" && detail.Kind == "" {
		detail.Group, detail.Version, detail.Kind = request.GetGroup(), request.GetApiVersion(), request.GetKind()
	}
}

func populateListResponse(response *pb.ListResourcesResponse, list *unstructured.UnstructuredList, listErr error) {
	var budget *kube.ListBudgetError
	if errors.As(listErr, &budget) && budget.Limit == maxListJSONBytes {
		response.Error = listTooLarge
		return
	}
	if listErr != nil {
		response.Error = listErr.Error()
		var missing *kube.CRDNotFoundError
		switch {
		case errors.As(listErr, &missing):
			response.ErrorDetail = &pb.ResourceQueryError{Code: pb.ResourceQueryError_RESOURCE_KIND_UNAVAILABLE, Group: missing.GVK.Group, Version: missing.GVK.Version, Kind: missing.GVK.Kind}
		case apierrors.IsForbidden(listErr):
			// The account's RBAC refused the list: a verdict of its own, so
			// the API never reads it from the message (docs/specs/agent-commands.md,
			// criterion 38).
			response.ErrorDetail = &pb.ResourceQueryError{Code: pb.ResourceQueryError_RESOURCE_ACCESS_FORBIDDEN}
		}
		return
	}
	if list == nil {
		response.Error = "resource provider returned no list"
		return
	}
	for i := range list.Items {
		stripListNoise(&list.Items[i])
	}
	if list.Items == nil {
		list.Items = []unstructured.Unstructured{}
	}
	jsonBytes, err := json.Marshal(list.Items)
	if err != nil {
		response.Error = "failed to marshal final list: " + err.Error()
		return
	}
	if len(jsonBytes) > maxListJSONBytes {
		response.Error = listTooLarge
		return
	}
	response.JsonOutput = string(jsonBytes)
	response.ContinueToken = list.GetContinue()
	response.ResourceVersion = list.GetResourceVersion()
}
