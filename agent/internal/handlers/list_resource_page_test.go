package handlers

import (
	"context"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestHandleResourcePagePreservesCursorAndVersion(t *testing.T) {
	rm := &MockResourceManager{}
	page := &unstructured.UnstructuredList{}
	page.SetContinue("next")
	page.SetResourceVersion("42")
	page.Items = []unstructured.Unstructured{{Object: map[string]interface{}{"kind": "Pod", "metadata": map[string]interface{}{"name": "one"}}}}
	rm.On("ListResources", mock.Anything, mock.Anything, mock.MatchedBy(func(opts kube.ListOptions) bool {
		return opts.SinglePage && opts.Limit == 1 && opts.Continue == "previous" && opts.Namespace == "ns"
	})).Return(page, nil).Once()
	result := HandleListResources(context.Background(), "cmd", rm, &pb.ListResourcesRequest{Kind: "Pod", Namespace: "ns", PageSize: 1, ContinueToken: "previous"}, readsIn("ns")).GetListResourcesResponse()
	require.Empty(t, result.Error)
	require.Equal(t, "next", result.ContinueToken)
	require.Equal(t, "42", result.ResourceVersion)
	require.Contains(t, result.JsonOutput, `"name":"one"`)
	rm.AssertExpectations(t)
}

func TestHandleResourcePageRejectsInvalidLimitsBeforeKubernetes(t *testing.T) {
	for _, req := range []*pb.ListResourcesRequest{
		{Kind: "Pod", Namespace: "ns", PageSize: -1}, {Kind: "Pod", Namespace: "ns", PageSize: 1001},
		{Kind: "Pod", Namespace: "ns", ContinueToken: "cursor"}, {Kind: "Pod", Namespace: "ns", PageSize: 1, ContinueToken: strings.Repeat("x", 8193)},
	} {
		rm := &MockResourceManager{}
		require.NotEmpty(t, HandleListResources(context.Background(), "cmd", rm, req, readsIn("ns")).GetListResourcesResponse().Error)
		rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
	}
}

func TestHandleResourceListRejectsOversizedJSON(t *testing.T) {
	rm := &MockResourceManager{}
	page := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{{Object: map[string]interface{}{"kind": "Pod", "payload": strings.Repeat("x", maxListJSONBytes)}}}}
	rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(page, nil).Once()
	result := HandleListResources(context.Background(), "cmd", rm, &pb.ListResourcesRequest{Kind: "Pod", Namespace: "ns", PageSize: 1}, readsIn("ns")).GetListResourcesResponse()
	require.Contains(t, result.Error, "exceeds 8 MiB")
	require.Empty(t, result.JsonOutput)
}
