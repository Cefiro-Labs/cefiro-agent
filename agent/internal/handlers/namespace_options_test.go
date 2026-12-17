package handlers

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"strings"
	"testing"
)

func TestNamespaceOptionsBoundsAndProjectsIdentity(t *testing.T) {
	rm := &MockResourceManager{}
	page := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{{Object: map[string]any{"metadata": map[string]any{"name": "chosen", "uid": "uid", "annotations": map[string]any{"private": "not-returned"}}, "spec": map[string]any{"private": "not-returned"}}}}}
	page.SetResourceVersion("42")
	rm.On("ListResources", mock.Anything, schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}, mock.MatchedBy(func(o kube.ListOptions) bool {
		return o.SinglePage && o.Limit == 2 && o.FieldSelector == "metadata.name=chosen" && o.Continue == ""
	})).Return(page, nil).Once()
	got := HandleNamespaceOptions(context.Background(), "cmd", rm, &pb.NamespaceOptionsRequest{PageSize: 2, ExactName: "chosen"}).GetListResourcesResponse()
	require.Empty(t, got.Error)
	require.JSONEq(t, `[{"metadata":{"name":"chosen","uid":"uid"}}]`, got.JsonOutput)
	require.Equal(t, "42", got.ResourceVersion)
	rm.AssertExpectations(t)
}

func TestNamespaceOptionsRejectsUnboundedOrInvalidQueries(t *testing.T) {
	for _, req := range []*pb.NamespaceOptionsRequest{nil, {}, {PageSize: 51}, {PageSize: 2, ExactName: "bad/name"}, {PageSize: 2, ExactName: "ok", ContinueToken: "x"}, {PageSize: 1, ContinueToken: strings.Repeat("x", 8193)}} {
		rm := &MockResourceManager{}
		require.NotEmpty(t, HandleNamespaceOptions(context.Background(), "cmd", rm, req).GetListResourcesResponse().Error)
		rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
	}
}

func TestNamespaceOptionsRejectsInvalidProviderPages(t *testing.T) {
	item := func(name, uid string) unstructured.Unstructured {
		md := map[string]any{"name": name}
		if uid != "" {
			md["uid"] = uid
		}
		return unstructured.Unstructured{Object: map[string]any{"metadata": md}}
	}
	withRV := func(rv, cont string, items ...unstructured.Unstructured) *unstructured.UnstructuredList {
		page := &unstructured.UnstructuredList{Items: items}
		page.SetResourceVersion(rv)
		page.SetContinue(cont)
		return page
	}
	cases := map[string]struct {
		page  *unstructured.UnstructuredList
		exact string
	}{
		"nil page":                   {page: nil},
		"no resourceVersion":         {page: withRV("", "", item("good", "uid"))},
		"oversized resourceVersion":  {page: withRV(strings.Repeat("1", 257), "", item("good", "uid"))},
		"more items than asked":      {page: withRV("1", "", item("a", "u1"), item("b", "u2"), item("c", "u3"))},
		"repeated continue token":    {page: withRV("1", "same", item("good", "uid"))},
		"oversized continue token":   {page: withRV("1", strings.Repeat("x", 8193), item("good", "uid"))},
		"item without uid":           {page: withRV("1", "", item("missing-uid", ""))},
		"item without name":          {page: withRV("1", "", item("", "uid"))},
		"item with an invalid name":  {page: withRV("1", "", item("Bad_Name", "uid"))},
		"oversized uid":              {page: withRV("1", "", item("good", strings.Repeat("u", 129)))},
		"duplicate name":             {page: withRV("1", "", item("dup", "u1"), item("dup", "u2")), exact: ""},
		"name other than exact_name": {page: withRV("1", "", item("other", "uid")), exact: "wanted"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rm := &MockResourceManager{}
			rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(tc.page, nil).Once()
			size := int32(2)
			token := ""
			if tc.exact == "" {
				token = "same"
			}
			got := HandleNamespaceOptions(context.Background(), "cmd", rm, &pb.NamespaceOptionsRequest{PageSize: size, ContinueToken: token, ExactName: tc.exact}).GetListResourcesResponse()
			require.NotEmpty(t, got.Error)
			require.Empty(t, got.JsonOutput)
		})
	}
}

// The listing is deliberately outside the read scope: the API's pickers
// (wizards that choose the namespace of a snapshot or a volume) need every
// namespace of the cluster, system ones included, and the answer holds
// nothing but names and UIDs (docs/specs/agent-commands.md).
func TestNamespaceOptionsListsEveryNamespaceWithoutAScopeFilter(t *testing.T) {
	ns := func(name, uid string) unstructured.Unstructured {
		return unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": name, "uid": uid, "labels": map[string]any{"team": "x"}}}}
	}
	page := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{ns("kube-system", "u1"), ns("rook-ceph", "u2"), ns("unrelated-team", "u3")}}
	page.SetResourceVersion("7")
	page.SetContinue("next")
	rm := &MockResourceManager{}
	rm.On("ListResources", mock.Anything, schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}, mock.MatchedBy(func(o kube.ListOptions) bool {
		return o.SinglePage && o.Limit == 50 && o.FieldSelector == "" && o.LabelSelector == "" && o.Namespace == ""
	})).Return(page, nil).Once()

	got := HandleNamespaceOptions(context.Background(), "cmd", rm, &pb.NamespaceOptionsRequest{PageSize: 50}).GetListResourcesResponse()
	require.Empty(t, got.Error)
	require.JSONEq(t, `[{"metadata":{"name":"kube-system","uid":"u1"}},{"metadata":{"name":"rook-ceph","uid":"u2"}},{"metadata":{"name":"unrelated-team","uid":"u3"}}]`, got.JsonOutput)
	require.Equal(t, "next", got.ContinueToken)
	rm.AssertExpectations(t)
}
