package kube

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

func TestResourceManagerInteractivePageDoesNotDrainInventory(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/api/v1/namespaces/ns/pods" || r.URL.Query().Get("limit") != "1" || r.URL.Query().Get("labelSelector") != "app=ceph" {
			t.Errorf("unexpected Kubernetes list request: %s", r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("continue") == "" {
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","metadata":{"continue":"next-token","resourceVersion":"42"},"items":[{"apiVersion":"v1","kind":"Pod","metadata":{"name":"first"}}]}`))
		} else {
			if r.URL.Query().Get("continue") != "next-token" {
				t.Errorf("unexpected cursor: %s", r.URL)
			}
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"42"},"items":[{"apiVersion":"v1","kind":"Pod","metadata":{"name":"last"}}]}`))
		}
	}))
	defer server.Close()
	rm, _ := newTestResourceManager(t, nil)
	client, err := dynamic.NewForConfig(&rest.Config{Host: server.URL})
	require.NoError(t, err)
	rm.dynamicClient = client
	opts := ListOptions{Namespace: "ns", LabelSelector: "app=ceph", Limit: 1, SinglePage: true}
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
	page, err := rm.ListResources(context.Background(), gvk, opts)
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, "next-token", page.GetContinue())
	require.Equal(t, "42", page.GetResourceVersion())
	require.EqualValues(t, 1, calls.Load())
	opts.Continue = page.GetContinue()
	last, err := rm.ListResources(context.Background(), gvk, opts)
	require.NoError(t, err)
	require.Len(t, last.Items, 1)
	require.Equal(t, "last", last.Items[0].GetName())
	require.Empty(t, last.GetContinue())
	require.EqualValues(t, 2, calls.Load())
	// Discovery still consumes both pages in one call.
	opts.Continue, opts.SinglePage = "", false
	all, err := rm.ListResources(context.Background(), gvk, opts)
	require.NoError(t, err)
	require.Len(t, all.Items, 2)
	require.Empty(t, all.GetContinue())
	require.EqualValues(t, 4, calls.Load())
}
