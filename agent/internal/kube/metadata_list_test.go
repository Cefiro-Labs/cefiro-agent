package kube

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
)

// deploymentsServer serves two pages of Deployments, cluster-wide or in one
// namespace: as PartialObjectMetadataList when the request asks for it (the
// metadata client does), else as whole objects with their spec and status.
// It records each request's path and Accept header.
type deploymentsServer struct {
	mu       sync.Mutex
	requests []string
	accepts  []string
}

func (s *deploymentsServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, r.URL.Path+"?continue="+r.URL.Query().Get("continue"))
	s.accepts = append(s.accepts, r.Header.Get("Accept"))
	s.mu.Unlock()

	metadataOf := func(name string) map[string]interface{} {
		return map[string]interface{}{
			"name": name, "namespace": "rook-ceph", "uid": "uid-" + name, "resourceVersion": "41", "generation": 3,
			"creationTimestamp": "2026-10-01T00:00:00Z", "labels": map[string]interface{}{"app": name},
		}
	}
	name, next := "rook-ceph-operator", "page-2"
	if r.URL.Query().Get("continue") == "page-2" {
		name, next = "csi-rbdplugin-provisioner", ""
	}
	partial := strings.Contains(r.Header.Get("Accept"), "as=PartialObjectMetadataList")
	item := map[string]interface{}{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": metadataOf(name),
		"spec": map[string]interface{}{"replicas": 1}, "status": map[string]interface{}{"readyReplicas": 1}}
	list := map[string]interface{}{"apiVersion": "apps/v1", "kind": "DeploymentList"}
	if partial {
		item = map[string]interface{}{"apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadata", "metadata": metadataOf(name)}
		list = map[string]interface{}{"apiVersion": "meta.k8s.io/v1", "kind": "PartialObjectMetadataList"}
	}
	list["metadata"] = map[string]interface{}{"resourceVersion": "42", "continue": next}
	list["items"] = []interface{}{item}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(list)
}

func newDeploymentsRM(t *testing.T, server *httptest.Server, withMetadataClient bool) *ResourceManager {
	t.Helper()
	cfg := &rest.Config{Host: server.URL}
	dynamicClient, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)
	rm, err := NewResourceManager(dynamicClient, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), anyKindMapper, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	if withMetadataClient {
		metadataClient, err := metadata.NewForConfig(cfg)
		require.NoError(t, err)
		rm.SetMetadataClient(metadataClient)
	}
	return rm
}

// A MetadataOnly listing asks the apiserver for PartialObjectMetadataList, so
// no spec or status crosses the wire, and answers objects of the listed kind
// that hold apiVersion, kind and metadata alone. A paged listing follows the
// continue token; a single page keeps it and its resourceVersion.
func TestMetadataOnlyListingTransfersOnlyMetadata(t *testing.T) {
	deployment := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	handler := &deploymentsServer{}
	server := httptest.NewServer(handler)
	defer server.Close()
	rm := newDeploymentsRM(t, server, true)

	all, err := rm.ListResources(context.Background(), deployment, ListOptions{MetadataOnly: true})
	require.NoError(t, err)
	require.Len(t, all.Items, 2)
	for _, item := range all.Items {
		assert.Equal(t, []string{"apiVersion", "kind", "metadata"}, slices.Sorted(maps.Keys(item.Object)))
		assert.Equal(t, "apps/v1", item.GetAPIVersion())
		assert.Equal(t, "Deployment", item.GetKind())
		assert.Equal(t, map[string]string{"app": item.GetName()}, item.GetLabels())
	}
	assert.Equal(t, []string{"rook-ceph-operator", "csi-rbdplugin-provisioner"}, []string{all.Items[0].GetName(), all.Items[1].GetName()})

	page, err := rm.ListResources(context.Background(), deployment, ListOptions{Namespace: "rook-ceph", MetadataOnly: true, SinglePage: true, Limit: 1})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, "page-2", page.GetContinue())
	assert.Equal(t, "42", page.GetResourceVersion())

	assert.Equal(t, []string{
		"/apis/apps/v1/deployments?continue=",
		"/apis/apps/v1/deployments?continue=page-2",
		"/apis/apps/v1/namespaces/rook-ceph/deployments?continue=",
	}, handler.requests)
	for _, accept := range handler.accepts {
		assert.Contains(t, accept, "as=PartialObjectMetadataList", "every MetadataOnly request asks for metadata alone")
	}
}

// Without a metadata client (the unit tests' ResourceManager) a MetadataOnly
// listing transfers the whole objects but answers exactly what the metadata
// client answers.
func TestMetadataOnlyListingWithoutMetadataClientAnswersTheSame(t *testing.T) {
	deployment := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	viaMetadata := &deploymentsServer{}
	metadataServer := httptest.NewServer(viaMetadata)
	defer metadataServer.Close()
	viaObjects := &deploymentsServer{}
	objectServer := httptest.NewServer(viaObjects)
	defer objectServer.Close()

	want, err := newDeploymentsRM(t, metadataServer, true).ListResources(context.Background(), deployment, ListOptions{MetadataOnly: true})
	require.NoError(t, err)
	got, err := newDeploymentsRM(t, objectServer, false).ListResources(context.Background(), deployment, ListOptions{MetadataOnly: true})
	require.NoError(t, err)

	require.Len(t, got.Items, len(want.Items))
	for i := range want.Items {
		assert.Equal(t, want.Items[i].Object, got.Items[i].Object)
	}
	for _, accept := range viaObjects.accepts {
		assert.NotContains(t, accept, "as=PartialObjectMetadataList")
	}
}
