package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

// podPagesServer answers Pod lists page by page, as the apiserver does: each
// page holds the requested number of pods, each with `padding` bytes of
// annotation that the answer keeps and `managedFields` bytes that it strips.
// pages is how many pages the collection has; 0 means it never ends.
type podPagesServer struct {
	pages, padding, managedFields int
	requests                      atomic.Int32
}

func (s *podPagesServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := int(s.requests.Add(1))
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items := make([]map[string]any, limit)
	for i := range items {
		items[i] = map[string]any{
			"apiVersion": "v1", "kind": "Pod",
			"metadata": map[string]any{
				"name": fmt.Sprintf("pod-%d-%d", n, i), "namespace": "ns",
				"annotations":   map[string]any{"padding": strings.Repeat("p", s.padding)},
				"managedFields": []any{map[string]any{"manager": "kubelet", "operation": "Update", "fieldsV1": map[string]any{"f:status": strings.Repeat("m", s.managedFields)}}},
			},
		}
	}
	next := strconv.Itoa(n)
	if s.pages > 0 && n >= s.pages {
		next = ""
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "PodList", "metadata": map[string]any{"continue": next, "resourceVersion": "7"}, "items": items})
}

func podListResourceManager(t *testing.T, server *podPagesServer) *kube.ResourceManager {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	client, err := dynamic.NewForConfig(&rest.Config{Host: httpServer.URL})
	require.NoError(t, err)
	podMapping := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Version: "v1", Resource: "pods"}, Scope: meta.RESTScopeNamespace}, nil
	}
	rm, err := kube.NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), podMapping, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	return rm
}

// A list_resources without page_size stops reading pages as soon as its
// answer is certain to pass the 8 MiB cap, and answers the same refusal; an
// answer under the cap is complete however large the listing it was stripped
// from (agent-commands criterion 24).
func TestListResourcesStopsAtResponseCap(t *testing.T) {
	request := &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "ns"}

	t.Run("an endless listing stops past the cap", func(t *testing.T) {
		// About 1.1 MiB of answer per 1,000-pod page, and three times that
		// listed.
		server := &podPagesServer{padding: 1024, managedFields: 2048}
		result := HandleListResources(context.Background(), "cmd", podListResourceManager(t, server), request, readsIn("ns")).GetListResourcesResponse()
		require.Equal(t, "resource list exceeds 8 MiB; request a smaller page or narrower selector", result.Error)
		require.Empty(t, result.JsonOutput)
		// The eighth page takes the answer past 8 MiB.
		require.LessOrEqual(t, server.requests.Load(), int32(8), "pages read after the answer was certain to be refused")
	})

	t.Run("an answer under the cap is complete", func(t *testing.T) {
		// Seven pages: about 7.7 MiB of answer, stripped from 22 MiB listed.
		server := &podPagesServer{pages: 7, padding: 1024, managedFields: 2048}
		result := HandleListResources(context.Background(), "cmd", podListResourceManager(t, server), request, readsIn("ns")).GetListResourcesResponse()
		require.Empty(t, result.Error)
		require.LessOrEqual(t, len(result.JsonOutput), maxListJSONBytes)
		var pods []map[string]any
		require.NoError(t, json.Unmarshal([]byte(result.JsonOutput), &pods))
		require.Len(t, pods, 7*maxListItems)
		require.NotContains(t, result.JsonOutput, "managedFields")
		require.Equal(t, "7", result.ResourceVersion)
	})
}
