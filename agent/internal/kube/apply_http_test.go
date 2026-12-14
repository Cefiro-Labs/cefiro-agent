package kube

import (
	"context"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"io"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestApplyHTTPContractAndConflict(t *testing.T) {
	for _, dry := range []bool{false, true} {
		t.Run(map[bool]string{false: "apply", true: "dry-run"}[dry], func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				require.Equal(t, http.MethodPatch, r.Method)
				require.Equal(t, "application/apply-patch+yaml", r.Header.Get("Content-Type"))
				require.Equal(t, fieldManagerName, r.URL.Query().Get("fieldManager"))
				require.Empty(t, r.URL.Query().Get("force"))
				if dry {
					require.Equal(t, "All", r.URL.Query().Get("dryRun"))
				} else {
					require.Empty(t, r.URL.Query().Get("dryRun"))
				}
				raw, _ := io.ReadAll(r.Body)
				var obj map[string]interface{}
				require.NoError(t, json.Unmarshal(raw, &obj))
				require.NotContains(t, obj, "status")
				metadata := obj["metadata"].(map[string]interface{})
				for _, key := range []string{"resourceVersion", "uid", "managedFields", "finalizers", "ownerReferences"} {
					require.NotContains(t, metadata, key)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","message":"conflict with controller","code":409}`))
			}))
			defer server.Close()
			client, err := dynamic.NewForConfig(&rest.Config{Host: server.URL})
			require.NoError(t, err)
			desired := &unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]interface{}{"name": "cfg", "namespace": "ns", "resourceVersion": "7", "uid": "old"}, "data": map[string]interface{}{"key": "desired"}, "status": map[string]interface{}{"phase": "managed"}}}
			before := desired.DeepCopy()
			_, err = serverSideApply(context.Background(), client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("ns"), desired, fieldManagerName, dry)
			require.True(t, k8serrors.IsConflict(err), "%v", err)
			require.Equal(t, 1, calls, "conflict must not fall back to force or replacement")
			require.Equal(t, before, desired, "validation must not mutate desired input")
		})
	}
}
