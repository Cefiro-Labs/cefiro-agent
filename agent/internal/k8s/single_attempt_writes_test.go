package k8s

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// A write whose first attempt failed with a server error (for example a 504
// apiserver timeout) may have committed. client-go retries any request on a 5xx
// with Retry-After, so a retried delete could come back NotFound and be
// reported as "mutation not started". Writes are therefore single-attempt on a
// server error. Reads still retry, and so does a 429, which the apiserver
// returns before any handler ran.
func TestWritesAreSingleAttemptOnServerErrors(t *testing.T) {
	var writes, reads, throttled atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "0")
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/namespaces/ns/configmaps/throttled" {
			if throttled.Add(1) == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"TooManyRequests","code":429}`))
				return
			}
			_, _ = w.Write([]byte(`{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"throttled","namespace":"ns"}}`))
			return
		}
		if r.Method == http.MethodGet {
			reads.Add(1)
		} else {
			writes.Add(1)
		}
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Timeout","code":504}`))
	}))
	defer server.Close()

	cfg, err := getK8sRestConfig(slog.New(slog.NewTextHandler(io.Discard, nil)), func() (*rest.Config, error) {
		return &rest.Config{Host: server.URL}, nil
	})
	require.NoError(t, err)
	client, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)
	configMaps := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("ns")
	ctx := context.Background()

	require.Error(t, configMaps.Delete(ctx, "gone", metav1.DeleteOptions{}))
	require.EqualValues(t, 1, writes.Load(), "a delete was retried after a server error")
	_, err = configMaps.Patch(ctx, "x", types.MergePatchType, []byte(`{}`), metav1.PatchOptions{})
	require.Error(t, err)
	require.EqualValues(t, 2, writes.Load(), "a patch was retried after a server error")

	_, err = configMaps.Patch(ctx, "throttled", types.MergePatchType, []byte(`{}`), metav1.PatchOptions{})
	require.NoError(t, err, "a 429 proves the write did not run, so it is still retried")
	require.EqualValues(t, 2, throttled.Load())

	_, err = configMaps.Get(ctx, "x", metav1.GetOptions{})
	require.Error(t, err)
	require.Greater(t, reads.Load(), int32(1), "reads keep client-go's retry on Retry-After")
}
