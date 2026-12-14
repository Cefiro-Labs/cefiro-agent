package k8s

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Agent connection criterion 40: client-go follows up to ten redirects, and
// its bearer round tripper sets the agent's own token on every request
// whatever the host. A redirect from the API server (or an extension API
// server or kubelet behind it) would hand that token to the host it names.
// Every client built from the agent's rest.Config refuses: the request is an
// error, and the named host, another one or another path on the API server,
// receives nothing. 304 Not Modified is not a redirect and still answers.
func TestRestConfigRefusesRedirects(t *testing.T) {
	var mu sync.Mutex
	var followed []string
	record := func(r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		followed = append(followed, r.Host+r.URL.Path+" Authorization="+r.Header.Get("Authorization"))
	}
	take := func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := followed
		followed = nil
		return out
	}
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		record(r)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(other.Close)
	var location atomic.Value
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/followed") {
			record(r)
			_, _ = io.WriteString(w, `{}`)
			return
		}
		if r.URL.Path == "/not-modified" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		http.Redirect(w, r, location.Load().(string), http.StatusFound)
	}))
	t.Cleanup(api.Close)

	cfg, err := getK8sRestConfig(slog.New(slog.NewTextHandler(io.Discard, nil)), func() (*rest.Config, error) {
		return &rest.Config{Host: api.URL, BearerToken: "agent-sa-token"}, nil
	})
	require.NoError(t, err)
	typed, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	dyn, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)
	disco, err := discovery.NewDiscoveryClientForConfig(cfg)
	require.NoError(t, err)
	ctx := context.Background()
	rc := typed.CoreV1().RESTClient().(*rest.RESTClient)
	rawGet := func(url string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		require.NoError(t, err)
		resp, err := rc.Client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
		return resp, err
	}
	requests := map[string]func() error{
		"typed list": func() error {
			_, err := typed.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
			return err
		},
		"dynamic get": func() error {
			_, err := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("ns").Get(ctx, "x", metav1.GetOptions{})
			return err
		},
		"discovery": func() error {
			_, _, err := disco.ServerGroupsAndResources()
			return err
		},
		// What the kubelet proxy route sends with: the REST client's own
		// HTTP client, outside client-go's request handling.
		"node proxy": func() error {
			_, err := rawGet(rc.Get().Resource("nodes").Name("n1").SubResource("proxy").Suffix("stats", "summary").URL().String())
			return err
		},
	}
	for _, target := range []string{other.URL + "/followed", "/followed/api/v1/secrets"} {
		location.Store(target)
		for name, do := range requests {
			err := do()
			assert.Empty(t, take(), "%s, redirect to %s: the named host received a request", name, target)
			assert.Error(t, err, "%s, redirect to %s", name, target)
		}
	}
	resp, err := rawGet(api.URL + "/not-modified")
	require.NoError(t, err)
	require.Equal(t, http.StatusNotModified, resp.StatusCode)
}
