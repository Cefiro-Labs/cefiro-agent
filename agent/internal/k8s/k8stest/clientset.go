// Package k8stest builds the Kubernetes clientset production uses over an
// in-process handler, for tests whose code reads the API server through the
// real client (k8s.ServerVersionWithin refuses client-go's fake discovery).
// Tests only: a production import would make its reachability baseline
// entries stale, which fails script/check-reachability.sh.
package k8stest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// NewClientset returns what kubernetes.NewForConfig builds, so Discovery() is
// a *discovery.DiscoveryClient with a REST client, with every request served
// by handler in the calling goroutine: no listener and no goroutine, so it
// also runs inside a synctest bubble. A request whose context ends while
// handler runs fails with the context's error, as it would over the network;
// a handler that models a hung API server waits on r.Context().Done().
func NewClientset(t testing.TB, handler http.HandlerFunc) *kubernetes.Clientset {
	t.Helper()
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: "http://apiserver.k8stest", Transport: inProcess(handler)})
	if err != nil {
		t.Fatalf("k8stest: build the clientset: %v", err)
	}
	return cs
}

// ServeVersion answers GET /version with gitVersion, and anything else with 404.
func ServeVersion(gitVersion string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/version" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(version.Info{GitVersion: gitVersion})
	}
}

type inProcess http.HandlerFunc

func (h inProcess) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	h(rec, r)
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	res := rec.Result()
	res.Request = r
	return res, nil
}
