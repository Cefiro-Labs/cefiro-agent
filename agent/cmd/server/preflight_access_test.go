package main

import (
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Spec: docs/specs/agent-connection.md, criterion 29. The entrypoint's
// pre-flight reviews what discovery and the Ceph connection manager declare:
// a ClusterRole without watch on DaemonSets (watched per Rook namespace, and
// missing from the old hand-kept table) stops the agent; one without the
// optional snapshot kinds starts.
func TestPreflightReviewsTheDeclaredAccess(t *testing.T) {
	run := func(denied func(authorizationv1.ResourceAttributes) bool) error {
		mux := http.NewServeMux()
		mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"gitVersion": "v1.33.0"})
		})
		mux.HandleFunc("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", func(w http.ResponseWriter, r *http.Request) {
			var review authorizationv1.SelfSubjectAccessReview
			if err := json.NewDecoder(r.Body).Decode(&review); err != nil || review.Spec.ResourceAttributes == nil {
				http.Error(w, "bad review", http.StatusBadRequest)
				return
			}
			review.Status.Allowed = !denied(*review.Spec.ResourceAttributes)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(&review)
		})
		kube := httptest.NewServer(mux)
		defer kube.Close()
		// JSON, so the fake apiserver can read each review.
		cs, err := kubernetes.NewForConfig(&rest.Config{Host: kube.URL, Timeout: 2 * time.Second,
			ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
		require.NoError(t, err)

		api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			http.NotFound(w, r)
		}))
		defer api.Close()
		host, portStr, err := net.SplitHostPort(api.Listener.Addr().String())
		require.NoError(t, err)
		port, err := strconv.Atoi(portStr)
		require.NoError(t, err)
		cfg := minimalTestConfig()
		cfg.API = config.APIConfig{Host: host, HTTP: config.HTTPConfig{Port: port, Scheme: "https"}, TLS: config.TLSConfig{InsecureSkipVerify: true}}
		return runPreFlight(context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil)), cs, &fakeTokenManager{}, cfg)
	}

	require.NoError(t, run(func(authorizationv1.ResourceAttributes) bool { return false }))
	err := run(func(a authorizationv1.ResourceAttributes) bool {
		return a.Verb == "watch" && a.Group == "apps" && a.Resource == "daemonsets"
	})
	require.Error(t, err)
	require.False(t, agenterrors.IsTransient(err), "%v", err)
	require.Contains(t, err.Error(), "daemonsets")
	// The termination message names the failed check and the denial; no
	// severity or error-type prefix stands between them.
	require.Equal(t, "preflight_failed: checker rbac_permission: kubernetes rbac check failed: permission denied: missing permission to 'watch' resource 'daemonsets' in group 'apps'. Reason: ",
		exitOutcome{code: exitCodeFailure, reason: exitPreflightFailed, detail: err.Error()}.message())
	require.NoError(t, run(func(a authorizationv1.ResourceAttributes) bool { return a.Group == "snapshot.storage.k8s.io" }))
	require.NoError(t, run(func(a authorizationv1.ResourceAttributes) bool { return a.Subresource == "log" }), "a role without pods/log starts")
}

var updatePreflightAccess = flag.Bool("update-preflight-access", false, "rewrite testdata/preflight_access.json")

// preflightAccessEntry is one review in testdata/preflight_access.json.
type preflightAccessEntry struct {
	Verb        string `json:"verb"`
	Group       string `json:"group"`
	Resource    string `json:"resource"`
	Subresource string `json:"subresource,omitempty"`
	Name        string `json:"name,omitempty"`
	Optional    bool   `json:"optional,omitempty"`
}

// Spec: docs/specs/agent-connection.md, criterion 29. testdata/
// preflight_access.json is what the pre-flight reviews, once each (access one
// component requires and another declares optional is required). The chart
// test test_every_toggle_grants_what_preflight_reviews
// (tests/unit/test_helm_agent_hardening.py) checks that every RBAC toggle
// grants all of it, so a kind discovery starts reading without a chart grant
// fails CI instead of stopping every upgraded agent at pre-flight.
func TestPreflightAccessMatchesTheChartContract(t *testing.T) {
	index := map[preflightAccessEntry]int{}
	var got []preflightAccessEntry
	for _, a := range preflightAccess(nil) {
		e := preflightAccessEntry{Verb: a.Verb, Group: a.Group, Resource: a.Resource, Subresource: a.Subresource, Name: a.Name}
		if i, seen := index[e]; seen {
			got[i].Optional = got[i].Optional && a.Optional
			continue
		}
		index[e] = len(got)
		e.Optional = a.Optional
		got = append(got, e)
	}
	slices.SortFunc(got, func(a, b preflightAccessEntry) int {
		return cmp.Or(cmp.Compare(a.Group, b.Group), cmp.Compare(a.Resource, b.Resource), cmp.Compare(a.Subresource, b.Subresource), cmp.Compare(a.Name, b.Name), cmp.Compare(a.Verb, b.Verb))
	})
	path := filepath.Join("testdata", "preflight_access.json")
	if *updatePreflightAccess {
		raw, err := json.MarshalIndent(got, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, append(raw, '\n'), 0o644))
	}
	raw, err := os.ReadFile(path)
	require.NoError(t, err, "go test ./cmd/server -run TestPreflightAccessMatchesTheChartContract -update-preflight-access")
	var want []preflightAccessEntry
	require.NoError(t, json.Unmarshal(raw, &want))
	require.Equal(t, want, got, "the pre-flight access changed: rerun with -update-preflight-access and check the chart test")
}
