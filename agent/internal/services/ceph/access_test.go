package ceph

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// recordingObserver records every list and watch the manager sends.
type recordingObserver struct {
	kube.ResourceObserver
	mu    sync.Mutex
	reads []kube.Access
}

func (r *recordingObserver) note(verb string, gvk schema.GroupVersionKind, opts kube.ListOptions) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads = append(r.reads, kube.ReadAccess(gvk, opts.FieldSelector, false, verb)...)
}

func (r *recordingObserver) recorded() []kube.Access {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]kube.Access(nil), r.reads...)
}

func (r *recordingObserver) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	r.note("list", gvk, opts)
	return r.ResourceObserver.ListResources(ctx, gvk, opts)
}

func (r *recordingObserver) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (watch.Interface, error) {
	r.note("watch", gvk, opts)
	return r.ResourceObserver.WatchResources(ctx, gvk, opts)
}

// Spec: docs/specs/agent-connection.md, criterion 29. The pre-flight reviews
// what the connection manager declares; every read it makes (CephClusters,
// then per Rook namespace the mon Secret, the mon-endpoints ConfigMap and the
// daemon Pods) is covered, the Secret by name as the chart grants it.
func TestRequiredAccessCoversTheConnectionReads(t *testing.T) {
	rec := &recordingObserver{ResourceObserver: newFakeRM()}
	mgr := newTestConnManager(newTestDependencies(), rec, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, mgr.Start(ctx))
	defer func() { _ = mgr.Stop(context.Background()) }()

	kinds := func() map[string]bool {
		seen := map[string]bool{}
		for _, r := range rec.recorded() {
			seen[r.Verb+" "+r.Resource] = true
		}
		return seen
	}
	require.True(t, waitFor(func() bool {
		seen := kinds()
		return seen["list cephclusters"] && seen["watch cephclusters"] && seen["watch secrets"] && seen["watch configmaps"] && seen["watch pods"]
	}), "the manager reads every kind: %v", kinds())

	declared := RequiredAccess(nil)
	for _, read := range rec.recorded() {
		require.Truef(t, slicesContainsCovering(declared, read), "%+v is not in RequiredAccess", read)
	}
	require.Contains(t, declared, kube.Access{Verb: "get", Resource: "secrets", Name: "rook-ceph-mon"})
	for _, a := range declared {
		require.False(t, a.Optional, "%+v: without it Ceph stays idle", a)
	}
}

func slicesContainsCovering(declared []kube.Access, read kube.Access) bool {
	for _, a := range declared {
		if a.Verb == read.Verb && a.Group == read.Group && a.Resource == read.Resource && (a.Name == "" || a.Name == read.Name) {
			return true
		}
	}
	return false
}

// Spec: docs/specs/agent-connection.md criterion 92. With the chart's
// rbac.cephNamespaces (AGENT_CEPH_NAMESPACES) the rook-ceph-mon Secret is
// reviewed in each of those namespaces and nowhere cluster-wide; without
// them, cluster-wide as before.
func TestCephAccessIsReviewedInEachCephNamespace(t *testing.T) {
	secrets := func(access []kube.Access) []kube.Access {
		var out []kube.Access
		for _, a := range access {
			if a.Resource == "secrets" {
				out = append(out, a)
			}
		}
		return out
	}
	var want []kube.Access
	for _, ns := range []string{"rook-ceph", "ceph-two"} {
		for _, verb := range []string{"get", "list", "watch"} {
			want = append(want, kube.Access{Verb: verb, Resource: "secrets", Name: "rook-ceph-mon", Namespace: ns})
		}
	}
	require.Equal(t, want, secrets(RequiredAccess([]string{"rook-ceph", "ceph-two"})))
	for _, a := range secrets(RequiredAccess(nil)) {
		require.Empty(t, a.Namespace)
	}
	require.Len(t, secrets(RequiredAccess(nil)), 3)
	// Only the Secret moves: every other read stays cluster-wide.
	for _, a := range RequiredAccess([]string{"rook-ceph"}) {
		if a.Resource != "secrets" {
			require.Empty(t, a.Namespace, "%+v", a)
		}
	}
}
