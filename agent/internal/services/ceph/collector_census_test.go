package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// censusRM answers the capacity census lists and counts the Node lists.
type censusRM struct {
	mu        sync.Mutex
	nodeLists []kube.ListOptions
}

func (r *censusRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	obj := func(namespace, name, uid string) unstructured.Unstructured {
		u := unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": name, "uid": uid}}}
		if namespace != "" {
			u.SetNamespace(namespace)
		}
		return u
	}
	list := &unstructured.UnstructuredList{}
	switch gvk.Kind {
	case "Namespace":
		list.Items = []unstructured.Unstructured{obj("", "kube-system", "installation-uid")}
	case "CephCluster":
		list.Items = []unstructured.Unstructured{obj("ns-a", "ceph", "cluster-a"), obj("ns-b", "ceph", "cluster-b")}
	case "Node":
		r.mu.Lock()
		r.nodeLists = append(r.nodeLists, opts)
		r.mu.Unlock()
		list.Items = []unstructured.Unstructured{obj("", "node-1", "node-uid-1")}
	case "Pod":
	default:
		return nil, errors.New("unexpected kind " + gvk.Kind)
	}
	return list, nil
}

func (r *censusRM) WatchResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (watch.Interface, error) {
	return nil, errors.New("no watches in this test")
}

func (r *censusRM) nodeListCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.nodeLists)
}

// Criterion 18 (ceph-connection-and-collection): one collection cycle lists the Nodes
// once, from the watch cache, however many namespaces it collects; each
// namespace still publishes its census.
func TestCollectAllListsNodesOnce(t *testing.T) {
	rm := &censusRM{}
	deps := newTestDependencies()
	osdDump := []byte(`{"epoch":7,"fsid":"` + uuid.NewString() + `","osds":[{"osd":0}]}`)
	deps.clientFactory = func(ci CephConnInfo) CephClient {
		mock := newMockCephClient(ci).withDefaultCollectResponses()
		mock.monByPrefix["osd dump"] = osdDump
		mock.monByPrefix["osd metadata"] = []byte(`[]`)
		return mock
	}
	manager := newTestConnManager(deps, rm, nil)
	for _, ns := range []string{"ns-a", "ns-b"} {
		info := readyConnInfo(ns)
		manager.conns[ns] = &info
	}
	collector := collectorFor(manager, quietLogger(), time.Minute)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })
	auto := NewCephAutoCollector(manager, collector, quietLogger(), time.Minute, 200)

	auto.collectAll(context.Background())
	require.Equal(t, 1, rm.nodeListCount(), "one Node listing per cycle")
	require.Equal(t, "0", rm.nodeLists[0].ResourceVersion, "served from the watch cache")
	census := map[string]bool{}
	for _, ch := range drainChanges(auto) {
		if ch.Resource == "ceph_capacity_inventory" {
			census[ch.Namespace] = true
		}
	}
	require.Equal(t, map[string]bool{"ns-a": true, "ns-b": true}, census)

	auto.collectAll(context.Background())
	require.Equal(t, 2, rm.nodeListCount(), "the next cycle lists afresh")
}

// cancellingClient cancels its caller's context while answering `osd df`.
type cancellingClient struct {
	*mockCephClient
	cancel atomic.Pointer[context.CancelFunc]
	closes *atomic.Int32
}

func (c *cancellingClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	_ = json.Unmarshal(args, &req)
	if req["prefix"] == "osd df" {
		if cancel := c.cancel.Load(); cancel != nil {
			(*cancel)()
		}
	}
	return c.mockCephClient.MonCommand(ctx, args)
}

func (c *cancellingClient) Close(ctx context.Context) error {
	c.closes.Add(1)
	return c.mockCephClient.Close(ctx)
}

// slowClient answers `osd df` only after its context ends.
type slowClient struct {
	*mockCephClient
	closes *atomic.Int32
}

func (c *slowClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	_ = json.Unmarshal(args, &req)
	if req["prefix"] == "osd df" {
		<-ctx.Done()
		return nil, "", ctx.Err()
	}
	return c.mockCephClient.MonCommand(ctx, args)
}

func (c *slowClient) Close(ctx context.Context) error {
	c.closes.Add(1)
	return c.mockCephClient.Close(ctx)
}

// Criterion 10 (ceph-connection-and-collection): a collect whose caller cancels (or whose
// caller's shorter deadline expires, as the diagnostic snapshot's does) is
// discarded and keeps the shared cached connection. The collect's own budget
// running out on a live caller is TestBudgetExpiryKeepsConnection.
func TestCollect_CallerCancellationKeepsSharedConnection(t *testing.T) {
	info := readyConnInfo("rook-ceph")
	var connects, closes atomic.Int32
	client := &cancellingClient{mockCephClient: newMockCephClient(info).withDefaultCollectResponses(), closes: &closes}
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient {
		connects.Add(1)
		return client
	}
	collector := collectorFor(mgrWithConnInfoDeps(deps, info), quietLogger(), time.Minute)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })

	_, err := collector.Collect(context.Background(), info.Namespace)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	client.cancel.Store(&cancel)
	_, err = collector.Collect(ctx, info.Namespace)
	require.ErrorIs(t, err, context.Canceled)
	client.cancel.Store(nil)
	require.Zero(t, closes.Load(), "the caller going away must not close the shared connection")

	_, err = collector.Collect(context.Background(), info.Namespace)
	require.NoError(t, err)
	require.EqualValues(t, 1, connects.Load(), "the cached connection survived the cancellation")

	// A caller deadline shorter than the collect budget (the diagnostic
	// snapshot's) keeps the connection.
	var slowCloses atomic.Int32
	slow := &slowClient{mockCephClient: newMockCephClient(info).withDefaultCollectResponses(), closes: &slowCloses}
	slowDeps := newTestDependencies()
	slowDeps.clientFactory = func(CephConnInfo) CephClient { return slow }
	budgeted := collectorFor(mgrWithConnInfoDeps(slowDeps, info), quietLogger(), time.Minute)
	t.Cleanup(func() { _ = budgeted.CloseConnections(context.Background()) })
	callerDeadline, cancelCaller := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelCaller()
	_, err = budgeted.Collect(callerDeadline, info.Namespace)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, slowCloses.Load(), "the caller's own deadline says nothing about the connection")
}

// ConfirmKindAbsent: this fake has no CRD read, so it never confirms an absence.
func (r *censusRM) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return fmt.Errorf("fake reader cannot confirm %s is absent", gvk.Kind)
}
