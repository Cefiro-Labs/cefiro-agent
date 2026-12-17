package eventbased

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// osdPodsRM serves a Rook namespace of OSD-like Pods, decoding every page
// freshly from JSON as client-go does, so a listed page costs what it costs
// in production.
type osdPodsRM struct {
	fakeObserver
	pods [][]byte
}

var (
	osdPodsOnce sync.Once
	osdPods     [][]byte
)

// newOSDPodsRM is a Rook namespace with 4,000 OSD-like Pods of about 10 KB of
// JSON each (managedFields stripped, as the scan ships them): about 40 MB per
// scan, more than the pipeline's byte budget.
func newOSDPodsRM() *osdPodsRM {
	osdPodsOnce.Do(func() {
		for i := range 4000 {
			osdPods = append(osdPods, osdPodJSON(i))
		}
	})
	return &osdPodsRM{pods: osdPods}
}

func (r *osdPodsRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	var source [][]byte
	switch {
	case gvk.Kind == "Pod" && opts.Namespace == "rook-ceph":
		source = r.pods
	case gvk.Kind == "CephCluster":
		source = [][]byte{[]byte(`{"apiVersion":"ceph.rook.io/v1","kind":"CephCluster","metadata":{"name":"rook-ceph","namespace":"rook-ceph","uid":"u","resourceVersion":"1"}}`)}
	default:
		return &unstructured.UnstructuredList{}, nil
	}
	start := 0
	if opts.Continue != "" {
		start, _ = strconv.Atoi(opts.Continue)
	}
	limit := int(opts.Limit)
	if limit <= 0 {
		limit = len(source)
	}
	end := min(start+limit, len(source))
	page := &unstructured.UnstructuredList{}
	for _, raw := range source[start:end] {
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, err
		}
		page.Items = append(page.Items, unstructured.Unstructured{Object: obj})
	}
	if end < len(source) {
		page.SetContinue(strconv.Itoa(end))
	}
	return page, nil
}

func osdContainer(name string, envs, mounts int) map[string]any {
	env := []any{}
	for i := range envs {
		if i%4 == 0 {
			env = append(env, map[string]any{"name": fmt.Sprintf("ROOK_ENV_%02d", i), "valueFrom": map[string]any{"fieldRef": map[string]any{"apiVersion": "v1", "fieldPath": "metadata.namespace"}}})
		} else {
			env = append(env, map[string]any{"name": fmt.Sprintf("ROOK_ENV_%02d", i), "value": fmt.Sprintf("value-%d", i)})
		}
	}
	volumeMounts := []any{}
	for i := range mounts {
		volumeMounts = append(volumeMounts, map[string]any{"name": fmt.Sprintf("vol-%02d", i), "mountPath": fmt.Sprintf("/var/lib/ceph/osd/p%d", i)})
	}
	return map[string]any{
		"name": name, "image": "quay.io/ceph/ceph:v19.2.3", "imagePullPolicy": "IfNotPresent",
		"command": []any{"ceph-osd"},
		"args":    []any{"--foreground", "--id", "123", "--fsid", "c1d2e3f4-aaaa-bbbb-cccc-0123456789ab", "--setuser", "ceph", "--setgroup", "ceph", "--crush-location=root=default host=node-123"},
		"env":     env, "volumeMounts": volumeMounts,
		"resources":       map[string]any{"limits": map[string]any{"memory": "4Gi"}, "requests": map[string]any{"cpu": "1", "memory": "4Gi"}},
		"securityContext": map[string]any{"privileged": true},
	}
}

func osdPodJSON(i int) []byte {
	labels := map[string]any{}
	for _, k := range []string{"app", "app.kubernetes.io/component", "app.kubernetes.io/instance", "app.kubernetes.io/managed-by", "app.kubernetes.io/name", "app.kubernetes.io/part-of", "ceph-osd-id", "ceph-version", "ceph_daemon_id", "ceph_daemon_type", "device-class", "osd", "osd-store", "pod-template-hash", "portable", "rook-version", "rook_cluster", "topology-location-host", "topology-location-root"} {
		labels[k] = fmt.Sprintf("v-%d", i)
	}
	volumes := []any{}
	for v := range 14 {
		volumes = append(volumes, map[string]any{"name": fmt.Sprintf("vol-%02d", v), "hostPath": map[string]any{"path": fmt.Sprintf("/var/lib/rook/osd-%d/%d", i, v), "type": "DirectoryOrCreate"}})
	}
	pod := map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{
			"name": fmt.Sprintf("rook-ceph-osd-%d-6d8f9c7b5-x7k2p", i), "namespace": "rook-ceph", "uid": fmt.Sprintf("0d3c9f6a-1b2c-4d5e-8f90-%012d", i),
			"resourceVersion": strconv.Itoa(100000000 + i), "creationTimestamp": "2026-10-01T10:00:00Z", "labels": labels,
			"ownerReferences": []any{map[string]any{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "rook-ceph-osd-1-6d8f9c7b5", "uid": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "controller": true}},
		},
		"spec": map[string]any{
			"initContainers": []any{osdContainer("blkdevmapper", 3, 3), osdContainer("activate", 20, 6), osdContainer("chown-container-data-dir", 3, 4)},
			"containers":     []any{osdContainer("osd", 30, 12), osdContainer("log-collector", 4, 3)},
			"volumes":        volumes, "nodeName": fmt.Sprintf("node-%d", i%300), "serviceAccountName": "rook-ceph-osd", "priorityClassName": "system-node-critical",
		},
		"status": map[string]any{
			"phase": "Running", "hostIP": "10.0.1.23", "podIP": "10.42.3.17",
			"conditions": []any{map[string]any{"type": "Ready", "status": "True", "lastTransitionTime": "2026-10-01T10:00:00Z"}, map[string]any{"type": "ContainersReady", "status": "True", "lastTransitionTime": "2026-10-01T10:00:00Z"}},
			"containerStatuses": []any{map[string]any{"name": "osd", "ready": true, "restartCount": 0, "image": "quay.io/ceph/ceph:v19.2.3",
				"imageID":     "quay.io/ceph/ceph@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
				"containerID": "containerd://0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", "state": map[string]any{"running": map[string]any{"startedAt": "2026-10-01T10:00:00Z"}}}},
		},
	}
	raw, err := json.Marshal(pod)
	if err != nil {
		panic(err)
	}
	return raw
}

// keptBytes measures what sets keep, independently of the budget's own
// accounting: the encoded JSON of each change, or the estimate of one left
// decoded.
func keptBytes(sets []*core.ChangeSet) int64 {
	var n int64
	for _, cs := range sets {
		for _, change := range cs.Updated {
			n += int64(len(change.RawJSON)) + int64(kube.EstimateJSONBytes(change.Data))
		}
	}
	return n
}

// Spec: scan-cycle-stale-cleanup criterion 16; agent-kinds-and-outbox
// criterion 14. A consumer that keeps every set it takes out of the change
// buffer (a reporting listener blocked at the reporting queue) never ends up
// with more than the pipeline's byte budget, however big the namespace: the
// scan waits for the budget, ships each Pod once as its exact JSON with no
// decoded maps, and its trailer still counts every batch.
func TestFullScanPipelineRetainsAtMostByteBudget(t *testing.T) {
	rm := newOSDPodsRM()
	synctest.Test(t, func(t *testing.T) {
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute})
		const budget = int64(fullScanRetainedBytes)

		scanDone := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), d.scanBudget())
			defer cancel()
			partial, err := d.runFullScan(ctx, func(cs *core.ChangeSet) error { return d.emitScanChangeSet(ctx, cs) })
			if err == nil && partial {
				err = errors.New("the scan was partial")
			}
			scanDone <- err
		}()

		var kept, delivered []*core.ChangeSet
		var trailer *core.ChangeSet
		var peak, total int64
		waits := 0
		for trailer == nil {
			synctest.Wait()
			took := false
			for more := true; more; {
				select {
				case cs := <-d.GetChanges():
					took = true
					if cs.Metadata.IsFinalBatch {
						trailer = cs
						continue
					}
					kept = append(kept, cs)
				default:
					more = false
				}
			}
			peak = max(peak, keptBytes(kept))
			require.LessOrEqual(t, keptBytes(kept), budget, "the consumer keeps more than the pipeline's byte budget")
			if took || trailer != nil {
				continue
			}
			select {
			case err := <-scanDone:
				t.Fatalf("the scan ended before its trailer: %v", err)
			default:
			}
			// Nothing more comes while the consumer keeps what it took: the
			// scan waits for the budget. The listener queues its oldest set.
			waits++
			total += keptBytes(kept[:1])
			kept[0].Release()
			delivered = append(delivered, kept[0])
			kept = kept[1:]
		}
		require.NoError(t, <-scanDone)
		for _, cs := range kept {
			total += keptBytes([]*core.ChangeSet{cs})
			cs.Release()
		}
		delivered = append(delivered, kept...)
		// Every set gave its bytes back: the whole budget fits again at once.
		done, cancel := context.WithCancel(t.Context())
		cancel()
		probe := &core.ChangeSet{}
		require.NoError(t, d.scanBytes.Hold(done, probe, budget), "every set gave its bytes back")
		probe.Release()

		assert.Greater(t, total, budget, "the scan is bigger than the budget, or nothing was bounded")
		assert.Positive(t, waits, "the scan waited for the budget")
		t.Logf("scan=%.1f MiB budget=%d MiB peak_kept=%.1f MiB waits=%d", float64(total)/(1<<20), budget>>20, float64(peak)/(1<<20), waits)

		pods, batches := map[string]int{}, 0
		for _, cs := range delivered {
			if cs.Metadata.ScanType != "full" {
				continue // the capacity census, sent first
			}
			batches++
			for _, change := range cs.Updated {
				require.Nil(t, change.Data, "%s keeps its decoded document", change.Identifier.Name)
				require.NotEmpty(t, change.RawJSON, change.Identifier.Name)
				if change.Identifier.Kind == "Pod" {
					pods[change.Identifier.Name]++
				}
			}
		}
		assert.Len(t, pods, len(rm.pods), "every Pod ships")
		for name, n := range pods {
			require.Equal(t, 1, n, "%s ships once", name)
		}
		assert.Equal(t, batches+1, trailer.Metadata.TotalBatches, "the trailer counts every data batch")
	})
}

// BenchmarkFullScanPipelineHeldHeap reports the heap that full-scan sets keep
// when their consumer keeps every set it takes (an agent whose reporting
// stopped draining) and the scan waits for the byte budget. A reference figure
// for the chart's memory guidance, not a gate: before the byte budget, eight
// slots of decoded batches held about 280 MB on 4,000 OSD Pods.
func BenchmarkFullScanPipelineHeldHeap(b *testing.B) {
	rm := newOSDPodsRM()
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	for b.Loop() {
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute})
		base := heap()
		ctx, cancel := context.WithCancel(context.Background())
		// next carries the size of each set the scan is about to emit, so the
		// consumer knows, without timing, when the scan waits for the budget.
		next := make(chan int64, 1)
		scanDone := make(chan error, 1)
		go func() {
			_, err := d.runFullScan(ctx, func(cs *core.ChangeSet) error {
				select {
				case next <- retainedBytes(cs):
				case <-ctx.Done():
				}
				return d.emitScanChangeSet(ctx, cs)
			})
			scanDone <- err
		}()
		var kept []*core.ChangeSet
		// Take each set while it fits: the first that does not waits for
		// bytes the consumer never gives back.
		for keptBytes(kept)+<-next <= fullScanRetainedBytes {
			cs := <-d.GetChanges()
			kept = append(kept, cs)
			if cs.Metadata.IsFinalBatch {
				b.Fatal("the scan ended within the budget: the fixture is too small")
			}
		}
		// The scan, its listed page and its next batch go; the sets it handed
		// on stay with the consumer.
		cancel()
		<-scanDone
		b.ReportMetric(float64(heap()-base)/(1<<20), "held-MiB")
		b.ReportMetric(float64(keptBytes(kept))/(1<<20), "kept-JSON-MiB")
		runtime.KeepAlive(kept)
		runtime.KeepAlive(d)
	}
}
