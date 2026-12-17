package nodefs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stest "k8s.io/client-go/testing"
)

func TestCollector_CollectOnce_ListError(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cs.PrependReactor("list", "nodes", func(action k8stest.Action) (bool, runtime.Object, error) {
		return true, nil, context.DeadlineExceeded
	})

	var logs bytes.Buffer
	c := NewCollector(slog.New(slog.NewTextHandler(&logs, nil)), cs, &recordingGetter{}, func(*pb.CommandResult) error {
		t.Fatal("send should not be called on list error")
		return nil
	})
	c.collectOnce(context.Background())
	// Warn, not Debug: the deployed level is INFO and an empty panel must not
	// look like "no data".
	assert.Contains(t, logs.String(), "level=WARN")
	assert.Contains(t, logs.String(), "node list failed")
}

// A node whose summary cannot be fetched contributes no series, and the other
// nodes' series still ship in the same cycle.
func TestCollector_CollectOnce_SummaryErrorSkipped(t *testing.T) {
	cs := fake.NewSimpleClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "bad-node"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "good-node"}})

	fetchSummary := func(_ context.Context, name string) ([]byte, error) {
		if name == "bad-node" {
			return nil, errors.New("summary failed")
		}
		return []byte(`{"node":{"fs":{"availableBytes":300,"capacityBytes":1000}}}`), nil
	}

	var sent []*pb.CommandResult
	c := NewCollector(slog.New(slog.NewTextHandler(io.Discard, nil)), cs, summaries(t, fetchSummary), func(r *pb.CommandResult) error {
		sent = append(sent, r)
		return nil
	})
	c.collectOnce(context.Background())
	require.Len(t, sent, 1)
	for _, series := range sent[0].GetScrapedMetrics().GetTimeseries() {
		for _, l := range series.GetLabels() {
			if l.GetName() == "cefiro_name" {
				assert.Equal(t, "good-node", l.GetValue())
			}
		}
	}
	assert.Len(t, sent[0].GetScrapedMetrics().GetTimeseries(), 2, "avail and capacity of the healthy node only")
}

// Kubelet spec criterion 17: Start runs a collection owner that sends a batch
// at once and every 30 seconds; Stop ends it within the bubble.
func TestCollector_StartStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
		cs := fake.NewSimpleClientset(node)

		var mu sync.Mutex
		var batches []*pb.CommandResult
		sent := func() int {
			mu.Lock()
			defer mu.Unlock()
			return len(batches)
		}
		c := NewCollector(slog.New(slog.NewTextHandler(io.Discard, nil)), cs, &recordingGetter{}, func(r *pb.CommandResult) error {
			mu.Lock()
			defer mu.Unlock()
			batches = append(batches, r)
			return nil
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, c.Start(ctx))
		time.Sleep(30*time.Second - time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, sent(), "one batch at start, none before the 30 s tick")
		time.Sleep(15 * time.Second) // past the first tick, before the second
		synctest.Wait()
		require.NoError(t, c.Stop(context.Background()))

		require.Equal(t, 2, sent(), "one batch at start and one on the tick")
		mu.Lock()
		defer mu.Unlock()
		assert.Len(t, batches[0].GetScrapedMetrics().GetTimeseries(), 2, "avail and capacity of the listed node")
	})
}
