package nodefs

import (
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func TestBuildSeries(t *testing.T) {
	raw := []byte(`{"node":{"nodeName":"w1","fs":{"availableBytes":300,"capacityBytes":1000,"usedBytes":700}}}`)
	series, err := buildSeries("w1", raw, 12345)
	if err != nil {
		t.Fatalf("buildSeries: %v", err)
	}
	if len(series) != 2 {
		t.Fatalf("want 2 series, got %d", len(series))
	}
	// Index by metric name.
	got := map[string]float64{}
	for _, ts := range series {
		var name string
		labels := map[string]string{}
		for _, l := range ts.GetLabels() {
			labels[l.GetName()] = l.GetValue()
			if l.GetName() == "__name__" {
				name = l.GetValue()
			}
		}
		if labels["cefiro_type"] != "node" || labels["cefiro_name"] != "w1" {
			t.Errorf("%s: bad labels %v", name, labels)
		}
		if len(ts.GetSamples()) != 1 || ts.GetSamples()[0].GetTimestamp() != 12345 {
			t.Errorf("%s: bad samples %v", name, ts.GetSamples())
		}
		got[name] = ts.GetSamples()[0].GetValue()
	}
	if got[availMetric] != 300 || got[capacityMetric] != 1000 {
		t.Errorf("values: avail=%v capacity=%v, want 300/1000", got[availMetric], got[capacityMetric])
	}
}

func TestBuildSeriesEmptyAndBad(t *testing.T) {
	// No fs stats → nil, no error (node reports nothing usable).
	if s, err := buildSeries("w1", []byte(`{"node":{}}`), 1); err != nil || s != nil {
		t.Errorf("empty fs: got (%v, %v), want (nil, nil)", s, err)
	}
	// Zero capacity → nil (avoids a divide-by-zero series downstream).
	if s, err := buildSeries("w1", []byte(`{"node":{"fs":{"availableBytes":0,"capacityBytes":0}}}`), 1); err != nil || s != nil {
		t.Errorf("zero capacity: got (%v, %v), want (nil, nil)", s, err)
	}
	// Malformed JSON → error.
	if _, err := buildSeries("w1", []byte(`{bad`), 1); err == nil {
		t.Error("malformed JSON: want error, got nil")
	}
}

// Without a kubelet getter there is no summary source: the collector never
// falls back to its own uncapped nodes/proxy request (a body read with no size
// limit, through a subresource that also authorizes kubelet exec), and it
// refuses to start.
func TestCollector_NoKubeletGetterNeverUsesNodeProxy(t *testing.T) {
	var proxied atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/proxy") {
			proxied.Add(1)
			_, _ = w.Write([]byte(`{"node":{"fs":{"availableBytes":100,"capacityBytes":200}}}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)

	client, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	if err != nil {
		t.Fatal(err)
	}

	c := NewCollector(slog.New(slog.NewTextHandler(io.Discard, nil)), client, nil, nil)
	if err := c.Start(context.Background()); !errors.Is(err, errNoKubelet) {
		_ = c.Stop(context.Background())
		t.Fatalf("Start without a kubelet getter = %v, want errNoKubelet", err)
	}
	if n := proxied.Load(); n != 0 {
		t.Fatalf("the collector issued %d nodes/proxy requests", n)
	}
}

// A total per-node failure must be visible at the deployed INFO level, otherwise
// an empty "Node disk available" panel is indistinguishable from "no data".
func TestCollector_collectOnce_AllNodesFail_WarnsAtInfoLevel(t *testing.T) {

	fetchSummary := func(context.Context, string) ([]byte, error) {
		return nil, errors.New("nodes/proxy forbidden")
	}

	var buf bytes.Buffer
	client := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}})
	c := NewCollector(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})),
		client, summaries(t, fetchSummary), func(*pb.CommandResult) error { return nil })
	c.collectOnce(context.Background())

	if !strings.Contains(buf.String(), "node-fs collection produced no series") {
		t.Fatalf("expected a warning at INFO level, got: %q", buf.String())
	}
}

func TestCollector_collectOnce_ParseError(t *testing.T) {

	client := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}})
	fetchSummary := func(_ context.Context, _ string) ([]byte, error) {
		return []byte(`not-json`), nil
	}

	var sent int
	c := NewCollector(slog.New(slog.NewTextHandler(io.Discard, nil)), client, summaries(t, fetchSummary), func(*pb.CommandResult) error {
		sent++
		return nil
	})
	c.collectOnce(context.Background())
	assertZero(t, sent)
}

func assertZero(t *testing.T, got int) {
	t.Helper()
	if got != 0 {
		t.Fatalf("want 0 sends, got %d", got)
	}
}
