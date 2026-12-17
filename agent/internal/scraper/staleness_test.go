package scraper

// Spec: docs/specs/kubelet-and-node-telemetry.md, Prometheus scraping
// (Staleness, Limits; criterion 49).

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/scrape"
)

// shippedSamples records, for the series names it watches, every sample
// value the storage ships, in order.
type shippedSamples struct {
	mu     sync.Mutex
	byName map[string][]float64
}

func watchSamples(names ...string) *shippedSamples {
	s := &shippedSamples{byName: map[string][]float64{}}
	for _, n := range names {
		s.byName[n] = nil
	}
	return s
}

func (s *shippedSamples) send(r *pb.CommandResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ts := range r.GetScrapedMetrics().GetTimeseries() {
		for _, l := range ts.GetLabels() {
			if l.GetName() != model.MetricNameLabel {
				continue
			}
			if values, watched := s.byName[l.GetValue()]; watched {
				for _, smp := range ts.GetSamples() {
					values = append(values, smp.GetValue())
				}
				s.byName[l.GetValue()] = values
			}
		}
	}
	return nil
}

// mark is how many samples of name have shipped so far.
func (s *shippedSamples) mark(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byName[name])
}

// waitFor waits until a sample of name shipped after mark satisfies want.
func (s *shippedSamples) waitFor(t *testing.T, name string, mark int, what string, want func(float64) bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		s.mu.Lock()
		values := s.byName[name][min(mark, len(s.byName[name])):]
		s.mu.Unlock()
		for _, v := range values {
			if want(v) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never shipped %s (got %v)", name, what, values)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// never fails if a sample of name shipped after mark satisfies unwanted.
func (s *shippedSamples) never(t *testing.T, name string, mark int, what string, unwanted func(float64) bool) {
	t.Helper()
	s.mu.Lock()
	values := s.byName[name][min(mark, len(s.byName[name])):]
	s.mu.Unlock()
	for _, v := range values {
		if unwanted(v) {
			t.Fatalf("%s shipped %s (got %v)", name, what, values)
		}
	}
}

func isStale(v float64) bool { return value.IsStaleNaN(v) }
func equals(want float64) func(float64) bool {
	return func(v float64) bool { return !value.IsStaleNaN(v) && v == want }
}

// liveScrape runs job (one scrape config, as YAML) through the real scrape
// manager and the agent's storage (with opts) against a target that answers
// body(), or HTTP 500 when body returns "". It records the samples of watch
// and up, and returns a function that removes the target from discovery.
func liveScrape(t *testing.T, job string, body func() string, watch []string, opts ...func(*GrpcStorage)) (*shippedSamples, func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		b := body()
		if b == "" {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, b)
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)

	cfg, err := promconfig.Load("scrape_configs:\n"+job, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	shipped := watchSamples(append(watch, "up")...)
	store := startedStorage(logger, append([]func(*GrpcStorage){func(s *GrpcStorage) { s.flushInterval = 50 * time.Millisecond }}, opts...)...)
	t.Cleanup(store.Stop)
	store.SetResultSender(shipped.send)
	sm, err := scrape.NewManager(&scrape.Options{DiscoveryReloadInterval: model.Duration(20 * time.Millisecond)}, logger, nil, store, nil, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sm.Stop)
	if err := sm.ApplyConfig(cfg); err != nil {
		t.Fatal(err)
	}
	name := cfg.ScrapeConfigs[0].JobName
	tsets := make(chan map[string][]*targetgroup.Group, 1)
	tsets <- map[string][]*targetgroup.Group{name: {{Source: "target", Targets: []model.LabelSet{{model.AddressLabel: model.LabelValue(u.Host)}}}}}
	go func() { _ = sm.Run(tsets) }()
	return shipped, func() { tsets <- map[string][]*targetgroup.Group{name: {{Source: "target"}}} }
}

// Criterion 49: a series that disappears from a target, every series of a
// scrape that fails, and every series of a target that leaves discovery is
// shipped once more with Prometheus' stale marker, so a query sees it end
// instead of holding its last value for the lookback window.
func TestVanishedSeriesGetsStaleMarker(t *testing.T) {
	var exposed atomic.Value
	exposed.Store("kept 1\ngone 1\n")
	shipped, leave := liveScrape(t, "  - job_name: staleness\n    scrape_interval: 100ms\n    scrape_timeout: 100ms\n",
		func() string { return exposed.Load().(string) }, []string{"kept", "gone"})

	shipped.waitFor(t, "gone", 0, "its value", equals(1))
	exposed.Store("kept 1\n")
	shipped.waitFor(t, "gone", 0, "a stale marker after it disappeared", isStale)

	up := shipped.mark("up")
	exposed.Store("")
	shipped.waitFor(t, "up", up, "0 for the failed scrape", equals(0))
	shipped.waitFor(t, "kept", 0, "a stale marker after a failed scrape", isStale)

	kept := shipped.mark("kept")
	exposed.Store("kept 1\n")
	shipped.waitFor(t, "kept", kept, "its value again", equals(1))
	kept = shipped.mark("kept")
	leave()
	shipped.waitFor(t, "kept", kept, "a stale marker after its target left discovery", isStale)
}

// series is an exposition of n series named prefix00000..., one sample each.
func series(prefix string, n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "%s%05d 1\n", prefix, i)
	}
	return b.String()
}

// Criterion 49 and Limits: Prometheus counts only scraped samples against
// sample_limit, so a scrape transaction at the limit also carries the report
// series, and one whose target replaced all its series a stale marker for
// each of the previous scrape's series; a failed scrape carries a stale
// marker for every series. The storage's per-scrape cap, derived from the
// largest sample_limit a job may run with, leaves room for all of them: none
// of these scrapes is rolled back, up included. (A rolled-back scrape shows
// as up 0 while the target answers: Prometheus then ships the stale markers
// alone, in a scrape it reports as failed.) The real scrape runs with a
// bound of 1,000 so it stays quick under the race detector; the agent's
// bound of 100,000 gets the same room.
func TestStaleMarkersFitTheSampleCap(t *testing.T) {
	const limit = 1000
	var exposed atomic.Value
	exposed.Store(series("a", limit))
	job := fmt.Sprintf("  - job_name: at-the-limit\n    scrape_interval: 200ms\n    scrape_timeout: 200ms\n    sample_limit: %d\n", limit)
	shipped, _ := liveScrape(t, job, func() string { return exposed.Load().(string) }, []string{"a00000", "b00000"},
		func(s *GrpcStorage) { s.scrapeSampleLimit = limit })

	shipped.waitFor(t, "up", 0, "1 for a scrape of exactly sample_limit series", equals(1))
	shipped.waitFor(t, "a00000", 0, "its value", equals(1))
	shipped.never(t, "up", 0, "0 while the target answered", equals(0))

	up := shipped.mark("up")
	exposed.Store(series("b", limit))
	shipped.waitFor(t, "a00000", 0, "a stale marker when the target replaced every series", isStale)
	shipped.waitFor(t, "b00000", 0, "its value", equals(1))
	shipped.waitFor(t, "up", up, "1 for the scrape that carried the stale markers", equals(1))
	shipped.never(t, "up", 0, "0 while the target answered", equals(0))

	up = shipped.mark("up")
	exposed.Store("")
	shipped.waitFor(t, "up", up, "0 for the failed scrape", equals(0))
	shipped.waitFor(t, "b00000", 0, "a stale marker after a failed scrape", isStale)

	// The agent's own bound: a transaction of 100,000 scraped samples,
	// 100,000 stale markers and the report series fits.
	a := NewGrpcStorage(slog.New(slog.DiscardHandler)).Appender(t.Context()).(*transaction)
	t.Cleanup(a.Stop)
	a.pending = make([]*pb.TimeSeries, 2*specMaxSamples+4)
	if _, err := a.Append(0, labels.FromStrings(model.MetricNameLabel, "up"), 1, 1); err != nil {
		t.Fatalf("the report series of a scrape with %d samples and as many stale markers: %v", specMaxSamples, err)
	}
	_ = a.Rollback()
}
