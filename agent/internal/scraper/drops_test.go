package scraper

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
)

// The storage's bounds (kubelet-and-node-telemetry.md, Limits): a scrape
// transaction holds at most sample_limit scraped samples, a stale marker for
// each series of the previous scrape (as many again) and up to 16 report
// series; all scrapes in flight hold at most 16 MiB; the queue between
// flushes takes one whole transaction.
const (
	specTransactionSamples = 2*specMaxSamples + 16
	specInflightBytes      = 16 << 20
)

// Spec: docs/specs/agent-metrics.md criterion 5 (scraper drop sites).
func TestScraperDropsAreCounted(t *testing.T) {
	quiet := slog.New(slog.DiscardHandler)
	newStore := func() *GrpcStorage {
		s := startedStorage(quiet, func(s *GrpcStorage) { s.flushInterval = time.Hour })
		t.Cleanup(s.Stop)
		return s
	}
	series := labels.FromStrings("__name__", "m", "job", "j")
	for _, tc := range []struct {
		reason string
		drop   func(t *testing.T)
	}{
		// A sender that gave up waiting for room in the telemetry queue
		// counts the flush's rest once, under this reason only (criterion
		// 50 of kubelet-and-node-telemetry.md).
		{"telemetry_queue_full", func(t *testing.T) {
			s := newStore()
			s.SetResultSender(func(*pb.CommandResult) error { return fmt.Errorf("lane full: %w", ErrNoRoom) })
			appendOne(t, s)
			s.flush()
		}},
		{"exemplar_unsupported", func(t *testing.T) {
			_, err := newStore().AppendExemplar(0, series, exemplar.Exemplar{Value: 1})
			require.NoError(t, err)
		}},
		{"native_histogram_unsupported", func(t *testing.T) {
			_, err := newStore().AppendHistogram(0, series, 1, &histogram.Histogram{}, nil)
			require.NoError(t, err)
		}},
		{"scrape_oversized", func(t *testing.T) {
			a := &transaction{GrpcStorage: &GrpcStorage{logger: quiet}, ctx: context.Background()}
			defer func() { _ = a.Rollback() }()
			big := strings.Repeat("x", 1<<20)
			var err error
			for i := 0; err == nil && i < 9; i++ {
				_, err = a.Append(0, labels.FromStrings("__name__", "m", "job", "oversized", "pad", big, "i", string(rune('a'+i))), 1, 1)
			}
			require.ErrorContains(t, err, "byte limit")
		}},
		// The storage's own rejections drop a whole scrape transaction:
		// Prometheus logs an append error only at debug and a commit error
		// without a counter.
		{"scrape_sample_limit", func(t *testing.T) {
			a := &transaction{GrpcStorage: &GrpcStorage{logger: quiet}, ctx: context.Background()}
			a.pending = make([]*pb.TimeSeries, specTransactionSamples)
			_, err := a.Append(0, series, 1, 1)
			require.ErrorContains(t, err, "sample limit")
		}},
		{"inflight_budget", func(t *testing.T) {
			s := &GrpcStorage{logger: quiet}
			s.pendingBytes.Store(specInflightBytes)
			a := &transaction{GrpcStorage: s, ctx: context.Background()}
			_, err := a.Append(0, series, 1, 1)
			require.ErrorContains(t, err, "byte budget")
		}},
		{"queue_full", func(t *testing.T) {
			s := &GrpcStorage{logger: quiet, stopCh: make(chan struct{}), flushCh: make(chan struct{}, 1), maxBatchSize: 500}
			s.batch = make([]*pb.TimeSeries, specTransactionSamples)
			a := &transaction{GrpcStorage: s, ctx: context.Background()}
			_, err := a.Append(0, series, 1, 1)
			require.NoError(t, err)
			require.ErrorContains(t, a.Commit(), "queue")
		}},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			counter := metrics.DropCounter(metrics.DropScraper, tc.reason)
			before, beforeAll := testutil.ToFloat64(counter), scraperDrops(t)
			tc.drop(t)
			require.Equal(t, before+1, testutil.ToFloat64(counter))
			require.Equal(t, beforeAll+1, scraperDrops(t), "counted under another scraper reason too")
		})
	}
}

// scraperDrops sums every cefiro_storage_agent_data_dropped_total series of the
// scraper subsystem, so a test can tell a path counted under exactly one
// reason, or under none.
func scraperDrops(t *testing.T) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	var total float64
	for _, family := range families {
		if family.GetName() != "cefiro_storage_agent_data_dropped_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "subsystem" && label.GetValue() == metrics.DropScraper {
					total += m.GetCounter().GetValue()
				}
			}
		}
	}
	return total
}
