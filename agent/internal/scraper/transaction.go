package scraper

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/protobuf/proto"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// maxScrapeEncodedBytes bounds one scrape's encoded series. A scrape over it
// fails whole: Prometheus records it as a failed scrape (up=0) and logs it
// only at debug level, so the storage warns once per job.
const maxScrapeEncodedBytes = 8 << 20

// The storage's own bounds. A rejected scrape is rolled back whole; each
// rejection is counted in cefiro_storage_agent_data_dropped_total, because Prometheus
// logs an append error only at debug and a commit error without a counter.
const (
	// reportSeriesHeadroom covers the series Prometheus appends to every
	// scrape after its samples: up, scrape_duration_seconds,
	// scrape_samples_scraped, scrape_samples_post_metric_relabeling,
	// scrape_series_added, and three more with extra scrape metrics.
	reportSeriesHeadroom = 16
	// maxInflightBytes bounds the encoded bytes every scrape in flight holds.
	maxInflightBytes = 16 << 20
	// maxQueuedBytes bounds the queue between flushes (with sampleCap).
	maxQueuedBytes = 16 << 20
)

// sampleCap bounds the samples of one scrape transaction, and of the queue
// between flushes (a whole transaction always fits an empty one): the
// scrape's own samples (at most sample_limit, whose bound is
// scrapeSampleLimit), a stale marker for each series of the previous scrape
// that is gone (at most as many again: Prometheus does not count them against
// sample_limit) and the report series.
func (s *GrpcStorage) sampleCap() int {
	limit := s.scrapeSampleLimit
	if limit <= 0 {
		limit = maxScrapeSamples
	}
	return 2*limit + reportSeriesHeadroom
}

// countRejected counts a scrape transaction the storage rejects whole and
// warns at most once a minute for each reason.
func (a *transaction) countRejected(reason, msg string, args ...any) {
	logger := a.logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics.LogDrop(logger, metrics.DropScraper, reason, msg, args...)
}

// warnOversized logs the first scrape of each job that hits the byte bound.
func (a *transaction) warnOversized(l labels.Labels) {
	metrics.CountDrop(metrics.DropScraper, "scrape_oversized")
	job := l.Get("job")
	if _, seen := a.oversizedJobs.LoadOrStore(job, struct{}{}); seen {
		return
	}
	logger := a.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Warn("Scrape exceeds the 8 MiB encoded limit and is dropped whole; this job's further oversized scrapes are not logged",
		"job", job, "instance", l.Get("instance"), "limit_bytes", maxScrapeEncodedBytes)
}

// Each scrape owns its samples until Commit. Embedding only shares the
// unsupported sample-kind hooks; float samples never enter storage on rollback.
type transaction struct {
	*GrpcStorage
	ctx     context.Context
	pending []*pb.TimeSeries
	closed  bool
	bytes   int
}

// Append queues one sample of the scrape. The reference it returns is the
// label set's hash, never 0: Prometheus tracks a series for staleness only
// under a non-zero reference, and with 0 it never appends the stale marker
// of a series that disappears, of a failed scrape or of a target that leaves
// discovery. A 64-bit collision only merges the staleness of two series.
func (a *transaction) Append(_ storage.SeriesRef, l labels.Labels, t int64, v float64) (storage.SeriesRef, error) {
	if a.closed {
		return 0, errors.New("scrape transaction is closed")
	}
	if err := a.ctx.Err(); err != nil {
		return 0, err
	}
	if limit := a.sampleCap(); len(a.pending) >= limit {
		a.countRejected("scrape_sample_limit", "Scrape exceeds the storage's per-scrape sample cap and is dropped whole",
			"job", l.Get("job"), "instance", l.Get("instance"), "limit_samples", limit)
		return 0, errors.New("scrape transaction sample limit exceeded")
	}
	ls := make([]*pb.Label, 0, l.Len())
	l.Range(func(l labels.Label) { ls = append(ls, &pb.Label{Name: l.Name, Value: l.Value}) })
	sample := &pb.TimeSeries{Labels: ls, Samples: []*pb.Sample{{Timestamp: t, Value: v}}}
	size := proto.Size(sample)
	if a.bytes+size > maxScrapeEncodedBytes {
		a.warnOversized(l)
		return 0, errors.New("scrape transaction byte limit exceeded")
	}
	for {
		used := a.pendingBytes.Load()
		if used+int64(size) > maxInflightBytes {
			a.countRejected("inflight_budget", "Scrapes in flight exceed the storage's shared byte budget; this scrape is dropped whole",
				"job", l.Get("job"), "instance", l.Get("instance"), "limit_bytes", maxInflightBytes)
			return 0, errors.New("active scrape byte budget exceeded")
		}
		if a.pendingBytes.CompareAndSwap(used, used+int64(size)) {
			break
		}
	}
	a.bytes += size
	a.pending = append(a.pending, sample)
	return storage.SeriesRef(l.Hash() | 1), nil
}

// AppendSTZeroSample forwards the synthetic start-timestamp zero sample as a
// normal sample (value 0 at st). prometheus v0.311 renamed these hooks from CT
// (created-timestamp) to ST.
//
// Today the scrape loop never calls this: it is gated on
// scrape.Options.EnableStartTimestampZeroIngestion, and the manager is built
// with an empty Options (see manager.go). With the flag off the parser also
// keeps the `_created` series (OpenMetricsSkipSTSeries mirrors the same flag),
// so start timestamps already reach us through Append and nothing is lost.
//
// It is implemented rather than left a no-op because the two behaviours are
// coupled: turning that flag on makes the parser DROP the `_created` series and
// deliver them here instead. A no-op would then silently discard counter start
// timestamps altogether — a data loss that only shows up as wrong rate() after
// a counter reset. Forwarding keeps the flag safe to flip.
func (a *transaction) AppendSTZeroSample(ref storage.SeriesRef, l labels.Labels, t, st int64) (storage.SeriesRef, error) {
	return a.Append(ref, l, st, 0)
}
func (a *transaction) Commit() error {
	if a.closed {
		return errors.New("scrape transaction is closed")
	}
	a.closed = true
	defer a.releasePending()
	if err := a.ctx.Err(); err != nil {
		return err
	}
	s := a.GrpcStorage
	s.batchMu.Lock()
	select {
	case <-s.stopCh:
		s.batchMu.Unlock()
		return errors.New("metrics storage stopped")
	default:
	}
	if len(s.batch)+len(a.pending) > s.sampleCap() || s.batchBytes+a.bytes > maxQueuedBytes {
		queued, queuedBytes := len(s.batch), s.batchBytes
		s.batchMu.Unlock()
		a.countRejected("queue_full", "The metrics queue between flushes is full; this scrape is dropped whole",
			"queued_samples", queued, "queued_bytes", queuedBytes, "scrape_samples", len(a.pending))
		return errors.New("metrics queue sample limit exceeded")
	}
	s.batch = append(s.batch, a.pending...)
	s.batchBytes += a.bytes
	full := len(s.batch) >= s.maxBatchSize
	s.batchMu.Unlock()
	if full {
		select {
		case s.flushCh <- struct{}{}:
		default:
		}
	}
	return nil
}
func (a *transaction) Rollback() error {
	a.closed = true
	a.releasePending()
	return nil
}

func (a *transaction) releasePending() {
	a.pendingBytes.Add(-int64(a.bytes))
	a.bytes = 0
	a.pending = nil
}
