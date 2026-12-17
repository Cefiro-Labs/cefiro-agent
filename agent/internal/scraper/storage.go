package scraper

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metricbatch"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/storage"
)

// FlushInterval is how often the storage flushes its queue at the latest. A
// result sender that waits for room waits at most this long for a slot.
const FlushInterval = 2 * time.Second

// ErrNoRoom is the error, wrapped, of a result sender that gave up waiting for
// room in its queue (kubelet-and-node-telemetry.md criterion 50). The flush
// stops there, as on any failed send, and counts its unsent rest as
// telemetry_queue_full: the stream drains slower than the scrapes fill it.
var ErrNoRoom = errors.New("no room in the telemetry queue")

// GrpcStorage is an implementation of `storage.Appendable` that sends metrics
// through a gRPC stream instead of local storage. It batches metrics for efficiency.
type GrpcStorage struct {
	pendingBytes atomic.Int64 // all active scrape transactions
	batchBytes   int          // guarded by batchMu
	logger       *slog.Logger
	// send enqueues a CommandResult onto the command stream's serialized sender.
	// nil until SetResultSender; production sets it before the scraper runs
	// (commandstream.NewService) and never clears it.
	send func(*pb.CommandResult) error
	mu   sync.RWMutex

	// Batching configuration
	maxBatchSize  int
	flushInterval time.Duration
	// scrapeSampleLimit is the largest sample_limit a job runs with
	// (maxScrapeSamples; 0 means that). The per-scrape and queue sample caps
	// derive from it (sampleCap).
	scrapeSampleLimit int

	// Batching state
	batch    []*pb.TimeSeries
	batchMu  sync.Mutex
	flushCh  chan struct{} // wakes the single flusher on a full batch (cap 1)
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	// One-shot warnings for sample kinds this appender silently discards, so a
	// target that starts emitting them is visible in the logs instead of just
	// missing from the dashboards.
	histogramDropOnce sync.Once
	exemplarDropOnce  sync.Once
	// oversizedJobs holds the jobs already warned about for a scrape over
	// the per-scrape encoded byte bound (one warning per job).
	oversizedJobs sync.Map
}

// NewGrpcStorage creates a new instance of GrpcStorage. It starts nothing:
// Start runs the flusher. Optional opts tune the batching config; they run
// before the flusher starts, so tests can set flushInterval/maxBatchSize
// without racing the running ticker.
func NewGrpcStorage(logger *slog.Logger, opts ...func(*GrpcStorage)) *GrpcStorage {
	s := &GrpcStorage{
		logger:            logger,
		maxBatchSize:      metricbatch.MaxSeries, // hard cap of time series per CommandResult (flush chunks to it)
		flushInterval:     FlushInterval,
		scrapeSampleLimit: maxScrapeSamples,
		batch:             make([]*pb.TimeSeries, 0, metricbatch.MaxSeries),
		flushCh:           make(chan struct{}, 1),
		stopCh:            make(chan struct{}),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Start runs the flusher, which sends the batch every flushInterval, when it
// fills, and once more at Stop. Call it once; a Stop without Start sends
// nothing and returns at once.
func (s *GrpcStorage) Start() {
	s.wg.Add(1)
	go s.runFlusher()
}

// runFlusher periodically sends the metric batch.
func (s *GrpcStorage) runFlusher() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.flush()
		case <-s.flushCh:
			s.flush()
		case <-s.stopCh:
			s.logger.Debug("Flusher stopping, sending final batch.")
			s.flush()
			return
		}
	}
}

// Stop gracefully stops the storage flusher, sending any remaining metrics.
// Idempotent: a second Stop must not panic on a double close.
func (s *GrpcStorage) Stop() {
	s.stopOnce.Do(func() { close(s.stopCh) })
	s.wg.Wait()
}

// SetResultSender updates the serialized send callback. It is safe for
// concurrent use; passing nil detaches it (batches are then dropped).
func (s *GrpcStorage) SetResultSender(send func(*pb.CommandResult) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.send = send
}

// Appender returns a `storage.Appender`: one scrape transaction. The
// transaction implements the float sample path (Append, AppendSTZeroSample,
// Commit, Rollback); GrpcStorage supplies the hooks for the sample kinds this
// pipeline does not carry.
func (s *GrpcStorage) Appender(ctx context.Context) storage.Appender {
	return &transaction{GrpcStorage: s, ctx: ctx}
}

// flush sends the current batch of metrics over the gRPC stream.
func (s *GrpcStorage) flush() {
	s.batchMu.Lock()
	if len(s.batch) == 0 {
		s.batchMu.Unlock()
		return
	}

	// Create a copy of the current batch and reset the original.
	// This minimizes the lock time.
	metricsToSend := make([]*pb.TimeSeries, len(s.batch))
	copy(metricsToSend, s.batch)
	s.batch = nil
	s.batchBytes = 0
	s.batchMu.Unlock()

	s.mu.RLock()
	send := s.send
	s.mu.RUnlock()

	if send == nil {
		// Defensive only, so not a drop site: the command stream wires its
		// sender before Run creates this storage and never clears it. A
		// detached stream never reaches this branch: the telemetry lane takes
		// the batch and, while no stream is installed, gives each message up
		// as telemetry/send_failed (a full lane ends the flush with ErrNoRoom
		// below). Logged at Warn, uncounted, so a broken invariant shows.
		s.logger.Warn("No active sender, dropping metric batch.", "count", len(metricsToSend))
		return
	}

	if err := metricbatch.Send(metricsToSend, s.maxBatchSize, send); err != nil {
		if errors.Is(err, ErrNoRoom) {
			// The messages already queued stay queued; only the rest is lost.
			metrics.LogDrop(s.logger, metrics.DropScraper, "telemetry_queue_full", "Telemetry queue stayed full for a flush interval, dropping the rest of the metric batch", "error", err, "count", len(metricsToSend))
			return
		}
		// Defensive only, so not a drop site: the command stream's sender fails
		// only with ErrNoRoom, and a series from a scrape of at most 8 MiB
		// always fits a message. Logged at Warn, uncounted, so a broken
		// invariant shows.
		s.logger.Warn("Failed to send scraped metrics batch", "error", err, "count", len(metricsToSend))
	}

}

// --- storage.Appender hooks for unsupported sample kinds, shared by every transaction ---

// SetOptions is a required method by the interface. (ADDED TO FIX COMPILATION)
func (s *GrpcStorage) SetOptions(opts *storage.AppendOptions) {
	_ = opts // interface compliance; no-op
}

func (s *GrpcStorage) UpdateMetadata(ref storage.SeriesRef, l labels.Labels, m metadata.Metadata) (storage.SeriesRef, error) {
	return 0, nil
}

func (s *GrpcStorage) AppendExemplar(ref storage.SeriesRef, l labels.Labels, e exemplar.Exemplar) (storage.SeriesRef, error) {
	metrics.CountDrop(metrics.DropScraper, "exemplar_unsupported")
	s.exemplarDropOnce.Do(func() {
		s.logger.Warn("Exemplars are not supported by the gRPC metrics pipeline and are dropped", "first_series", l.String())
	})
	return 0, nil
}

func (s *GrpcStorage) AppendHistogram(ref storage.SeriesRef, l labels.Labels, t int64, h *histogram.Histogram, fh *histogram.FloatHistogram) (storage.SeriesRef, error) {
	metrics.CountDrop(metrics.DropScraper, "native_histogram_unsupported")
	s.histogramDropOnce.Do(func() {
		s.logger.Warn("Native histograms are not supported by the gRPC metrics pipeline and are dropped", "first_series", l.String())
	})
	return 0, nil
}

// AppendHistogramSTZeroSample stays a no-op, unlike its float sibling
// (transaction.AppendSTZeroSample):
// this pipeline drops native histograms entirely (see AppendHistogram), so
// injecting a float zero sample into a histogram series would fabricate a
// series that has no counterpart downstream.
func (s *GrpcStorage) AppendHistogramSTZeroSample(ref storage.SeriesRef, l labels.Labels, t, st int64, h *histogram.Histogram, fh *histogram.FloatHistogram) (storage.SeriesRef, error) {
	return 0, nil
}
