package scraper

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metricbatch"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// appendSample commits one float sample in its own scrape transaction.
func appendSample(s *GrpcStorage, l labels.Labels, t int64, v float64) (storage.SeriesRef, error) {
	a := s.Appender(context.Background())
	if _, err := a.Append(0, l, t, v); err != nil {
		_ = a.Rollback()
		return 0, err
	}
	return 0, a.Commit()
}

func TestGrpcStorage_BatchSizeTrigger(t *testing.T) {
	synctest.Test(t, testGrpcStorageBatchSizeTrigger)
}

func testGrpcStorageBatchSizeTrigger(t *testing.T) {
	store := startedStorage(slog.New(slog.NewTextHandler(io.Discard, nil)), func(s *GrpcStorage) {
		s.maxBatchSize = 2
		s.flushInterval = time.Hour // rely on size trigger only
	})

	var sent atomic.Int32
	store.SetResultSender(func(*pb.CommandResult) error { sent.Add(1); return nil })

	lbls := labels.FromStrings("__name__", "m")
	for i := 0; i < 2; i++ {
		_, _ = appendSample(store, lbls, int64(i), float64(i))
	}

	// The batch size alone wakes the flusher: it ships before any interval
	// (an hour here) elapsed, with no time advanced.
	synctest.Wait()
	assert.Equal(t, int32(1), sent.Load())
	store.Stop()
}

// maxBatchSize must bound the MESSAGE, not just wake the flusher: an unbounded
// CommandResult trips the 16MB gRPC cap and the server drops the whole batch.
func TestGrpcStorage_FlushChunksToMaxBatchSize(t *testing.T) {
	store := startedStorage(slog.New(slog.NewTextHandler(io.Discard, nil)), func(s *GrpcStorage) {
		s.maxBatchSize = 2
		s.flushInterval = time.Hour
	})
	defer store.Stop()

	var sizes []int
	store.SetResultSender(func(r *pb.CommandResult) error {
		sizes = append(sizes, len(r.GetScrapedMetrics().GetTimeseries()))
		return nil
	})

	store.batchMu.Lock()
	for i := 0; i < 5; i++ {
		store.batch = append(store.batch, &pb.TimeSeries{})
	}
	store.batchMu.Unlock()

	store.flush()
	assert.Equal(t, []int{2, 2, 1}, sizes)
}

// The float start-timestamp zero sample must reach the batch as a real sample
// (value 0 at st), not be swallowed: with EnableStartTimestampZeroIngestion on,
// the parser stops emitting `_created` series and this hook becomes the ONLY
// carrier of counter start timestamps. Its histogram sibling must stay silent,
// because native histograms are dropped by this pipeline entirely.
func TestGrpcStorage_STZeroSample(t *testing.T) {
	store := startedStorage(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer store.Stop()

	lbls := labels.FromStrings("__name__", "http_requests_total", "job", "x")
	app := store.Appender(context.Background())
	_, err := app.AppendSTZeroSample(0, lbls, 1000, 750)
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	store.batchMu.Lock()
	batch := append([]*pb.TimeSeries(nil), store.batch...)
	store.batchMu.Unlock()

	require.Len(t, batch, 1, "the zero sample must be batched, not dropped")
	require.Len(t, batch[0].Samples, 1)
	assert.Equal(t, float64(0), batch[0].Samples[0].Value, "zero sample carries value 0")
	assert.Equal(t, int64(750), batch[0].Samples[0].Timestamp, "stamped at st, not at t")

	// Histogram variant: dropped, batch unchanged.
	_, err = store.AppendHistogramSTZeroSample(0, lbls, 1000, 750, nil, nil)
	require.NoError(t, err)
	store.batchMu.Lock()
	after := len(store.batch)
	store.batchMu.Unlock()
	assert.Equal(t, 1, after, "native histograms are dropped; no extra series")
}

// The transaction itself: the zero sample survives Commit with its start
// timestamp, and committing it wakes the flusher.
func TestScrapeTransactionStartTimestampSurvivesCommit(t *testing.T) {
	s := &GrpcStorage{stopCh: make(chan struct{}), flushCh: make(chan struct{}, 1), maxBatchSize: 1}
	a := &transaction{GrpcStorage: s, ctx: context.Background()}
	_, err := a.AppendSTZeroSample(0, labels.FromStrings("__name__", "requests_total"), 1000, 750)
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	require.Len(t, s.batch, 1)
	require.Equal(t, int64(750), s.batch[0].Samples[0].Timestamp)
	require.Zero(t, s.batch[0].Samples[0].Value)
	require.Zero(t, s.pendingBytes.Load())
	require.Len(t, s.flushCh, 1)
}

// Stop is idempotent: a second Stop neither panics on a double close nor
// sends the final batch again.
func TestGrpcStorage_StopIdempotent(t *testing.T) {
	store := startedStorage(slog.New(slog.NewTextHandler(io.Discard, nil)))
	var sent int
	store.SetResultSender(func(*pb.CommandResult) error { sent++; return nil })
	_, err := appendSample(store, labels.FromStrings("__name__", "up"), 1, 1)
	require.NoError(t, err)

	store.Stop()
	require.Equal(t, 1, sent, "the first Stop sends the final batch")
	require.NotPanics(t, store.Stop)
	require.Equal(t, 1, sent, "a second Stop sends nothing")
}

func TestGrpcStorageChunksLargeSeriesByEncodedBytes(t *testing.T) {
	store := startedStorage(slog.New(slog.NewTextHandler(io.Discard, nil)), func(s *GrpcStorage) {
		s.flushInterval = time.Hour
	})
	defer store.Stop()
	var sent []*pb.TimeSeries
	var messageSizes []int
	store.SetResultSender(func(result *pb.CommandResult) error {
		raw, err := proto.Marshal(result)
		if err != nil {
			return err
		}
		messageSizes = append(messageSizes, len(raw))
		sent = append(sent, result.GetScrapedMetrics().Timeseries...)
		return nil
	})
	// Both transactions fit the 8 MiB scrape and 16 MiB queue budgets, but their
	// combined wire payload cannot fit the message budget. Count-only batching
	// would put these in the same gRPC message.
	value := strings.Repeat("x", (8<<20)-(1<<18))
	for _, name := range []string{"first", "second"} {
		_, err := appendSample(store, labels.FromStrings("__name__", name, "large", value), 10, 1)
		require.NoError(t, err)
	}
	store.Stop()
	require.Len(t, messageSizes, 2)
	for _, size := range messageSizes {
		require.LessOrEqual(t, size, metricbatch.MaxMessageBytes)
	}
	require.Len(t, sent, 2)
	require.Equal(t, "first", sent[0].Labels[0].Value)
	require.Equal(t, "second", sent[1].Labels[0].Value)
	require.Equal(t, value, sent[0].Labels[1].Value)
	require.Equal(t, value, sent[1].Labels[1].Value)
}

func TestGrpcStorage_RunFlusher_TickerAndStop(t *testing.T) {
	synctest.Test(t, testGrpcStorageRunFlusherTickerAndStop)
}
