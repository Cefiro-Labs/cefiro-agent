package commandstream

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
)

// flushSeriesPerMessage is the scraper's series bound per message
// (kubelet-and-node-telemetry.md, Limits).
const flushSeriesPerMessage = 500

// scraperOnTelemetryLane wires a real scraper storage to the sender the
// service hands its scraper, as NewService does in the agent.
func scraperOnTelemetryLane(t *testing.T) (*Service, *scraper.GrpcStorage) {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	eh := agenterrors.NewErrorHandler(logger)
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	scr := &stubScraperManager{}
	svc := NewService(logger, nil, eh, mc, nil, ServiceResources{ScraperManager: scr}, func(string) {})
	require.NotNil(t, scr.sender)
	store := scraper.NewGrpcStorage(logger)
	store.Start()
	t.Cleanup(store.Stop)
	store.SetResultSender(scr.sender)
	return svc, store
}

// commitScrape commits one scrape of n series, numbered from first in label
// i; the commit wakes the flusher.
func commitScrape(t *testing.T, store *scraper.GrpcStorage, first, n int) {
	t.Helper()
	app := store.Appender(context.Background())
	for i := first; i < first+n; i++ {
		_, err := app.Append(0, labels.FromStrings("__name__", "m", "i", strconv.Itoa(i)), 1, 1)
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
}

// seriesNumbers returns the i label of every series of a scraped-metrics
// message, in message order.
func seriesNumbers(t *testing.T, r *v1.CommandResult) []int {
	t.Helper()
	var out []int
	for _, ts := range r.GetScrapedMetrics().GetTimeseries() {
		for _, l := range ts.GetLabels() {
			if l.GetName() == "i" {
				n, err := strconv.Atoi(l.GetValue())
				require.NoError(t, err)
				out = append(out, n)
			}
		}
	}
	return out
}

// Spec: docs/specs/kubelet-and-node-telemetry.md criterion 50. One flush of
// 80 messages (40,000 series) against a stream that drains a message every
// 10 ms: every series arrives once, in order, and nothing is evicted or
// given up.
func TestLargeFlushDoesNotEvictOwnChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages = 80
		require.Greater(t, messages, DefaultTelemetryChannelBuffer)
		svc, store := scraperOnTelemetryLane(t)
		evicted := metrics.DropCounter(metrics.DropTelemetry, "queue_full")
		gaveUp := metrics.DropCounter(metrics.DropScraper, "telemetry_queue_full")
		evictedBefore, gaveUpBefore := testutil.ToFloat64(evicted), testutil.ToFloat64(gaveUp)

		commitScrape(t, store, 0, messages*flushSeriesPerMessage)

		var got []int
		received := 0
	drain:
		for {
			select {
			case r := <-svc.queues.telemetry:
				received++
				got = append(got, seriesNumbers(t, r)...)
				time.Sleep(10 * time.Millisecond) // the stream is slower than the flush
			case <-time.After(5 * time.Second):
				break drain
			}
		}
		require.Equal(t, messages, received, "messages delivered of one flush")
		require.Len(t, got, messages*flushSeriesPerMessage)
		for i, n := range got {
			if n != i {
				t.Fatalf("position %d holds series %d: the flush lost or reordered its own chunks", i, n)
			}
		}
		require.Equal(t, evictedBefore, testutil.ToFloat64(evicted), "a scrape flush evicted queued telemetry")
		require.Equal(t, gaveUpBefore, testutil.ToFloat64(gaveUp), "a draining stream made the flush give up")
	})
}

// Spec: docs/specs/kubelet-and-node-telemetry.md criterion 50; agent-metrics.md
// Drop sites (scraper, telemetry_queue_full). A stream that drains nothing:
// the flush fills the queue with its first 64 messages, waits one flush
// interval for the 65th, then stops; the rest counts once, as given up, and
// the queued messages are kept. A stopping command stream ends the wait at
// once.
func TestFlushGiveUpIsCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, store := scraperOnTelemetryLane(t)
		gaveUp := metrics.DropCounter(metrics.DropScraper, "telemetry_queue_full")
		evicted := metrics.DropCounter(metrics.DropTelemetry, "queue_full")
		gaveUpBefore, evictedBefore := testutil.ToFloat64(gaveUp), testutil.ToFloat64(evicted)

		commitScrape(t, store, 0, 80*flushSeriesPerMessage)
		synctest.Wait() // the flusher waits for a slot
		require.Len(t, svc.queues.telemetry, DefaultTelemetryChannelBuffer)
		require.Equal(t, gaveUpBefore, testutil.ToFloat64(gaveUp), "gave up before waiting")

		time.Sleep(scraper.FlushInterval - time.Millisecond)
		synctest.Wait()
		require.Equal(t, gaveUpBefore, testutil.ToFloat64(gaveUp), "gave up before the flush interval")
		time.Sleep(time.Millisecond)
		synctest.Wait()
		require.Equal(t, gaveUpBefore+1, testutil.ToFloat64(gaveUp), "the unsent rest of the flush")
		require.Equal(t, evictedBefore, testutil.ToFloat64(evicted), "the flush evicted queued telemetry")
		require.Len(t, svc.queues.telemetry, DefaultTelemetryChannelBuffer)
		for m := 0; m < DefaultTelemetryChannelBuffer; m++ {
			got := seriesNumbers(t, <-svc.queues.telemetry)
			require.Len(t, got, flushSeriesPerMessage)
			require.Equal(t, m*flushSeriesPerMessage, got[0], "queued message %d is not the flush's chunk %d", m, m)
		}

		// A stopping command stream: no consumer will ever free a slot.
		for i := 0; i < DefaultTelemetryChannelBuffer; i++ {
			require.NoError(t, svc.SendTelemetry(&v1.CommandResult{CommandId: "fill"}))
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		svc.run.set(ctx)
		start := time.Now()
		commitScrape(t, store, 0, flushSeriesPerMessage)
		synctest.Wait()
		require.Equal(t, gaveUpBefore+2, testutil.ToFloat64(gaveUp), "a stopping stream must end the wait")
		require.Equal(t, start, time.Now(), "the flush waited for a stopping stream")
	})
}
