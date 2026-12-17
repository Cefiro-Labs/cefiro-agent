package scraper

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
)

// syncBuffer is a log sink safe for the storage's flusher goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func debugLogger(sink *syncBuffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(sink, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// loggedLevel returns the level of the first record in sink whose message
// contains msg, or "" when none does.
func loggedLevel(t *testing.T, sink *syncBuffer, msg string) string {
	t.Helper()
	for _, line := range strings.Split(strings.TrimSpace(sink.String()), "\n") {
		var rec struct {
			Level string `json:"level"`
			Msg   string `json:"msg"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &rec), line)
		if strings.Contains(rec.Msg, msg) {
			return rec.Level
		}
	}
	return ""
}

// Kubelet spec criterion 42: a configuration pushed to a scraper that has stopped or failed is reported
// as not applied (the handler then answers an error), not stored as if it
// ran. Before the first Run it is stored for Run to apply.
func TestApplyConfigReportsAScraperThatIsNotRunning(t *testing.T) {
	doc := podJob("")
	logger := slog.New(slog.DiscardHandler)

	fresh := NewManager(logger)
	require.NoError(t, fresh.ApplyConfig(context.Background(), doc), "before Run the config waits for Run")
	require.Len(t, fresh.config.ScrapeConfigs, 1)

	failed := NewManager(logger)
	failed.runErr = errors.New("register discovery metrics: boom")
	err := failed.ApplyConfig(context.Background(), doc)
	require.ErrorContains(t, err, "boom")
	require.Empty(t, failed.config.ScrapeConfigs, "a failed scraper must not store the config as applied")

	stopped := NewManager(logger)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stopped.runCtx = ctx
	require.ErrorContains(t, stopped.ApplyConfig(context.Background(), doc), "not running")
	require.False(t, stopped.hasRawConfig)

	neverStarted := NewManager(logger)
	require.NoError(t, neverStarted.StopContext(t.Context()))
	require.ErrorIs(t, neverStarted.ApplyConfig(t.Context(), doc), errNotRunning)
	require.False(t, neverStarted.hasRawConfig)
	require.Empty(t, neverStarted.config.ScrapeConfigs)
}

// Kubelet spec criterion 43: the storage, discovery and scrape loggers keep the scraper's "component"
// and add a "subcomponent", so no line carries two "component" keys.
func TestScraperLogsCarryOneComponentKey(t *testing.T) {
	sink := &syncBuffer{}
	m := NewManager(debugLogger(sink).With("component", "scraper"))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); m.Run(ctx) }()
	require.Eventually(t, func() bool { return m.HealthError() == nil }, 5*time.Second, 10*time.Millisecond)
	cancel()
	<-done
	require.NoError(t, m.StopContext(context.Background()))

	out := sink.String()
	require.Contains(t, out, `"subcomponent":"storage"`, "the storage logs at stop")
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		require.LessOrEqualf(t, strings.Count(line, `"component":`), 1, "duplicate component key: %s", line)
	}
}

// Kubelet spec criterion 43: a scrape over the 8 MiB encoded cap fails whole (Prometheus counts it as a
// failed scrape) and the agent warns once per job, not once per scrape.
func TestOversizedScrapeIsLoggedOncePerJob(t *testing.T) {
	sink := &syncBuffer{}
	s := &GrpcStorage{logger: debugLogger(sink)}
	big := strings.Repeat("x", 1<<20)
	scrape := func(job string) error {
		a := &transaction{GrpcStorage: s, ctx: context.Background()}
		defer func() { _ = a.Rollback() }()
		for i := 0; i < 9; i++ {
			if _, err := a.Append(0, labels.FromStrings("__name__", "m", "job", job, "pad", big, "i", string(rune('a'+i))), 1, 1); err != nil {
				return err
			}
		}
		return nil
	}
	for _, job := range []string{"a", "a", "b"} {
		require.ErrorContains(t, scrape(job), "byte limit")
	}
	out := sink.String()
	require.Equal(t, 1, strings.Count(out, `"job":"a"`), out)
	require.Equal(t, 1, strings.Count(out, `"job":"b"`), out)
	require.Contains(t, out, "8 MiB")
	require.Zero(t, s.pendingBytes.Load(), "a rolled-back scrape keeps no reservation")
}

func appendOne(t *testing.T, store *GrpcStorage) {
	t.Helper()
	_, err := appendSample(store, labels.FromStrings("__name__", "metric"), 1, 2.0)
	require.NoError(t, err)
}

// Kubelet spec criterion 16: with no sender the batch is dropped and logged
// at Warn, never kept for a later sender. Production always has a sender, so
// this defensive branch is no drop site and counts nothing.
func TestGrpcStorage_FlushWithoutSender(t *testing.T) {
	sink := &syncBuffer{}
	store := startedStorage(debugLogger(sink), func(s *GrpcStorage) { s.flushInterval = time.Hour })
	defer store.Stop()

	drops := scraperDrops(t)
	appendOne(t, store)
	store.flush()
	require.Equal(t, "WARN", loggedLevel(t, sink, "dropping metric batch"), "a broken invariant loses data silently")
	require.Equal(t, drops, scraperDrops(t), "a branch production never takes counted a drop")
	store.batchMu.Lock()
	require.Empty(t, store.batch)
	require.Zero(t, store.batchBytes)
	store.batchMu.Unlock()

	var sent atomic.Int32
	store.SetResultSender(func(*pb.CommandResult) error { sent.Add(1); return nil })
	store.flush()
	require.Zero(t, sent.Load(), "a dropped batch is never sent later")
}

// Kubelet spec criterion 16: a failed send is logged at Warn, attempted once
// and not retried; the batch is gone. The command stream's sender fails only
// with ErrNoRoom (criterion 50), so any other failure is no drop site and
// counts nothing.
func TestGrpcStorage_FlushSendError(t *testing.T) {
	sink := &syncBuffer{}
	store := startedStorage(debugLogger(sink), func(s *GrpcStorage) { s.flushInterval = time.Hour })
	defer store.Stop()

	var attempts atomic.Int32
	store.SetResultSender(func(*pb.CommandResult) error { attempts.Add(1); return errors.New("send failed") })
	drops := scraperDrops(t)
	appendOne(t, store)
	store.flush()
	require.EqualValues(t, 1, attempts.Load())
	require.Equal(t, "WARN", loggedLevel(t, sink, "Failed to send scraped metrics batch"), "a broken invariant loses data silently")
	require.Contains(t, sink.String(), "send failed")
	require.Equal(t, drops, scraperDrops(t), "a branch production never takes counted a drop")

	store.flush()
	require.EqualValues(t, 1, attempts.Load(), "the failed batch is not retried")
	store.batchMu.Lock()
	require.Empty(t, store.batch)
	store.batchMu.Unlock()
}
