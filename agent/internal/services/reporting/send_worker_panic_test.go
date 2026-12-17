package reporting

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type panickingSender struct{}

func (panickingSender) Send(context.Context, *v1.ChangeSet) error { panic("bad frame") }

// syncBuffer is a log sink the worker goroutine and the test share.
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

func panicCount(_ *testing.T, panics *metricstest.Delta) int64 {
	return int64(panics.Added())
}

// Spec: agent-kinds-and-outbox criterion 41. A panic while the send worker
// handles a report must not leave reporting silently dead behind a connected
// stream: it is reported as a stream error, so the reconnector replaces the
// worker (and its reconnect queues a full scan), and the lost batch poisons
// its scan like a failed send. The panic is still logged and counted.
func TestSendWorkerPanicReportsStreamError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		reader := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
		eh := agenterrors.NewErrorHandler(logger)
		qp := NewQueueProcessor(4, logger, eh, nil)
		var mu sync.Mutex
		var reported []error
		qp.SetStreamErrorCallback(func(err error) {
			mu.Lock()
			defer mu.Unlock()
			reported = append(reported, err)
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		scan := time.Now()
		require.NoError(t, qp.EnqueueChangeSet(ctx, scanBatchAt(scan), 0))
		require.NoError(t, qp.EnqueueChangeSet(ctx, scanTrailerAt(scan), 0))

		done := make(chan struct{})
		go func() { defer close(done); qp.SendWorker(ctx, panickingSender{}) }()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("the worker that panicked must exit for the reconnector to replace it")
		}
		mu.Lock()
		require.Len(t, reported, 1, "the panic is reported as a stream error")
		assert.ErrorContains(t, reported[0], "send worker panic: bad frame")
		mu.Unlock()
		assert.True(t, qp.poisoned.Load(), "the lost batch poisons its scan")
		assert.Contains(t, logs.String(), "Panic recovered", "the panic is still logged")
		assert.EqualValues(t, 1, panicCount(t, reader), "and counted")

		// The replacement worker drops the broken scan's trailer.
		replacement := &sentRecorder{}
		workerCtx, stop := context.WithCancel(ctx)
		replaced := make(chan struct{})
		go func() { defer close(replaced); qp.SendWorker(workerCtx, replacement) }()
		synctest.Wait()
		stop()
		<-replaced
		assert.Empty(t, replacement.sent, "the trailer of a scan that lost a batch never reaches the API")
		assert.Empty(t, qp.changesQueue)
	})
}

// panicOnceContext panics the first time the worker loop asks whether it
// must stop: a panic outside the handling of one set.
type panicOnceContext struct {
	context.Context
	once sync.Once
}

func (c *panicOnceContext) Err() error {
	c.once.Do(func() { panic("outside a set") })
	return c.Context.Err()
}

// Spec: agent-kinds-and-outbox criterion 41. A panic outside the per-set
// handling ends the worker the same way: reported as a stream error, so the
// worker is replaced, and still logged and counted.
func TestSendWorkerPanicOutsideASetReportsStreamError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncBuffer
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		reader := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
		eh := agenterrors.NewErrorHandler(logger)
		qp := NewQueueProcessor(4, logger, eh, nil)
		var mu sync.Mutex
		var reported []error
		qp.SetStreamErrorCallback(func(err error) {
			mu.Lock()
			defer mu.Unlock()
			reported = append(reported, err)
		})

		done := make(chan struct{})
		go func() { defer close(done); qp.SendWorker(&panicOnceContext{Context: t.Context()}, &sentRecorder{}) }()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("the worker that panicked must exit for the reconnector to replace it")
		}
		mu.Lock()
		require.Len(t, reported, 1, "the panic is reported as a stream error")
		assert.ErrorContains(t, reported[0], "send worker panic: outside a set")
		mu.Unlock()
		assert.Contains(t, logs.String(), "Panic recovered")
		assert.EqualValues(t, 1, panicCount(t, reader))
	})
}

// Spec: agent-kinds-and-outbox criterion 41. The listener is the only
// consumer of the discoverer's channel and a stream error does not replace
// it, so it must survive a panic: one in a set's handling and one that
// escapes that handling's recovery (here poisoning the lost data batch
// panics, on a nil queue processor) are both logged with their stack and
// counted, and the listener goes on consuming.
func TestListenerPanicIsCountedAndTheListenerKeepsConsuming(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		reader := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
		eh := agenterrors.NewErrorHandler(logger)
		// One pool: each scan sends one data batch and its trailer.
		d := eventbased.NewEventBasedCephDiscoverer(bigPoolRM{n: 1}, logger, config.DiscoveryConfig{
			ChangeBufferSize: 4, FullScanInterval: time.Hour,
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, d.Start(ctx))
		defer d.Stop()

		var sets, dataBatches atomic.Int32
		panicking := convertFunc(func(cs *core.ChangeSet) (*v1.ChangeSet, error) {
			sets.Add(1)
			if !cs.Metadata.IsFinalBatch {
				dataBatches.Add(1)
			}
			panic("bad set")
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			NewListeners(logger, eh).ListenAndReportChanges(ctx, d, panicking, nil)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the listener must survive a panic that escapes a set's recovery")
		default:
		}
		assert.Empty(t, d.GetChanges(), "the listener consumed every set")
		require.GreaterOrEqual(t, dataBatches.Load(), int32(1), "the initial scan's batch reached the listener")
		// Each panic counted once: a trailer's in its recovery, a data
		// batch's by the listener after its poisoning panicked too.
		assert.EqualValues(t, sets.Load(), panicCount(t, reader))
		cancel()
		<-done
	})
}
