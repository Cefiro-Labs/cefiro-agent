package background_test

import (
	"bytes"
	"context"
	"log/slog"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-metrics.md criterion 12. A tick that panics is
// recovered, logged with the panicking frames and counted in
// cefiro_storage_agent_panics_total; the loop keeps its cadence. nodefs, the kubelet
// prober and the Ceph connectivity checker used to let such a panic end the
// agent.
func TestEveryRecoversPanickingTickAndCounts(t *testing.T) {
	reader := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	var ticks []time.Duration
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		start := time.Now()
		var wg sync.WaitGroup
		wg.Go(func() {
			background.Every(ctx, time.Second, true, logger, "every_test", "tick", func(context.Context) {
				ticks = append(ticks, time.Since(start))
				if n := len(ticks); n == 1 || n == 3 {
					panicInTick()
				}
			})
		})
		time.Sleep(4*time.Second + time.Millisecond)
		cancel()
		wg.Wait()
	})
	assert.Equal(t, []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second, 4 * time.Second}, ticks,
		"the first tick runs at once, and a panic changes nothing in the cadence")
	assert.Equal(t, 2, bytes.Count(logs.Bytes(), []byte("Panic recovered")))
	assert.Contains(t, logs.String(), "panicInTick", "the logged stack holds the panicking frames")
	assert.Equal(t, int64(2), panicsCounted(t, reader, "every_test", "tick"))
}

func TestEveryWithoutImmediateWaitsOneInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		start := time.Now()
		var first time.Duration = -1
		var wg sync.WaitGroup
		wg.Go(func() {
			background.Every(ctx, time.Second, false, slog.Default(), "every_test", "tick", func(context.Context) {
				if first < 0 {
					first = time.Since(start)
				}
			})
		})
		time.Sleep(1500 * time.Millisecond)
		cancel()
		wg.Wait()
		require.Equal(t, time.Second, first)
	})
}

//go:noinline
func panicInTick() { panic("tick failed") }

func panicsCounted(_ *testing.T, panics *metricstest.Delta, component, operation string) int64 {
	return int64(panics.Added("component", component, "operation", operation))
}

// RecoverValue hands the recovered value to a caller that turns the panic
// into its own error, counted and logged like Recover; a function that
// returns gives nil, and panic(nil) still reads as a panic.
func TestRecoverValueReturnsThePanicValue(t *testing.T) {
	reader := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))

	assert.Nil(t, background.RecoverValue(logger, "every_test", "value", func() {}))
	assert.Equal(t, "boom", background.RecoverValue(logger, "every_test", "value", func() { panic("boom") }))
	var nilPanic *runtime.PanicNilError
	require.ErrorAs(t, background.RecoverValue(logger, "every_test", "value", func() { panic(nil) }).(error), &nilPanic)

	assert.Equal(t, 2, bytes.Count(logs.Bytes(), []byte("Panic recovered")))
	assert.Equal(t, int64(2), panicsCounted(t, reader, "every_test", "value"))
}
