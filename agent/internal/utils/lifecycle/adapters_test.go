package lifecycle

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/httpserver"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// hangingServer's Stop returns only when its context ends.
type hangingServer struct{ stopped atomic.Bool }

func (*hangingServer) Start() error { return nil }
func (s *hangingServer) Stop(ctx context.Context) error {
	<-ctx.Done()
	s.stopped.Store(true)
	return ctx.Err()
}

// The stop outlives the caller's wait but is bounded: it used to call the
// server's Stop with context.Background(), so a server that never drained kept
// the attempt, and every StopAll joining it, blocked forever.
func TestServerStopIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := &hangingServer{}
		o := NewOrchestrator(testLogger())
		o.Register(NewServerComponent("diagnostic_server", server))
		require.NoError(t, o.StartAll(context.Background()))
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.ErrorIs(t, o.StopAll(ctx), context.DeadlineExceeded, "the caller's wait is bounded by its context")
		time.Sleep(serverStopBudget)
		synctest.Wait()
		assert.True(t, server.stopped.Load(), "the stop ends within its budget")
		require.ErrorIs(t, o.StopAll(context.Background()), context.DeadlineExceeded, "and reports the incomplete stop")
	})
}

// Spec: agent-lifecycle.md criterion 1. A start whose context is already
// cancelled starts nothing, and the shutdown then has nothing to stop.
func TestAdaptersDoNotStartResourcesForCancelledOwner(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	components := []Component{
		NewFuncComponent("func", func(context.Context) { t.Error("cancelled work started") }, func() { t.Error("a component that never started was stopped") }),
		NewServerComponent("server", nil),
		NewLoopComponent("loop", func(context.Context) error {
			t.Error("cancelled loop started")
			return nil
		}, func(context.Context) error {
			t.Error("a loop that never started was cleaned up")
			return nil
		}),
	}
	for _, component := range components {
		t.Run(component.Name(), func(t *testing.T) {
			o := NewOrchestrator(testLogger())
			o.Register(component)
			require.ErrorIs(t, o.StartAll(ctx), context.Canceled)
			require.NoError(t, o.StopAll(context.Background()))
		})
	}
}

// Spec: agent-lifecycle.md criterion 5. A loop component runs its loop on a
// child of the start context, and its stop cancels the loop, waits for it to
// return and only then runs the cleanup, once. The scraper's cleanup used to
// be the one adapter that waited; the health service, the system monitor and
// the version refresher each owned their goroutine behind their own
// Start/Stop.
func TestLoopComponentJoinsRunBeforeCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var runs, cleanups atomic.Int32
		var returned, cleanedAfterReturn atomic.Bool
		c := NewLoopComponent("loop", func(ctx context.Context) error {
			runs.Add(1)
			<-ctx.Done()
			time.Sleep(time.Second) // the loop takes a while to wind down
			returned.Store(true)
			return nil
		}, func(context.Context) error {
			cleanups.Add(1)
			cleanedAfterReturn.Store(returned.Load())
			return nil
		})
		assert.Equal(t, "loop", c.Name())

		parent, cancelParent := context.WithCancel(context.Background())
		require.NoError(t, c.Start(parent))
		synctest.Wait()
		require.EqualValues(t, 1, runs.Load(), "Start runs the loop")
		require.False(t, returned.Load())

		cancelParent() // the loop runs on a child of the start context
		synctest.Wait()
		require.Zero(t, cleanups.Load(), "only Stop runs the cleanup")

		require.NoError(t, c.Stop(context.Background()))
		require.True(t, returned.Load(), "Stop returns after the loop did")
		require.EqualValues(t, 1, cleanups.Load())
		require.True(t, cleanedAfterReturn.Load(), "the cleanup ran before the loop returned")
	})
}

// Spec: agent-lifecycle.md criterion 5. A loop that panics is recovered: the
// panic is counted as lifecycle/<name>_run and becomes the stop's error, and
// the cleanup still runs.
func TestLoopComponentPanicBecomesStopError(t *testing.T) {
	reader := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")

	var cleaned atomic.Bool
	c := NewLoopComponent("scraper_manager", func(context.Context) error { panic("scrape failed") },
		func(context.Context) error {
			cleaned.Store(true)
			return nil
		})
	require.NoError(t, c.Start(context.Background()))
	require.ErrorContains(t, c.Stop(context.Background()), "scraper_manager run panic: scrape failed")
	require.True(t, cleaned.Load(), "the cleanup runs after a panicking loop too")
	assert.Equal(t, int64(1), panicsCounted(t, reader, "lifecycle", "scraper_manager_run"))
}

// A loop's error and its cleanup's error both reach Stop.
func TestLoopComponentStopJoinsRunAndCleanupErrors(t *testing.T) {
	runErr, cleanupErr := errors.New("loop failed"), errors.New("cleanup failed")
	c := NewLoopComponent("loop", func(context.Context) error { return runErr },
		func(context.Context) error { return cleanupErr })
	require.NoError(t, c.Start(context.Background()))
	err := c.Stop(context.Background())
	require.ErrorIs(t, err, runErr)
	require.ErrorIs(t, err, cleanupErr)
}

func panicsCounted(_ *testing.T, panics *metricstest.Delta, component, operation string) int64 {
	return int64(panics.Added("component", component, "operation", operation))
}

func TestFuncComponent(t *testing.T) {
	var started, stopped atomic.Bool
	c := NewFuncComponent("sysmon",
		func(context.Context) { started.Store(true) },
		func() { stopped.Store(true) },
	)
	assert.Equal(t, "sysmon", c.Name())

	require.NoError(t, c.Start(context.Background()))
	assert.True(t, started.Load())

	require.NoError(t, c.Stop(context.Background()))
	assert.True(t, stopped.Load())
}

func TestServerComponentStartFailsOnListenError(t *testing.T) {
	for name, server := range map[string]server{
		"diagnostic": httpserver.NewDiagnosticServer(testLogger(), httpserver.DiagnosticOptions{Address: "invalid://bad-address"}),
		"metrics":    httpserver.NewMetricsServer("invalid://bad-address", testLogger()),
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorContains(t, NewServerComponent(name, server).Start(context.Background()), name+" server listen")
		})
	}
}

// The scraper keeps its SD/scrape-pool metrics in a private registry; cmd/server
// passes it to the metrics server so /metrics can distinguish "scraper died"
// from "never configured". (Here, not in httpserver: that package's tests fill
// the default registry with duplicate collectors.)
func TestMetricsServerServesExtraGatherers(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{Name: "extra_gatherer_probe"}))

	addr := reserveAddr(t)
	c := NewServerComponent("metrics_server", httpserver.NewMetricsServer(addr, testLogger(), reg))
	require.NoError(t, c.Start(context.Background()))
	t.Cleanup(func() { _ = c.Stop(context.Background()) })

	resp, err := http.Get("http://" + addr + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Contains(t, string(body), "extra_gatherer_probe")
}
