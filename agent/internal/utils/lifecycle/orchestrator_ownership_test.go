package lifecycle

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/httpserver"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

type heldComponent struct {
	starts, stops atomic.Int32
	entered       chan struct{}
	release       chan struct{}
	stopErr       error
}

func (c *heldComponent) Name() string { return "held" }
func (c *heldComponent) Start(context.Context) error {
	c.starts.Add(1)
	return nil
}
func (c *heldComponent) Stop(context.Context) error {
	if c.stops.Add(1) == 1 {
		close(c.entered)
	}
	<-c.release
	return c.stopErr
}

func TestOrchestratorRetainsTimedOutStopAndRejectsRestart(t *testing.T) {
	// Fake time: the 10ms deadlines expire as soon as StopAll parks.
	synctest.Test(t, testOrchestratorRetainsTimedOutStopAndRejectsRestart)
}

func testOrchestratorRetainsTimedOutStopAndRejectsRestart(t *testing.T) {
	c := &heldComponent{entered: make(chan struct{}), release: make(chan struct{})}
	defer func() {
		select {
		case <-c.release:
		default:
			close(c.release)
		}
	}()
	o := NewOrchestrator(testLogger())
	o.Register(c)
	require.NoError(t, o.StartAll(context.Background()))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, o.StopAll(ctx), context.DeadlineExceeded)
	<-c.entered
	require.Error(t, o.StartAll(context.Background()), "old Stop is still running")
	second, secondCancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer secondCancel()
	require.ErrorIs(t, o.StopAll(second), context.DeadlineExceeded, "pending ownership cannot disappear after timeout")
	require.EqualValues(t, 1, c.stops.Load())
	close(c.release)
	joined, joinCancel := context.WithTimeout(context.Background(), time.Second)
	defer joinCancel()
	require.NoError(t, o.StopAll(joined), "later callers can join the original stop")
	require.Error(t, o.StartAll(context.Background()), "the orchestrator is explicitly single-use")
	require.EqualValues(t, 1, c.starts.Load())
	require.EqualValues(t, 1, c.stops.Load())
}

func TestOrchestratorRetainsFailedStopResultAfterStartFailure(t *testing.T) {
	stopErr := errors.New("cleanup incomplete")
	startErr := errors.New("startup failed")
	c := &heldComponent{entered: make(chan struct{}), release: make(chan struct{}), stopErr: stopErr}
	close(c.release)
	o := NewOrchestrator(testLogger())
	o.Register(c)
	o.Register(&mockComponent{name: "failed", startErr: startErr})
	require.ErrorIs(t, o.StartAll(context.Background()), startErr)
	require.ErrorIs(t, o.StopAll(context.Background()), stopErr)
	require.ErrorIs(t, o.StopAll(context.Background()), stopErr, "a failed stop must not become a successful shutdown")
	require.EqualValues(t, 1, c.stops.Load(), "a component must not receive duplicate stop calls")
}

func TestOrchestratorStopBeforeStartClosesAdmission(t *testing.T) {
	o := NewOrchestrator(testLogger())
	c := &mockComponent{name: "worker"}
	o.Register(c)
	require.NoError(t, o.StopAll(context.Background()))
	require.Error(t, o.StartAll(context.Background()))
	require.False(t, c.wasStarted())
}

// Spec: agent-lifecycle.md criterion 5. The orchestrator is the one owner of a
// stop that outlives its share, for the adapters the agent registers as well
// as for a component that ignores its context: a later StopAll joins the same
// attempt and gets its real result once it finished, the component's stop
// runs once, and no second start overlaps it. The adapters used to retain the
// attempt a second time and answer the orchestrator's wait with their own
// "still stopping", which the orchestrator then kept: a StopAll after the
// stop had finished still reported it incomplete.
func TestTimedOutStopStaysOwnedByOrchestrator(t *testing.T) {
	t.Run("func", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var starts, stops atomic.Int32
			var runCtx context.Context
			entered, release := make(chan struct{}), make(chan struct{})
			c := NewFuncComponent("worker", func(ctx context.Context) {
				runCtx = ctx
				starts.Add(1)
			}, func() {
				stops.Add(1)
				close(entered)
				<-release
			})
			o := NewOrchestrator(testLogger())
			o.Register(c)
			requireStopStaysOwned(t, o, entered, release, func() {
				require.ErrorIs(t, runCtx.Err(), context.Canceled, "the stop cancels the run context first")
			})
			require.EqualValues(t, 1, starts.Load())
			require.EqualValues(t, 1, stops.Load(), "a repeated StopAll joins the one stop attempt")
		})
	})

	t.Run("scraper", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			manager := &delayedOwnedScraper{
				Manager: scraper.NewManager(testLogger()),
				entered: make(chan struct{}), release: make(chan struct{}),
			}
			o := NewOrchestrator(testLogger())
			o.Register(NewLoopComponent("scraper", func(ctx context.Context) error {
				manager.Run(ctx)
				return nil
			}, manager.StopContext))
			requireStopStaysOwned(t, o, manager.entered, manager.release, func() {
				require.Zero(t, manager.stops.Load(), "cleanup cannot precede the still-pending Run")
			})
			require.True(t, manager.runReturned.Load())
			require.False(t, manager.stopBeforeReturn.Load(), "cleanup ran before Run returned")
			require.EqualValues(t, 1, manager.stops.Load(), "a repeated StopAll shares the cleanup")
		})
	})

	t.Run("metrics", func(t *testing.T) {
		gatherer := &blockedMetricsGatherer{entered: make(chan struct{}), release: make(chan struct{})}
		addr := reserveAddr(t)
		o := NewOrchestrator(testLogger())
		o.Register(NewServerComponent("metrics", httpserver.NewMetricsServer(addr, testLogger(), gatherer)))
		require.NoError(t, o.StartAll(context.Background()))
		requestDone := make(chan error, 1)
		go func() {
			client := &http.Client{Timeout: 5 * time.Second}
			resp, err := client.Get("http://" + addr + "/metrics")
			if err == nil {
				_, err = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			requestDone <- err
		}()
		<-gatherer.entered
		requireTimedOutStop(t, o)
		close(gatherer.release)
		require.NoError(t, <-requestDone)
		joined, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, o.StopAll(joined), "a later StopAll gets the finished stop's result")
	})
}

// reserveAddr returns a loopback address with a port that was free a moment
// ago, for a server the test starts and then reaches.
func reserveAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// requireStopStaysOwned starts o, lets its one component's stop block until
// release, and checks the ownership rules around it. whileHeld runs while the
// stop is still blocked.
func requireStopStaysOwned(t *testing.T, o *Orchestrator, entered, release chan struct{}, whileHeld func()) {
	t.Helper()
	require.NoError(t, o.StartAll(context.Background()))
	requireTimedOutStop(t, o)
	<-entered
	whileHeld()
	close(release)
	joined, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, o.StopAll(joined), "a later StopAll gets the finished stop's result")
	require.Error(t, o.StartAll(context.Background()), "the orchestrator is single-use")
}

// requireTimedOutStop runs two StopAll calls that end before the held stop
// does, with a refused StartAll between them.
func requireTimedOutStop(t *testing.T, o *Orchestrator) {
	t.Helper()
	first, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, o.StopAll(first), context.DeadlineExceeded)
	require.Error(t, o.StartAll(context.Background()), "the old stop is still running")
	second, cancelSecond := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancelSecond()
	require.ErrorIs(t, o.StopAll(second), context.DeadlineExceeded, "the pending stop stays owned after a timeout")
}

type delayedOwnedScraper struct {
	*scraper.Manager
	entered          chan struct{}
	release          chan struct{}
	runReturned      atomic.Bool
	stopBeforeReturn atomic.Bool
	stops            atomic.Int32
}

func (m *delayedOwnedScraper) Run(ctx context.Context) {
	close(m.entered)
	<-m.release // a scheduling delay before the real Run starts
	m.Manager.Run(ctx)
	m.runReturned.Store(true)
}
func (m *delayedOwnedScraper) StopContext(ctx context.Context) error {
	if !m.runReturned.Load() {
		m.stopBeforeReturn.Store(true)
	}
	m.stops.Add(1)
	return m.Manager.StopContext(ctx)
}

type blockedMetricsGatherer struct {
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (g *blockedMetricsGatherer) Gather() ([]*dto.MetricFamily, error) {
	g.once.Do(func() { close(g.entered) })
	<-g.release
	return nil, nil
}
