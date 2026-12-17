package reporting

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func testReportingServiceWithClient(t *testing.T, client *mockAgentCommandClient, runtimes ...reportingRuntime) *Service {
	t.Helper()
	eh := agenterrors.NewErrorHandler(slog.Default())
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	cfg := &config.Config{
		Discovery: config.DiscoveryConfig{
			ChangeBufferSize: 10,
			FullScanInterval: time.Hour,
			EventSendTimeout: time.Second,
		},
		ReconnectDelay:    time.Millisecond,
		MaxReconnectDelay: time.Millisecond,
	}
	svc := NewService(
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		&listenerStubRM{},
		client,
		context.Background(),
		cfg,
		eh,
		ServiceDependencies{Metrics: mc},
	)
	if len(runtimes) > 0 {
		svc.runtime = runtimes[0]
	}
	return svc
}

// The service is started once: its reconnector owns the stream from then on,
// so a second Start is refused, even after the first returned.
func TestService_Start_AlreadyStarted(t *testing.T) {
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: &mockReportChangesStream{}})
	svc.started = true
	err := svc.Start()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "already started")
}

// Spec: docs/specs/agent-connection.md, criterion 53. Start never fails for a
// remote reason: a first open that fails is the reconnector's to retry, like
// any reopen, and the service runs once a round brings the stream up. It used
// to return the error, and cmd/server retried the whole Start on a policy of
// its own.
func TestService_Start_FirstOpenFailureIsRetriedByReconnector(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &flakyReportClient{mockAgentCommandClient: mockAgentCommandClient{stream: &mockReportChangesStream{}}, fails: 2}
		svc := testReportingServiceWithClient(t, nil, reportingRuntime{settleDelay: time.Millisecond, handshakeTimeout: time.Second})
		svc.streamManager = testStreamMgr(client, time.Second)
		defer func() { assert.NoError(t, svc.StopContext(context.Background())) }()

		require.NoError(t, svc.Start())
		require.ErrorContains(t, svc.LastDownErr(), "stream down")
		require.False(t, svc.IsRunning(), "the service runs once its stream was up")
		time.Sleep(time.Minute)
		synctest.Wait()
		require.True(t, svc.IsRunning(), "the reconnector never brought the stream up")
		require.EqualValues(t, 3, client.calls.Load(), "two refused opens, then the stream")
		require.True(t, svc.IsTransportHealthy())
	})
}

// A discoverer that cannot start while the service runs is fatal: it is
// single-use, so nothing would ever report the cluster again. The service
// tells the agent (Fatal), which exits run_failed.
func TestService_Start_DiscovererFailureIsFatal(t *testing.T) {
	// Blocking recvCh: the response handler parks in Recv instead of racing the
	// failure teardown.
	stream := &mockReportChangesStream{recvCh: make(chan *v1.ChangeResponse)}
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: stream})
	defer func() { _ = svc.StopContext(context.Background()) }()
	fatal := make(chan error, 1)
	svc.fatal = func(err error) { fatal <- err }

	// Single-use discoverer: Start+Stop makes a second Start fail.
	d := eventbased.NewEventBasedCephDiscoverer(&listenerStubRM{}, svc.logger, config.DiscoveryConfig{
		ChangeBufferSize: 4,
		FullScanInterval: time.Hour,
	})
	require.NoError(t, d.Start(context.Background()))
	d.Stop()
	svc.discoverer = d

	require.NoError(t, svc.Start(), "the stream is up; the discoverer starts in the background")
	select {
	case err := <-fatal:
		require.ErrorContains(t, err, "error starting event-based discoverer")
	case <-time.After(5 * time.Second):
		t.Fatal("a discoverer that cannot start was not reported")
	}
}

func TestService_Start_SuccessAndStop(t *testing.T) {
	stream := &mockReportChangesStream{recvCh: make(chan *v1.ChangeResponse)}
	client := &mockAgentCommandClient{stream: stream}
	svc := testReportingServiceWithClient(t, client)

	var resyncCalled atomic.Bool
	svc.radosResync = func() { resyncCalled.Store(true) }

	require.NoError(t, svc.Start())
	assert.True(t, svc.IsRunning())
	// Same gap reconnect() closes: RADOS changes emitted while the service was
	// down are digest-suppressed until the collector's own 10-minute full scan.
	assert.True(t, resyncCalled.Load(), "a successful Start must ask the Ceph collector for a full re-emit")

	require.NoError(t, svc.StopContext(context.Background()))
	assert.False(t, svc.IsRunning())
}

// The initial spread and the settle delay run on synctest's fake clock.
func TestService_ReconnectLoop_Success(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &mockReportChangesStream{}
		client := &mockAgentCommandClient{stream: stream}
		svc := testReportingServiceWithClient(t, client)
		svc.running = true
		defer func() { assert.NoError(t, svc.StopContext(t.Context())) }()
		svc.reconnector.Policy = retry.Policy{Backoff: retry.Backoff{Initial: time.Millisecond, Max: time.Millisecond}, Attempts: 1, Metrics: svc.metrics}

		require.True(t, recoverInline(svc))
		require.True(t, svc.IsTransportHealthy(), "the reopened stream has a reader and a connected manager")
	})
}

func TestService_ReconnectLoop_ShutdownDuringBackoff(t *testing.T) {
	synctest.Test(t, testServiceReconnectLoopShutdownDuringBackoff)
}

func testServiceReconnectLoopShutdownDuringBackoff(t *testing.T) {
	client := &mockAgentCommandClient{streamErr: errors.New("fail")}
	svc := testReportingServiceWithClient(t, client)
	svc.reconnector.Policy = retry.Policy{Backoff: retry.Backoff{Initial: 200 * time.Millisecond, Max: 200 * time.Millisecond}, Attempts: 3}

	done := make(chan struct{})
	go func() {
		recoverInline(svc)
		close(done)
	}()

	synctest.Wait() // the loop is parked in its 200ms backoff
	svc.cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnect loop did not exit when context cancelled during backoff")
	}
}

// countingObserver is listenerStubRM counting its listings per kind, so a
// test can count the full scans that ran.
type countingObserver struct {
	listenerStubRM
	mu    sync.Mutex
	lists map[string]int
}

func (c *countingObserver) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	c.mu.Lock()
	c.lists[gvk.Kind]++
	c.mu.Unlock()
	return c.listenerStubRM.ListResources(ctx, gvk, opts)
}

func (c *countingObserver) listed(kind string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lists[kind]
}

// Spec: scan-cycle-stale-cleanup criterion 27. Every successful
// ReportChanges reconnection queues one full scan and one RADOS resync; a
// reopening that fails queues neither. A full scan lists StorageClasses once,
// so their listings count the scans. The settle delay, the scan min gap and
// the scans run on synctest's fake clock.
func TestReconnectQueuesOneFullScanAndRadosResync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &mockAgentCommandClient{stream: &mockReportChangesStream{}}
		svc := testReportingServiceWithClient(t, client)
		defer func() { assert.NoError(t, svc.StopContext(t.Context())) }()
		rm := &countingObserver{lists: map[string]int{}}
		svc.discoverer = eventbased.NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
			config.DiscoveryConfig{ChangeBufferSize: 10, FullScanInterval: time.Hour, EventSendTimeout: time.Second})
		var resyncs atomic.Int32
		svc.radosResync = func() { resyncs.Add(1) }

		// The service runs: its discoverer started once the stream was up.
		svc.running = true
		require.NoError(t, svc.discoverer.Start(svc.ctx))
		defer svc.discoverer.Stop()
		changes := svc.discoverer.GetChanges()
		go func() {
			for range changes { // the scans' sets; closed by Stop
			}
		}()
		scansAfterAMinute := func() int {
			time.Sleep(time.Minute) // past the 20 s min gap and any queued scan
			synctest.Wait()
			return rm.listed("StorageClass")
		}
		// The initial scan, and the one the watchers' first connections queue.
		settled := scansAfterAMinute()
		require.Positive(t, settled)
		require.Equal(t, settled, scansAfterAMinute(), "nothing else queues a scan")

		require.NoError(t, svc.reconnect())
		require.Equal(t, settled+1, scansAfterAMinute(), "a reconnection queues one full scan")
		require.EqualValues(t, 1, resyncs.Load(), "a reconnection requests one RADOS resync")

		client.streamErr = status.Error(codes.Unavailable, "API down")
		require.Error(t, svc.reconnect())
		require.Equal(t, settled+1, scansAfterAMinute(), "a failed reopening queues no scan")
		require.EqualValues(t, 1, resyncs.Load(), "a failed reopening requests no resync")
	})
}

// ctxAwareReportClient hands each stream the context streamutil.Manager.Open
// derived from the service context, so the mock Recv wakes exactly where a real
// one does: when that context is cancelled.
type ctxAwareReportClient struct {
	v1.AgentCommandClient
	last atomic.Pointer[ctxAwareStream]
}

func (c *ctxAwareReportClient) ReportChanges(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_ReportChangesClient, error) {
	s := &ctxAwareStream{ctx: ctx, entered: make(chan struct{})}
	c.last.Store(s)
	return s, nil
}

type ctxAwareStream struct {
	v1.AgentCommand_ReportChangesClient
	ctx     context.Context
	svcCtx  context.Context
	entered chan struct{}
	// sawServiceCtxCancelled records whether the SERVICE context was already
	// cancelled at the moment this stream died.
	sawServiceCtxCancelled atomic.Bool
}

func (s *ctxAwareStream) Send(*v1.ChangeSet) error { return nil }

func (s *ctxAwareStream) Recv() (*v1.ChangeResponse, error) {
	close(s.entered)
	<-s.ctx.Done()
	if s.svcCtx != nil {
		s.sawServiceCtxCancelled.Store(s.svcCtx.Err() != nil)
	}
	return nil, status.Error(codes.Canceled, "stream closed")
}

// Stop() must cancel the service context BEFORE closing the stream — the order
// the failed-Start branch already uses. Closing first woke the response handler
// with a live context, so its supersession guard did not fire and every Stop()
// (graceful shutdown and the runner's redial alike) leaked a reconnect loop that
// wrote to the shared ConnectionMonitor and could reopen an authenticated
// ReportChanges stream mid-shutdown.
func TestService_Stop_CancelsContextBeforeClosingStream(t *testing.T) {
	client := &ctxAwareReportClient{}
	svc := testReportingServiceWithClient(t, nil)
	svc.streamManager = testStreamMgr(client, time.Second)

	// A running discoverer makes Stop()'s teardown take real time, which is the
	// window the old ordering left open between closing the stream and
	// cancelling the context.
	require.NoError(t, svc.discoverer.Start(svc.ctx))

	stream, err := svc.streamManager.Open(svc.ctx)
	require.NoError(t, err)
	cs := client.last.Load()
	cs.svcCtx = svc.ctx

	var reconnectFired atomic.Bool
	svc.responseHandler.SetStreamErrorCallback(func(error) { reconnectFired.Store(true) })

	runCtx, runCancel := context.WithCancel(svc.ctx)
	svc.runCancel = runCancel

	handlerDone := make(chan struct{})
	go func() {
		svc.responseHandler.HandleResponses(runCtx, stream)
		close(handlerDone)
	}()

	<-cs.entered // the handler is parked in Recv, as it is in production
	svc.running = true
	require.NoError(t, svc.StopContext(context.Background()))

	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("response handler did not exit after Stop")
	}
	assert.True(t, cs.sawServiceCtxCancelled.Load(),
		"the stream must die from the service-context cancellation, not from a Close() that precedes it")
	assert.False(t, reconnectFired.Load(), "Stop must not make the response handler start a reconnect")
}

// reconnectContext binds its response handler to the run's context it is
// given, not to s.ctx: a reconnect loop triggered for a run that was retired
// (a Start that panicked, a stop) must die with it instead of tearing down a
// healthy stream.
func TestService_Reconnect_ResponseHandlerBoundToCurrentAttempt(t *testing.T) {
	// In the bubble the 200ms window below elapses only once every goroutine
	// has parked, so a late callback cannot slip past it.
	synctest.Test(t, testServiceReconnectResponseHandlerBoundToCurrentAttempt)
}

func testServiceReconnectResponseHandlerBoundToCurrentAttempt(t *testing.T) {
	runtime := defaultReportingRuntime()
	runtime.settleDelay = time.Millisecond
	// recvCh nil => Recv returns immediately, so the handler reaches its
	// supersession guard without any timing assumptions.
	stream := &mockReportChangesStream{}
	client := &mockAgentCommandClient{stream: stream}
	svc := testReportingServiceWithClient(t, client, runtime)

	fired := make(chan struct{}, 1)
	svc.responseHandler.SetStreamErrorCallback(func(error) { fired <- struct{}{} })

	// The run this reconnect belongs to is already retired.
	runCtx, runCancel := context.WithCancel(svc.ctx)
	runCancel()
	svc.runCancel = runCancel

	require.ErrorIs(t, svc.reconnectContext(runCtx), context.Canceled)

	select {
	case <-fired:
		t.Fatal("a reconnect belonging to a retired run must not trigger another reconnect")
	case <-time.After(200 * time.Millisecond):
	}
}

// The settle pause between closing and reopening a stream must be cancellable:
// an unconditional Sleep made shutdown wait it out before failing, widening the
// window in which a reconnect can reopen a stream on a stopping service.
func TestService_Reconnect_SettleDelayIsCancellable(t *testing.T) {
	runtime := defaultReportingRuntime()
	runtime.settleDelay = 5 * time.Second
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: &mockReportChangesStream{}}, runtime)
	svc.cancel()

	start := time.Now()
	err := svc.reconnect()
	require.Error(t, err)
	assert.Less(t, time.Since(start), 2*time.Second, "reconnect must abort the settle delay on shutdown")
}
