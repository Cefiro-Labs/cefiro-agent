package main

import (
	"context"
	stderrors "errors"
	"fmt"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/reporting"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// serveAPI serves api on an in-memory listener for the test's life.
func serveAPI(t *testing.T, api v1.AgentCommandServer) *bufconn.Listener {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, api)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	return listener
}

// connect connects a's API connection, as Run's dial does.
func connect(t *testing.T, a *Agent) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, a.apiClient.WaitForReady(ctx))
}

// refusedReports refuses every report stream, as an API without its
// ReportChanges handler does.
type refusedReports struct{ shutdownAPI }

func (*refusedReports) ReportChanges(v1.AgentCommand_ReportChangesServer) error {
	return status.Error(codes.Unavailable, "reporting unavailable")
}

// Spec: agent-self-termination, run_failed row and criterion 5. A reporting
// start that panicked, or a discoverer that cannot start, leaves the service
// unable to report for good: the single-use discoverer is stopped. The agent
// requests the failure exit (run_failed) instead of staying up without
// reporting. A report stream whose first open fails is no reason to exit: its
// reconnector retries it.
func TestReportingStartPanicIsTerminal(t *testing.T) {
	t.Run("start panics", func(t *testing.T) {
		listener := serveAPI(t, &shutdownAPI{ready: make(chan struct{})})
		a := newTestAgent(t, withInMemoryAPI(listener))
		// The same service NewAgent builds, with a resync that panics.
		a.eventReportingService = reporting.NewService(a.logger, a.resourceManager, v1.NewAgentCommandClient(a.apiClient.Conn()),
			a.serviceContext(), a.config, a.errorHandler, reporting.ServiceDependencies{
				Metrics:     a.metricsCollector,
				RadosResync: func() { panic("resync failed") }, Fatal: a.onReportingFatal,
			})
		connect(t, a)
		a.startStreams()

		request := a.requestedExit()
		require.NotNil(t, request, "a startup panic requests the failure exit")
		assert.Equal(t, exitCodeFailure, request.code)
		assert.Equal(t, exitRunFailed, request.reason)
		assert.Contains(t, request.detail, "resync failed")
		require.Eventually(t, func() bool { return a.serviceContext().Err() != nil }, 5*time.Second, 10*time.Millisecond,
			"the run is ended so the ordered shutdown runs")
	})

	t.Run("discoverer cannot start", func(t *testing.T) {
		a := newTestAgent(t)
		a.onReportingFatal(fmt.Errorf("error starting event-based discoverer: %w", stderrors.New("discoverer has been stopped")))
		request := a.requestedExit()
		require.NotNil(t, request)
		assert.Equal(t, exitRunFailed, request.reason)
		assert.Contains(t, request.detail, "discoverer has been stopped")
	})

	t.Run("first open fails", func(t *testing.T) {
		listener := serveAPI(t, &refusedReports{shutdownAPI{ready: make(chan struct{})}})
		a := newTestAgent(t, withInMemoryAPI(listener))
		connect(t, a)
		a.startStreams()
		assert.Nil(t, a.requestedExit(), "the reconnector retries a refused first open")
		assert.Equal(t, codes.Unavailable, status.Code(a.eventReportingService.LastDownErr()))
		assert.NoError(t, a.serviceContext().Err())
	})
}
