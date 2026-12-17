package commandstream

import (
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewService_WithScraperAndDefaultHeartbeat(t *testing.T) {
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	mc, _ := metrics.NewCollector(prometheus.NewRegistry())
	scraperMgr := &stubScraperManager{}

	svc := NewService(logger, nil, eh, mc, nil, ServiceResources{ScraperManager: scraperMgr}, func(string) {})
	assert.Equal(t, 30*time.Second, svc.heartbeatManager.heartbeatInterval, "the configured default of heartbeat_interval")
	assert.NotNil(t, scraperMgr.sender)
}

// Recovery teardown is part of the service's work, so Stop drains it. The
// service is single-use: Start after Stop is refused.
func TestServiceStopDrainsPendingReconnectTeardown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, _ := testCommandStreamService(t)
		require.NoError(t, svc.Start(context.Background()))
		entered := make(chan struct{})
		release := make(chan struct{})
		require.True(t, svc.streamManager.reconnector.Trigger(svc.run.get(), func() {
			close(entered)
			<-release
			svc.streamManager.CloseStream()
		}))
		<-entered
		stopped := make(chan struct{})
		go func() { _ = svc.StopContext(context.Background()); close(stopped) }()
		synctest.Wait() // Stop is parked on the teardown it must drain.
		select {
		case <-stopped:
			close(release)
			t.Fatal("Stop returned while old reconnect teardown could still close a new stream")
		default:
		}
		require.ErrorIs(t, svc.Start(context.Background()), errServiceStopped)
		close(release)
		select {
		case <-stopped:
		case <-time.After(2 * time.Second):
			t.Fatal("Stop did not drain completed recovery")
		}
		require.False(t, svc.streamManager.reconnector.IsReconnecting())
		require.ErrorIs(t, svc.Start(context.Background()), errServiceStopped)
	})
}
