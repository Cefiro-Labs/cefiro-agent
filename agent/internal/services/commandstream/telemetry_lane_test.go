package commandstream

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
)

// The telemetry lane tolerates a nil entry (the sender skips it), so evicting
// one from a full lane must not dereference it.
func TestSendTelemetryEvictsANilEntryWithoutPanicking(t *testing.T) {
	s, _ := testCommandStreamService(t)
	s.queues.telemetry = make(chan *v1.CommandResult, 1)
	s.queues.telemetry <- nil

	require.NotPanics(t, func() { require.NoError(t, s.SendTelemetry(&v1.CommandResult{CommandId: "fresh"})) })
	require.Equal(t, "fresh", (<-s.queues.telemetry).GetCommandId())
}

// A scrape flush waits for room up to the flush interval and then ends with
// ErrNoRoom; a stopping service ends it at once with the same error.
func TestSendScrapedMetricsWaitsForRoomThenGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := testCommandStreamService(t)
		s.queues.telemetry = make(chan *v1.CommandResult, 1)
		require.NoError(t, s.SendScrapedMetrics(&v1.CommandResult{CommandId: "first"}))

		start := time.Now()
		err := s.SendScrapedMetrics(&v1.CommandResult{CommandId: "second"})
		require.ErrorIs(t, err, scraper.ErrNoRoom)
		require.Contains(t, err.Error(), "queue full")
		require.Equal(t, scraper.FlushInterval, time.Since(start))

		go func() { time.Sleep(time.Second); <-s.queues.telemetry }()
		require.NoError(t, s.SendScrapedMetrics(&v1.CommandResult{CommandId: "third"}), "room freed within the interval")

		ctx, cancel := context.WithCancel(context.Background())
		s.run.set(ctx)
		cancel()
		err = s.SendScrapedMetrics(&v1.CommandResult{CommandId: "fourth"})
		require.ErrorIs(t, err, scraper.ErrNoRoom)
		require.Contains(t, err.Error(), "stopping")
	})
}
