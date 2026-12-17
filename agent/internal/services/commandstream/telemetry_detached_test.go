package commandstream

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// telemetrySent returns the command IDs with prefix that stream sent, in order.
func telemetrySent(stream *bidirectionalCommandStream, prefix string) []string {
	var ids []string
	for _, r := range stream.sentResults() {
		if strings.HasPrefix(r.GetCommandId(), prefix) {
			ids = append(ids, r.GetCommandId())
		}
	}
	return ids
}

// Spec: docs/specs/kubelet-and-node-telemetry.md criterion 52; agent-metrics.md
// Drop sites (telemetry). The production service, through Start, against an
// API that goes away after the first connect.
//
// Before the command stream first connects nothing drains the telemetry lane:
// node-fs batches beyond its 64 messages evict the oldest (telemetry,
// queue_full), and the stream sends the 64 newest, in order, once it connects.
// After that the lane keeps draining across reconnects: while no stream is
// installed every message fails at once and counts as telemetry/send_failed,
// the lane never fills, nothing is evicted, and the next stream receives none
// of those messages.
func TestDetachedTelemetryBeforeAndAfterFirstConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.New(slog.DiscardHandler)
		eh := agenterrors.NewErrorHandler(logger)
		mc, err := metrics.NewCollector(prometheus.NewRegistry())
		require.NoError(t, err)
		api := &outageAPI{}
		svc := NewService(logger, api, eh, mc, nil, ServiceResources{}, func(string) {})
		lane := DefaultTelemetryChannelBuffer
		evicted := metrics.DropCounter(metrics.DropTelemetry, "queue_full")
		failed := metrics.DropCounter(metrics.DropTelemetry, "send_failed")

		// Before the first connect: the lane fills and evicts the oldest.
		evictedBefore := testutil.ToFloat64(evicted)
		const extra = 6
		for i := range lane + extra {
			require.NoError(t, svc.SendTelemetry(&v1.CommandResult{CommandId: fmt.Sprintf("pre-%03d", i)}))
		}
		require.Equal(t, evictedBefore+extra, testutil.ToFloat64(evicted), "each batch past a full lane evicts one")
		require.Len(t, svc.queues.telemetry, lane)

		require.NoError(t, svc.Start(t.Context()))
		t.Cleanup(func() { _ = svc.StopContext(context.Background()) })
		synctest.Wait()
		first := api.opened()[0]
		var want []string
		for i := extra; i < lane+extra; i++ {
			want = append(want, fmt.Sprintf("pre-%03d", i))
		}
		require.Equal(t, want, telemetrySent(first, "pre-"), "the connected stream sends the queued newest batches, in order")
		require.Empty(t, svc.queues.telemetry)

		// After the first connect the API goes away: the reader ends, the
		// stream is closed and every reopen is refused.
		api.setDown(true)
		close(first.recvCh)
		synctest.Wait()
		require.False(t, svc.streamManager.mgr.Connected(), "no stream is installed during the outage")

		evictedBefore, failedBefore := testutil.ToFloat64(evicted), testutil.ToFloat64(failed)
		const during = 2 * DefaultTelemetryChannelBuffer // more than the lane holds
		for i := range during {
			require.NoError(t, svc.SendTelemetry(&v1.CommandResult{CommandId: fmt.Sprintf("down-%03d", i)}))
			synctest.Wait()
		}
		require.Equal(t, failedBefore+during, testutil.ToFloat64(failed), "every message handed over without a stream fails once")
		require.Equal(t, evictedBefore, testutil.ToFloat64(evicted), "the draining lane never fills")
		require.Empty(t, svc.queues.telemetry)

		api.setDown(false)
		for range 600 {
			if svc.streamManager.mgr.Connected() && !svc.streamManager.reconnector.IsReconnecting() {
				break
			}
			time.Sleep(time.Second)
		}
		require.True(t, svc.streamManager.mgr.Connected(), "the command stream recovered")
		require.NoError(t, svc.SendTelemetry(&v1.CommandResult{CommandId: "post-000"}))
		synctest.Wait()
		streams := api.opened()
		next := streams[len(streams)-1]
		require.Empty(t, telemetrySent(next, "down-"), "a message given up during the outage reached the next stream")
		require.Equal(t, []string{"post-000"}, telemetrySent(next, "post-"), "the same lane drains to the reconnected stream")
	})
}
