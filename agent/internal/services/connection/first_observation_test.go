package connection

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/require"
)

// recordedLogs collects JSON log records.
type recordedLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *recordedLogs) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}

// drain returns the records written since the last drain.
func (r *recordedLogs) drain(t *testing.T) []map[string]any {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var records []map[string]any
	dec := json.NewDecoder(&r.buf)
	for dec.More() {
		var rec map[string]any
		require.NoError(t, dec.Decode(&rec))
		records = append(records, rec)
	}
	r.buf.Reset()
	return records
}

func stateChanges(t *testing.T, g *metricstest.Gatherer) int64 {
	t.Helper()
	return int64(g.Counter("cefiro_storage_agent_connection_state_changes_total"))
}

// Spec: agent-connection.md criterion 17. The first observation of each
// stream is neither a failure nor a state change: a stream seen up says it is
// established, one not up yet says so at debug level. Every agent start used
// to log "ReportChanges connection restored" with a downtime of about 292
// years (time since the zero time), and "CommandStream connection failure
// (already disconnected)" with a counted failure while the stream was still
// waiting for its first answer. A real loss and recovery are still logged and
// counted, the recovery with the downtime since the loss.
func TestFirstObservationLogsNoFailureOrDowntime(t *testing.T) {
	logs := &recordedLogs{}
	collector, g := metricstest.New(t)
	cm := NewConnectionMonitor(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})), config.ConnectionMonitorConfig{}, nil, collector)

	cm.observeReportChanges(context.Background(), true, time.Time{})  // the report stream's first open
	cm.observeCommandStream(context.Background(), false, time.Time{}) // the command stream has no answer yet
	for _, rec := range logs.drain(t) {
		require.NotContains(t, rec, "downtime_duration", "%v", rec)
		require.NotEqual(t, "WARN", rec["level"], "%v", rec)
		require.NotContains(t, rec["msg"], "restored", "%v", rec)
	}
	require.Zero(t, cm.commandStream.FailureCount, "a first observation is not a failure")
	require.Zero(t, stateChanges(t, g), "a first observation is not a state change")

	cm.observeReportChanges(context.Background(), false, time.Time{})
	cm.observeReportChanges(context.Background(), true, time.Time{})
	cm.observeCommandStream(context.Background(), false, time.Time{})
	records := logs.drain(t)
	byMsg := map[string]map[string]any{}
	for _, rec := range records {
		byMsg[rec["msg"].(string)] = rec
	}
	require.Contains(t, byMsg, "ReportChanges connection lost")
	restored := byMsg["ReportChanges connection restored"]
	require.NotNil(t, restored, "%v", records)
	downtime, err := time.ParseDuration(restored["downtime_duration"].(string))
	require.NoError(t, err)
	require.Less(t, downtime, time.Minute)
	require.Contains(t, byMsg, "CommandStream connection failure (already disconnected)")
	require.Equal(t, 1, cm.commandStream.FailureCount)
	require.EqualValues(t, 2, stateChanges(t, g))
}
