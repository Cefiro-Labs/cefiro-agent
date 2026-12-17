package reporting

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-metrics.md criterion 5 (reporting drop sites). Each
// site counts with metrics.CountDrop directly, so a queue without a Collector
// counts its drops too.
func TestReportingDropsAreCounted(t *testing.T) {
	countedQueue := testQueueProcessor
	ctx := context.Background()
	for _, tc := range []struct {
		reason string
		drop   func(t *testing.T)
	}{
		{"queue_full", func(t *testing.T) {
			qp := countedQueue(1)
			require.NoError(t, qp.EnqueueChangeSet(ctx, dataBatch(), 0))
			require.Error(t, qp.EnqueueChangeSet(ctx, dataBatch(), time.Millisecond))
		}},
		{"queue_byte_limit", func(t *testing.T) {
			qp := countedQueue(4)
			qp.queuedBytes.Store(int64(queueByteBudget))
			require.ErrorContains(t, qp.EnqueueChangeSet(ctx, dataBatch(), time.Second), "byte budget")
		}},
		{"send_failed", func(t *testing.T) {
			require.True(t, countedQueue(4).handleChangeSetSendError(ctx, dataBatch(), errors.New("processor refused")))
		}},
		{"cycle_poisoned", func(t *testing.T) {
			qp := countedQueue(4)
			scan := time.Now()
			qp.markCycleBroken(scanBatchAt(scan))
			sender := &sentRecorder{}
			require.True(t, qp.processQueuedChangeSet(ctx, scanTrailerAt(scan), acked(qp, sender)))
			require.Empty(t, sender.sent, "the broken scan's trailer is dropped")
		}},
		{"unconvertible", func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			eh := agenterrors.NewErrorHandler(logger)
			empty := convertFunc(func(*core.ChangeSet) (*v1.ChangeSet, error) {
				return &v1.ChangeSet{Metadata: &v1.ChangeMetadata{ScanType: "full", TotalChanges: 1}}, ErrEmptyAfterConversion
			})
			NewListeners(logger, eh).reportChange(ctx, &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "full", TotalChanges: 1}}, empty, countedQueue(4), nil)
		}},
		{"not_running", func(t *testing.T) {
			svc := testReportingService(t)
			svc.everRan.Store(true) // dropped after the service ran, not before its first run
			svc.ReportRadosChange(cephcontract.CephResourceChange{Resource: "cluster_status", Namespace: "rook-ceph"})
		}},
		// A daemon dump the converter refuses (a mon_dump without its quorum)
		// publishes nothing, and the collector does not emit it again until it
		// changes: counted, not only logged.
		{"rados_unconvertible", func(t *testing.T) {
			svc := testReportingService(t)
			svc.running = true
			svc.ReportRadosChange(cephcontract.CephResourceChange{Resource: "mon_dump", Namespace: "rook-ceph", Payload: []byte(`{"mons":[{"name":"a","rank":0}]}`)})
			require.Empty(t, svc.queueProcessor.changesQueue, "a refused dump publishes nothing")
		}},
		// A batch whose handling panics at the listener is dropped (its scan
		// poisoned), and the listener keeps running.
		{"conversion_panic", func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			eh := agenterrors.NewErrorHandler(logger)
			panics := convertFunc(func(*core.ChangeSet) (*v1.ChangeSet, error) { panic("converter bug") })
			qp := countedQueue(4)
			NewListeners(logger, eh).reportChange(ctx, &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "event", TotalChanges: 1}}, panics, qp, nil)
			require.Empty(t, qp.changesQueue)
		}},
		// A report the subscription excludes is not persisted; the catch-up
		// sends the state again.
		{"policy_rejected", func(t *testing.T) {
			testResponseHandler(t).processResponse(&v1.ChangeResponse{Status: agentwire.StatusPolicyRejected, MessageId: "m"})
		}},
		// A send worker a reconnect superseded drops the set it held.
		{"superseded", func(t *testing.T) {
			superseded, cancel := context.WithCancel(ctx)
			cancel()
			require.False(t, countedQueue(4).handleChangeSetSendError(superseded, dataBatch(), context.Canceled), "the superseded worker exits")
		}},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			counter := metrics.DropCounter(metrics.DropReporting, tc.reason)
			before := testutil.ToFloat64(counter)
			tc.drop(t)
			require.Equal(t, before+1, testutil.ToFloat64(counter))
		})
	}
}

// Spec: docs/specs/agent-metrics.md criterion 7. A set the superseded send
// worker held is sent again by the reconnection's full scan and RADOS resync,
// so dropping it loses nothing and logs at Debug; no scan sends a Kubernetes
// Events batch again, so losing one warns.
func TestSupersededSetLogsAtDebugUnlessItHoldsEvents(t *testing.T) {
	superseded, cancel := context.WithCancel(context.Background())
	cancel()
	events := &v1.ChangeSet{
		Metadata: &v1.ChangeMetadata{ScanType: "event", TotalChanges: 1},
		Added:    []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: agentwire.KubernetesEventKind, Name: "osd-0.17f"}}},
	}
	for _, tc := range []struct {
		name  string
		set   *v1.ChangeSet
		level slog.Level
	}{{"scan batch", dataBatch(), slog.LevelDebug}, {"events batch", events, slog.LevelWarn}} {
		t.Run(tc.name, func(t *testing.T) {
			var logged bytes.Buffer
			qp := testQueueProcessor(4)
			qp.logger = slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
			require.False(t, qp.handleChangeSetSendError(superseded, tc.set, context.Canceled))
			var record struct {
				Level string `json:"level"`
				Msg   string `json:"msg"`
			}
			require.NoError(t, json.Unmarshal(logged.Bytes(), &record), "one log line: %s", logged.String())
			require.Equal(t, tc.level.String(), record.Level, record.Msg)
		})
	}
}
