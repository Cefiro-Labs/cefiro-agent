package commandstream

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metricbatch"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"

	"github.com/stretchr/testify/require"
)

// blockedExporter is an exporter whose destinations never answer: its offer records and returns, as the real one's
// does, and the test asserts the lane does not depend on it.
type blockedExporter struct {
	exportSpy
	offered [][]*v1.TimeSeries
}

func (b *blockedExporter) OfferMetrics(series []*v1.TimeSeries) {
	b.offered = append(b.offered, series)
}

func metricsResult(names ...string) *v1.CommandResult {
	var series []*v1.TimeSeries
	for _, name := range names {
		series = append(series, &v1.TimeSeries{Labels: []*v1.Label{{Name: "__name__", Value: name}}, Samples: []*v1.Sample{{Value: 1, Timestamp: 1}}})
	}
	return &v1.CommandResult{Payload: &v1.CommandResult_ScrapedMetrics{ScrapedMetrics: &v1.ScrapedMetrics{Timeseries: series}}}
}

// TestMetricsReachTheStreamAndTheExporter: every metrics message handed to the telemetry lane is offered to the
// exporter and queued for Cefiro exactly as without one: the fire-and-forget send still evicts the oldest on a full
// lane, the scrape flush still ends with ErrNoRoom, and the offer happens either way; a message that is not
// metrics is not offered (docs/specs/telemetry-export.md, criterion 22).
func TestMetricsReachTheStreamAndTheExporter(t *testing.T) {
	s, _ := testCommandStreamService(t)
	exporter := &blockedExporter{}
	s.offerMetrics = exporter.OfferMetrics
	s.queues.telemetry = make(chan *v1.CommandResult, 2) // Not started: nothing drains it.

	require.NoError(t, s.SendTelemetry(metricsResult("cefiro_node_fs_bytes")))
	require.NoError(t, s.SendTelemetry(&v1.CommandResult{CommandId: "not metrics"}))
	require.NoError(t, s.SendTelemetry(metricsResult("ceph_osd_up", "ceph_pool_bytes_used"))) // evicts the first, must not block
	require.Len(t, exporter.offered, 2, "only metrics are offered")
	require.Len(t, exporter.offered[1], 2)
	require.Equal(t, "not metrics", (<-s.queues.telemetry).CommandId)
	require.Equal(t, "ceph_osd_up", (<-s.queues.telemetry).GetScrapedMetrics().GetTimeseries()[0].GetLabels()[0].GetValue())

	// A scrape flush through the real batcher: offered whole, queued whole.
	flush := []*v1.TimeSeries{metricsResult("a").GetScrapedMetrics().Timeseries[0], metricsResult("b").GetScrapedMetrics().Timeseries[0]}
	require.NoError(t, metricbatch.Send(flush, 1, s.SendScrapedMetrics))
	require.Len(t, exporter.offered, 4)
	require.Len(t, s.queues.telemetry, 2)

	// A full lane ends the flush as before; the exporter was still offered the message.
	start := time.Now()
	err := s.SendScrapedMetrics(metricsResult("c"))
	require.ErrorIs(t, err, scraper.ErrNoRoom)
	require.GreaterOrEqual(t, time.Since(start), scraper.FlushInterval/2, "the lane waits for room as without an exporter")
	require.Len(t, exporter.offered, 5)

	// Without an exporter nothing is offered and nothing fails.
	s.offerMetrics = nil
	<-s.queues.telemetry
	require.NoError(t, s.SendTelemetry(metricsResult("d")))
}

// TestTelemetryExportReachesItsHandler: apply reaches the exporter with the document and answers its state; status
// reads it; an unknown action, a document that is not JSON and a service without an exporter are answered as
// errors that never repeat the document (criteria 5 and 20).
func TestTelemetryExportReachesItsHandler(t *testing.T) {
	const secret = "glc_SECRET-in-document"
	spy := &effectSpy{}
	d := spyDispatcher(t.Context(), spy)
	doc := telemetryexport.NewDocument([]telemetryexport.Destination{{ID: "d1", Name: "Loki", Kind: telemetryexport.KindLoki, Enabled: true,
		Endpoint: "https://loki.example.com/loki/api/v1/push", Auth: telemetryexport.Auth{Kind: telemetryexport.AuthBearer, Secret: secret}}})
	encoded, err := json.Marshal(doc)
	require.NoError(t, err)
	request := func(action, document string) *v1.Command {
		return &v1.Command{Id: "c1", Payload: &v1.Command_TelemetryExportRequest{TelemetryExportRequest: &v1.TelemetryExportRequest{Action: action, JsonDocument: document}}}
	}

	applied := d.Dispatch(request(telemetryexport.ActionApply, string(encoded))).GetTelemetryExportResponse()
	require.Empty(t, applied.GetError())
	var status telemetryexport.Status
	require.NoError(t, json.Unmarshal([]byte(applied.GetJsonOutput()), &status))
	require.Equal(t, doc.Revision(), status.Revision)
	require.NotContains(t, applied.GetJsonOutput(), secret)

	read := d.Dispatch(request(telemetryexport.ActionStatus, "")).GetTelemetryExportResponse()
	require.Empty(t, read.GetError())
	require.Contains(t, read.GetJsonOutput(), telemetryexport.Capability)

	for name, cmd := range map[string]*v1.Command{
		"unknown action": request("purge", string(encoded)),
		"empty action":   request("", string(encoded)),
		"not JSON":       request(telemetryexport.ActionApply, `{"destinations":[{"auth":{"secret":"`+secret+`"`),
	} {
		result := d.Dispatch(cmd)
		require.NotEmpty(t, result.GetTelemetryExportResponse().GetError(), name)
		require.Empty(t, result.GetTelemetryExportResponse().GetJsonOutput(), name)
		require.NotContains(t, result.String(), secret, name)
		require.True(t, commandResultFailed(result), name)
	}

	d.telemetryExport = nil
	none := d.Dispatch(request(telemetryexport.ActionStatus, ""))
	require.Contains(t, none.GetTelemetryExportResponse().GetError(), "not available")
}
