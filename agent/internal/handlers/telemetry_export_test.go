package handlers

import (
	"encoding/json"
	"strings"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"

	"github.com/stretchr/testify/require"
)

// TestDocumentDecodingIsStrict: the agent's decoder refuses a document with a field it does not know, at any depth,
// and one that is not a single JSON object, without repeating the document in its error (criterion 20).
func TestDocumentDecodingIsStrict(t *testing.T) {
	a := telemetryexport.Destination{ID: "d1", Name: "Loki", Kind: telemetryexport.KindLoki, Enabled: true, Endpoint: "https://loki.example.com/loki/api/v1/push"}
	a.Normalize()
	a.Auth = telemetryexport.Auth{Kind: telemetryexport.AuthBearer, Secret: "glc_SECRET-in-document"}
	a.Logs.ExcludePods = []string{"*-canary"}
	encoded, err := json.Marshal(telemetryexport.NewDocument([]telemetryexport.Destination{a}))
	require.NoError(t, err)
	doc, err := decodeDocument(string(encoded))
	require.NoError(t, err)
	require.NoError(t, doc.Validate())
	require.Equal(t, []string{"*-canary"}, doc.Destinations[0].Logs.ExcludePods)

	for name, text := range map[string]string{
		"an unknown top-level field": strings.Replace(string(encoded), `{"protocol"`, `{"future":1,"protocol"`, 1),
		"an unknown filter":          strings.Replace(string(encoded), `"exclude_pods"`, `"exclude_labels":["x"],"exclude_pods"`, 1),
		"not JSON":                   string(encoded[:len(encoded)-3]),
		"two values":                 string(encoded) + string(encoded),
		"a stray closing brace":      string(encoded) + "}",
		"empty":                      "",
	} {
		_, err := decodeDocument(text)
		require.Error(t, err, name)
		require.NotContains(t, err.Error(), "glc_SECRET", name)
	}
}

// TestAnUnknownFieldRefusesTheWholeDocument: apply answers an error and leaves the exporter untouched when the
// document carries a field this agent does not know (criterion 20).
func TestAnUnknownFieldRefusesTheWholeDocument(t *testing.T) {
	exporter := &recordingExporter{}
	doc := `{"protocol":"telemetry-export-v1","destinations":[],"sampling":{"ratio":0.1}}`
	result := HandleTelemetryExport("c1", &pb.TelemetryExportRequest{Action: telemetryexport.ActionApply, JsonDocument: doc}, exporter)
	require.Contains(t, result.GetTelemetryExportResponse().GetError(), "update the agent")
	require.Zero(t, exporter.applied)

	ok := HandleTelemetryExport("c2", &pb.TelemetryExportRequest{Action: telemetryexport.ActionApply, JsonDocument: `{"protocol":"telemetry-export-v1","destinations":[]}`}, exporter)
	require.Empty(t, ok.GetTelemetryExportResponse().GetError())
	require.Equal(t, 1, exporter.applied)
}

type recordingExporter struct {
	applied int
	names   []string
}

func (r *recordingExporter) Apply(doc telemetryexport.Document, agentName string) (telemetryexport.Status, error) {
	r.applied++
	r.names = append(r.names, agentName)
	return telemetryexport.Status{Protocol: telemetryexport.Capability, Revision: doc.Revision()}, nil
}

func (r *recordingExporter) Status() telemetryexport.Status {
	return telemetryexport.Status{Protocol: telemetryexport.Capability}
}

// TestAnInvalidAgentNameRefusesTheApply: an apply whose agent_name is not an RFC 1123 label of at most 63 characters
// answers an error and never reaches the exporter, which keeps its document, revision and name; a valid name, or
// none, reaches it as sent (docs/specs/telemetry-export.md, D16, criterion 42).
func TestAnInvalidAgentNameRefusesTheApply(t *testing.T) {
	const doc = `{"protocol":"telemetry-export-v1","destinations":[]}`
	exporter := &recordingExporter{}
	for _, name := range []string{"Prod_East", strings.Repeat("a", 64), "-prod"} {
		result := HandleTelemetryExport("c1", &pb.TelemetryExportRequest{Action: telemetryexport.ActionApply, JsonDocument: doc, AgentName: name}, exporter)
		require.Contains(t, result.GetTelemetryExportResponse().GetError(), "agent name", name)
		require.Empty(t, result.GetTelemetryExportResponse().GetJsonOutput(), name)
		require.NotContains(t, result.String(), "Prod_East")
	}
	require.Zero(t, exporter.applied, "the exporter keeps what it had")

	for _, name := range []string{"prod-east", ""} {
		ok := HandleTelemetryExport("c2", &pb.TelemetryExportRequest{Action: telemetryexport.ActionApply, JsonDocument: doc, AgentName: name}, exporter)
		require.Empty(t, ok.GetTelemetryExportResponse().GetError(), name)
	}
	require.Equal(t, []string{"prod-east", ""}, exporter.names)
}
