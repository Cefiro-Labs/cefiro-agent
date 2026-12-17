package handlers

import (
	"encoding/json"
	"errors"
	"io"
	"strings"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
)

// TelemetryExporter is the agent's exporter as the command needs it (export.Exporter). Apply takes the document and
// the agent's name, which labels every exported item (docs/specs/telemetry-export.md, D16).
type TelemetryExporter interface {
	Apply(doc telemetryexport.Document, agentName string) (telemetryexport.Status, error)
	Status() telemetryexport.Status
}

// HandleTelemetryExport runs telemetry_export_request (docs/specs/telemetry-export.md): apply replaces the
// exporter's destinations with the document's and status reads their state; both answer a telemetryexport.Status.
// The document carries the destinations' secrets: neither it nor a parse error's excerpt of it is logged or
// answered (criterion 5).
func HandleTelemetryExport(cmdID string, req *pb.TelemetryExportRequest, exporter TelemetryExporter) *pb.CommandResult {
	answer := func(status telemetryexport.Status, failure string) *pb.CommandResult {
		response := &pb.TelemetryExportResponse{Error: failure}
		if failure == "" {
			out, err := json.Marshal(status)
			if err != nil {
				response.Error = "telemetry export state could not be encoded"
			} else {
				response.JsonOutput = string(out)
			}
		}
		return &pb.CommandResult{CommandId: cmdID, Payload: &pb.CommandResult_TelemetryExportResponse{TelemetryExportResponse: response}}
	}
	if req == nil {
		return ErrorResult(cmdID, "request cannot be nil")
	}
	if exporter == nil {
		return answer(telemetryexport.Status{}, "telemetry export is not available on this agent")
	}
	switch req.GetAction() {
	case telemetryexport.ActionStatus:
		return answer(exporter.Status(), "")
	case telemetryexport.ActionApply:
		if len(req.GetJsonDocument()) > telemetryexport.MaxDocumentBytes {
			return answer(telemetryexport.Status{}, "telemetry export document is too large")
		}
		// Strict: a document with a field this agent does not know is refused whole. A newer API's field may
		// narrow what is sent (an exclusion list), and an agent that ignored it would send what it forbids
		// (docs/specs/telemetry-export.md, criterion 20).
		doc, err := decodeDocument(req.GetJsonDocument())
		if err != nil {
			return answer(telemetryexport.Status{}, "telemetry export document is not one this agent understands; update the agent")
		}
		// The name labels everything the agent exports (D16): one that is not the form of agents.name refuses the
		// apply, and the exporter keeps the document and the name it had (criterion 42).
		if err := telemetryexport.ValidateAgentName(req.GetAgentName()); err != nil {
			return answer(telemetryexport.Status{}, "telemetry export apply refused: "+err.Error())
		}
		status, err := exporter.Apply(doc, req.GetAgentName())
		if err != nil {
			// A validation error names a field and a bound, never a value of the document.
			return answer(telemetryexport.Status{}, "telemetry export document refused: "+err.Error())
		}
		return answer(status, "")
	default:
		return answer(telemetryexport.Status{}, "unsupported telemetry export action")
	}
}

// decodeDocument reads a document strictly: one JSON object with no field this build does not know. The
// strictness is the compatibility rule of the wire: a field added later may narrow what a destination is sent (an
// exclusion list), so an agent that does not know it refuses the document instead of ignoring the field
// (docs/specs/telemetry-export.md, criterion 20). The error never repeats the document.
func decodeDocument(encoded string) (telemetryexport.Document, error) {
	var doc telemetryexport.Document
	dec := json.NewDecoder(strings.NewReader(encoded))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return telemetryexport.Document{}, errors.New("telemetry export document does not decode")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return telemetryexport.Document{}, errors.New("telemetry export document holds more than one value")
	}
	return doc, nil
}
