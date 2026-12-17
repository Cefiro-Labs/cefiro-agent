package export

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/proto"
)

// request is one encoded batch: its body and the headers the kind sets.
type request struct {
	body    []byte
	headers map[string]string
}

// encode is the body of a batch in the destination's kind and format (criteria 27 to 30), compressed as the
// destination says (criterion 31).
func encode(d telemetryexport.Destination, batch []item) (request, error) {
	var req request
	var err error
	switch d.Kind {
	case telemetryexport.KindRemoteWrite:
		return remoteWrite(batch)
	case telemetryexport.KindOTLP:
		if d.Signal == telemetryexport.SignalMetrics {
			req, err = otlpMetrics(batch)
		} else {
			req, err = otlpLogs(batch)
		}
	case telemetryexport.KindLoki:
		req, err = lokiPush(batch, d.Format.LogLine == telemetryexport.LogLineJSON)
	default:
		req, err = httpJSON(batch, d.Format.Payload == telemetryexport.PayloadArray)
	}
	if err != nil {
		return request{}, err
	}
	if d.Format.Compression == telemetryexport.CompressionGzip {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		if _, err := zw.Write(req.body); err != nil {
			return request{}, err
		}
		if err := zw.Close(); err != nil {
			return request{}, err
		}
		req.body = buf.Bytes()
		req.headers["Content-Encoding"] = "gzip"
	}
	return req, nil
}

// remoteWrite is a snappy-compressed prometheus.WriteRequest (remote write 1.0). The agent's own ScrapedMetrics
// has that message's wire shape: series in field 1, each with labels (name, value) in field 1 and samples (double
// value, int64 millisecond timestamp) in field 2, so it is marshalled as one.
func remoteWrite(batch []item) (request, error) {
	out := &pb.ScrapedMetrics{Timeseries: make([]*pb.TimeSeries, 0, len(batch))}
	for _, it := range batch {
		ts := &pb.TimeSeries{Labels: make([]*pb.Label, 0, len(it.labels)), Samples: make([]*pb.Sample, 0, len(it.samples))}
		for _, l := range it.labels {
			ts.Labels = append(ts.Labels, &pb.Label{Name: l.name, Value: l.value})
		}
		for _, s := range it.samples {
			ts.Samples = append(ts.Samples, &pb.Sample{Value: s.value, Timestamp: s.timestamp})
		}
		out.Timeseries = append(out.Timeseries, ts)
	}
	raw, err := proto.Marshal(out)
	if err != nil {
		return request{}, err
	}
	return request{body: snappy.Encode(nil, raw), headers: map[string]string{"Content-Type": "application/x-protobuf",
		"Content-Encoding": "snappy", "X-Prometheus-Remote-Write-Version": "0.1.0"}}, nil
}

// The OTLP/HTTP JSON encoding (opentelemetry-proto's JSON mapping: lowerCamelCase names, 64-bit integers as
// strings).
type (
	otlpValue struct {
		StringValue string `json:"stringValue"`
	}
	otlpAttribute struct {
		Key   string    `json:"key"`
		Value otlpValue `json:"value"`
	}
	otlpScope struct {
		Name string `json:"name"`
	}
	otlpResource struct {
		Attributes []otlpAttribute `json:"attributes"`
	}
	otlpPoint struct {
		Attributes   []otlpAttribute `json:"attributes"`
		TimeUnixNano string          `json:"timeUnixNano"`
		AsDouble     float64         `json:"asDouble"`
	}
	otlpGauge struct {
		DataPoints []otlpPoint `json:"dataPoints"`
	}
	otlpMetric struct {
		Name  string    `json:"name"`
		Gauge otlpGauge `json:"gauge"`
	}
	otlpScopeMetrics struct {
		Scope   otlpScope    `json:"scope"`
		Metrics []otlpMetric `json:"metrics"`
	}
	otlpResourceMetrics struct {
		Resource     otlpResource       `json:"resource"`
		ScopeMetrics []otlpScopeMetrics `json:"scopeMetrics"`
	}
	otlpRecord struct {
		TimeUnixNano         string          `json:"timeUnixNano"`
		ObservedTimeUnixNano string          `json:"observedTimeUnixNano"`
		Body                 otlpValue       `json:"body"`
		Attributes           []otlpAttribute `json:"attributes"`
	}
	otlpScopeLogs struct {
		Scope      otlpScope    `json:"scope"`
		LogRecords []otlpRecord `json:"logRecords"`
	}
	otlpResourceLogs struct {
		Resource  otlpResource    `json:"resource"`
		ScopeLogs []otlpScopeLogs `json:"scopeLogs"`
	}
)

// otlpScopeName names the producer in every OTLP request.
const otlpScopeName = "cefiro-storage-agent"

func otlpAttributes(labels []label, skip string) []otlpAttribute {
	out := make([]otlpAttribute, 0, len(labels))
	for _, l := range labels {
		if l.name != skip {
			out = append(out, otlpAttribute{Key: l.name, Value: otlpValue{StringValue: l.value}})
		}
	}
	return out
}

func jsonRequest(v any, contentType string) (request, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return request{}, err
	}
	return request{body: body, headers: map[string]string{"Content-Type": contentType}}, nil
}

// otlpMetrics is an ExportMetricsServiceRequest: one gauge per series, its labels as the data points' attributes
// and the timestamps in nanoseconds (criterion 28). The pipeline carries float samples with no type, so a counter
// arrives as a gauge of its cumulative value. A sample that is not a finite number (a staleness marker) has no
// JSON form and is left out.
func otlpMetrics(batch []item) (request, error) {
	metrics := make([]otlpMetric, 0, len(batch))
	for _, it := range batch {
		attributes := otlpAttributes(it.labels, telemetryexport.NameLabel)
		points := make([]otlpPoint, 0, len(it.samples))
		for _, s := range it.samples {
			points = append(points, otlpPoint{Attributes: attributes, TimeUnixNano: strconv.FormatInt(s.timestamp*int64(time.Millisecond), 10), AsDouble: s.value})
		}
		if len(points) > 0 {
			metrics = append(metrics, otlpMetric{Name: it.label(telemetryexport.NameLabel), Gauge: otlpGauge{DataPoints: points}})
		}
	}
	return jsonRequest(map[string]any{"resourceMetrics": []otlpResourceMetrics{{Resource: otlpResource{Attributes: []otlpAttribute{}},
		ScopeMetrics: []otlpScopeMetrics{{Scope: otlpScope{Name: otlpScopeName}, Metrics: metrics}}}}}, "application/json")
}

// otlpLogs is an ExportLogsServiceRequest: one record per entry, the line as its body and the labels as its
// attributes (criterion 28).
func otlpLogs(batch []item) (request, error) {
	records := make([]otlpRecord, 0, len(batch))
	for _, it := range batch {
		ts := strconv.FormatInt(it.nanos, 10)
		records = append(records, otlpRecord{TimeUnixNano: ts, ObservedTimeUnixNano: ts, Body: otlpValue{StringValue: it.line}, Attributes: otlpAttributes(it.labels, "")})
	}
	return jsonRequest(map[string]any{"resourceLogs": []otlpResourceLogs{{Resource: otlpResource{Attributes: []otlpAttribute{}},
		ScopeLogs: []otlpScopeLogs{{Scope: otlpScope{Name: otlpScopeName}, LogRecords: records}}}}}, "application/json")
}

type lokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

// lokiPush is Loki's push body: one stream per distinct label set, its values in timestamp order as nanosecond
// strings; the line is the raw text or, with the json line format, an object that keeps the namespace, pod and container the entry came
// from whatever the label rules did to the stream labels (criterion 29).
func lokiPush(batch []item, asJSON bool) (request, error) {
	streams := map[string]*lokiStream{}
	var order []string
	sorted := make([]item, len(batch))
	copy(sorted, batch)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].nanos < sorted[j].nanos })
	for _, it := range sorted {
		var key strings.Builder
		for _, l := range it.labels {
			key.WriteString(l.name)
			key.WriteByte(0)
			key.WriteString(l.value)
			key.WriteByte(0)
		}
		s, ok := streams[key.String()]
		if !ok {
			s = &lokiStream{Stream: make(map[string]string, len(it.labels))}
			for _, l := range it.labels {
				s.Stream[l.name] = l.value
			}
			streams[key.String()] = s
			order = append(order, key.String())
		}
		line := it.line
		if asJSON {
			encoded, err := json.Marshal(map[string]string{"line": it.line, telemetryexport.LabelNamespace: it.source.namespace,
				telemetryexport.LabelPod: it.source.pod, telemetryexport.LabelContainer: it.source.container})
			if err != nil {
				return request{}, err
			}
			line = string(encoded)
		}
		s.Values = append(s.Values, [2]string{strconv.FormatInt(it.nanos, 10), line})
	}
	out := make([]*lokiStream, 0, len(order))
	for _, key := range order {
		out = append(out, streams[key])
	}
	return jsonRequest(map[string]any{"streams": out}, "application/json")
}

// httpJSON is one object per entry with timestamp (RFC 3339 with nanoseconds), message and the labels, as
// newline-delimited JSON or one array (criterion 30). A label named timestamp or message gives way to the entry's.
func httpJSON(batch []item, asArray bool) (request, error) {
	records := make([]map[string]string, 0, len(batch))
	for _, it := range batch {
		record := make(map[string]string, len(it.labels)+2)
		for _, l := range it.labels {
			record[l.name] = l.value
		}
		record["timestamp"] = time.Unix(0, it.nanos).UTC().Format(time.RFC3339Nano)
		record["message"] = it.line
		records = append(records, record)
	}
	if asArray {
		return jsonRequest(records, "application/json")
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, record := range records {
		if err := enc.Encode(record); err != nil {
			return request{}, err
		}
	}
	return request{body: buf.Bytes(), headers: map[string]string{"Content-Type": "application/x-ndjson"}}, nil
}
