package export

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"

	"github.com/klauspost/compress/snappy"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/prompb"
	"github.com/stretchr/testify/require"
)

// received is one request a fake destination got.
type received struct {
	header http.Header
	body   []byte
}

// backend is a fake destination: it records what it gets and answers what respond says.
type backend struct {
	*httptest.Server
	mu       sync.Mutex
	requests []received
	respond  func(n int, w http.ResponseWriter)
}

func newBackend(t *testing.T, respond func(n int, w http.ResponseWriter)) *backend {
	t.Helper()
	b := &backend{respond: respond}
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		b.mu.Lock()
		b.requests = append(b.requests, received{header: r.Header.Clone(), body: body})
		n := len(b.requests)
		b.mu.Unlock()
		if b.respond != nil {
			b.respond(n, w)
		}
	}))
	t.Cleanup(b.Close)
	return b
}

func (b *backend) got() []received {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]received(nil), b.requests...)
}

func (b *backend) waitFor(t *testing.T, n int) []received {
	t.Helper()
	require.Eventually(t, func() bool { return len(b.got()) >= n }, 5*time.Second, 5*time.Millisecond, "the destination got %d requests, want %d", len(b.got()), n)
	return b.got()
}

// testExporter is an exporter that may dial the loopback test servers, flushes every 10 ms and retries fast.
func testExporter(t *testing.T, logs io.Writer) *Exporter {
	t.Helper()
	if logs == nil {
		logs = io.Discard
	}
	e := New(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	e.control = nil
	e.flushEvery = 10 * time.Millisecond
	e.backoffStart = 5 * time.Millisecond
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		e.Stop(ctx)
	})
	return e
}

// testClock is a clock that moves only when the test says so. An exporter that reads it (e.now) ages a batch by
// what the test decides, not by how long the machine took: a request's deadline and the moment a batch is too old
// stop depending on the load.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newTestClock() *testClock {
	return &testClock{t: time.Date(2026, 10, 21, 7, 28, 0, 0, time.UTC)}
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func destination(id, kind, signal, endpoint string, change func(*telemetryexport.Destination)) telemetryexport.Destination {
	d := telemetryexport.Destination{ID: id, Name: id, Kind: kind, Signal: signal, Enabled: true, Endpoint: endpoint}
	d.Normalize()
	// The loopback endpoint of a test server passes Apply only through this back door: the document's own
	// validation refuses it, as criterion 33 wants.
	if change != nil {
		change(&d)
	}
	return d
}

// apply applies destinations whose endpoints are loopback test servers: the workers are started as Apply starts
// them, without the document validation that refuses loopback.
func apply(t *testing.T, e *Exporter, destinations ...telemetryexport.Destination) {
	t.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, w := range e.workers {
		w.stop()
	}
	next := []*worker{}
	for _, d := range destinations {
		w := newWorker(e, d, fingerprint(d))
		go w.run()
		next = append(next, w)
	}
	e.workers, e.revision = next, telemetryexport.NewDocument(destinations).Revision()
	e.offered.Store(&offer{workers: next, agent: e.agent})
}

func series(name string, labels map[string]string, value float64, ms int64) *pb.TimeSeries {
	ts := &pb.TimeSeries{Labels: []*pb.Label{{Name: telemetryexport.NameLabel, Value: name}}, Samples: []*pb.Sample{{Value: value, Timestamp: ms}}}
	for k, v := range labels {
		ts.Labels = append(ts.Labels, &pb.Label{Name: k, Value: v})
	}
	return ts
}

func entry(ns, pod, container, line string, nanos int64) *pb.LogEntry {
	return &pb.LogEntry{Namespace: ns, Pod: pod, Container: container, Line: line, TimestampNanos: nanos}
}

func stateOf(t *testing.T, e *Exporter, id string) telemetryexport.DestinationStatus {
	t.Helper()
	for _, s := range e.Status().Destinations {
		if s.ID == id {
			return s
		}
	}
	t.Fatalf("destination %s has no state", id)
	return telemetryexport.DestinationStatus{}
}

func dropped(reason string) float64 {
	return testutil.ToFloat64(metrics.DropCounter(metrics.DropExport, reason))
}

func gunzip(t *testing.T, body []byte) []byte {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(body))
	require.NoError(t, err)
	out, err := io.ReadAll(zr)
	require.NoError(t, err)
	return out
}

// TestSeriesFilterSelectsByNameAndJob: a series reaches a metrics destination only when its name matches an include
// glob (or none is set), no exclude glob, and its job is one of the jobs (docs/specs/telemetry-export.md,
// criterion 23).
func TestSeriesFilterSelectsByNameAndJob(t *testing.T) {
	for _, tc := range []struct {
		name   string
		filter telemetryexport.MetricFilter
		metric string
		job    string
		want   bool
	}{
		{"no filter takes everything", telemetryexport.MetricFilter{}, "ceph_osd_up", "ceph-mgr", true},
		{"include glob", telemetryexport.MetricFilter{Include: []string{"ceph_*"}}, "ceph_osd_up", "ceph-mgr", true},
		{"include miss", telemetryexport.MetricFilter{Include: []string{"ceph_*"}}, "kubelet_volume_stats_used_bytes", "kubelet-volume-stats", false},
		{"one of several includes", telemetryexport.MetricFilter{Include: []string{"ceph_*", "kubelet_volume_*"}}, "kubelet_volume_stats_used_bytes", "x", true},
		{"exclude wins over include", telemetryexport.MetricFilter{Include: []string{"ceph_*"}, Exclude: []string{"ceph_osd_*"}}, "ceph_osd_up", "ceph-mgr", false},
		{"exclude alone", telemetryexport.MetricFilter{Exclude: []string{"*_bucket"}}, "ceph_osd_op_latency_bucket", "ceph-mgr", false},
		{"exclude miss", telemetryexport.MetricFilter{Exclude: []string{"*_bucket"}}, "ceph_osd_up", "ceph-mgr", true},
		{"job match", telemetryexport.MetricFilter{Jobs: []string{"ceph-mgr", "rook-ceph-exporter"}}, "ceph_osd_up", "rook-ceph-exporter", true},
		{"job miss", telemetryexport.MetricFilter{Jobs: []string{"ceph-mgr"}}, "ceph_osd_up", "agent-self", false},
		{"a job is exact, not a glob", telemetryexport.MetricFilter{Jobs: []string{"ceph-*"}}, "ceph_osd_up", "ceph-mgr", false},
		{"excluded job", telemetryexport.MetricFilter{ExcludeJobs: []string{"agent-self", "kubelet-volume-stats"}}, "cefiro_storage_agent_errors_total", "agent-self", false},
		{"excluded job miss", telemetryexport.MetricFilter{ExcludeJobs: []string{"agent-self"}}, "ceph_osd_up", "ceph-mgr", true},
		{"an excluded job wins over an included one", telemetryexport.MetricFilter{Jobs: []string{"ceph-mgr"}, ExcludeJobs: []string{"ceph-mgr"}}, "ceph_osd_up", "ceph-mgr", false},
		{"an excluded job is exact, not a glob", telemetryexport.MetricFilter{ExcludeJobs: []string{"ceph-*"}}, "ceph_osd_up", "ceph-mgr", true},
		{"job and name", telemetryexport.MetricFilter{Include: []string{"ceph_*"}, Jobs: []string{"ceph-mgr"}}, "ceph_osd_up", "ceph-mgr", true},
	} {
		d := destination("m", telemetryexport.KindRemoteWrite, telemetryexport.SignalMetrics, "https://m.example.com/push", func(d *telemetryexport.Destination) { d.Metrics = tc.filter })
		_, got := seriesItem(d, "", series(tc.metric, map[string]string{"job": tc.job}, 1, 1))
		require.Equal(t, tc.want, got, tc.name)
		// The filter runs on the source: the agent's label never changes what it selects (D16, criterion 41).
		_, named := seriesItem(d, "ceph-mgr", series(tc.metric, map[string]string{"job": tc.job}, 1, 1))
		require.Equal(t, tc.want, named, tc.name+", with the agent named")
	}
	d := destination("m", telemetryexport.KindRemoteWrite, telemetryexport.SignalMetrics, "https://m.example.com/push", nil)
	_, ok := seriesItem(d, "", &pb.TimeSeries{Labels: []*pb.Label{{Name: "job", Value: "x"}}, Samples: []*pb.Sample{{Value: 1}}})
	require.False(t, ok, "a series without a name is not exported")
	_, ok = seriesItem(d, "", &pb.TimeSeries{Labels: []*pb.Label{{Name: telemetryexport.NameLabel, Value: "up"}}})
	require.False(t, ok, "a series without a sample is not exported")
}

// TestEntryFilterSelectsBySourceAndText: an entry reaches a logs destination only when its namespace, pod and
// container each match their list and its line contains a required substring and no excluded one (criterion 24).
func TestEntryFilterSelectsBySourceAndText(t *testing.T) {
	e := entry("rook-ceph", "rook-ceph-osd-3-7d9f", "osd", "2026-11-12 osd.3 slow request 31s", 1)
	for _, tc := range []struct {
		name   string
		filter telemetryexport.LogFilter
		want   bool
	}{
		{"no filter", telemetryexport.LogFilter{}, true},
		{"namespace", telemetryexport.LogFilter{Namespaces: []string{"rook-ceph"}}, true},
		{"another namespace", telemetryexport.LogFilter{Namespaces: []string{"rook-ceph-external"}}, false},
		{"namespace glob", telemetryexport.LogFilter{Namespaces: []string{"rook-*"}}, true},
		{"pod glob", telemetryexport.LogFilter{Pods: []string{"rook-ceph-osd-*"}}, true},
		{"pod miss", telemetryexport.LogFilter{Pods: []string{"rook-ceph-mon-*"}}, false},
		{"container", telemetryexport.LogFilter{Containers: []string{"osd"}}, true},
		{"container miss", telemetryexport.LogFilter{Containers: []string{"log-collector"}}, false},
		{"every list must match", telemetryexport.LogFilter{Namespaces: []string{"rook-ceph"}, Pods: []string{"rook-ceph-mon-*"}}, false},
		{"excluded namespace", telemetryexport.LogFilter{ExcludeNamespaces: []string{"rook-*"}}, false},
		{"excluded namespace miss", telemetryexport.LogFilter{ExcludeNamespaces: []string{"kube-system"}}, true},
		{"excluded pod glob", telemetryexport.LogFilter{ExcludePods: []string{"rook-ceph-osd-*"}}, false},
		{"excluded pod miss", telemetryexport.LogFilter{ExcludePods: []string{"rook-ceph-mon-*"}}, true},
		{"excluded container", telemetryexport.LogFilter{ExcludeContainers: []string{"log-collector", "osd"}}, false},
		{"excluded container miss", telemetryexport.LogFilter{ExcludeContainers: []string{"log-collector"}}, true},
		{"an excluded pod wins over an included one", telemetryexport.LogFilter{Pods: []string{"rook-ceph-osd-*"}, ExcludePods: []string{"*-7d9f"}}, false},
		{"contains", telemetryexport.LogFilter{Contains: []string{"slow request"}}, true},
		{"contains one of", telemetryexport.LogFilter{Contains: []string{"ERR", "slow request"}}, true},
		{"contains none", telemetryexport.LogFilter{Contains: []string{"ERR", "WRN"}}, false},
		{"contains is case sensitive", telemetryexport.LogFilter{Contains: []string{"SLOW"}}, false},
		{"excludes", telemetryexport.LogFilter{Excludes: []string{"slow request"}}, false},
		{"excludes miss", telemetryexport.LogFilter{Excludes: []string{"heartbeat"}}, true},
		{"excluded wins over contained", telemetryexport.LogFilter{Contains: []string{"osd.3"}, Excludes: []string{"slow"}}, false},
	} {
		d := destination("l", telemetryexport.KindLoki, telemetryexport.SignalLogs, "https://l.example.com/push", func(d *telemetryexport.Destination) { d.Logs = tc.filter })
		_, got := entryItem(d, "", e)
		require.Equal(t, tc.want, got, tc.name)
		// The filter runs on the source: the agent's label never changes what it selects (D16, criterion 41).
		_, named := entryItem(d, "rook-ceph", e)
		require.Equal(t, tc.want, named, tc.name+", with the agent named")
	}
}

// TestLabelsAreDroppedRenamedThenAdded: the order is drop, rename, add; __name__ is never touched (criterion 25).
func TestLabelsAreDroppedRenamedThenAdded(t *testing.T) {
	in := []label{{telemetryexport.NameLabel, "ceph_osd_up"}, {"instance", "10.0.0.5:9283"}, {"ceph_daemon", "osd.3"}, {"job", "ceph-mgr"}, {"cluster", "from-scrape"}}
	got := transform(in, telemetryexport.Labels{
		Drop:   []string{"instance", telemetryexport.NameLabel},
		Rename: map[string]string{"ceph_daemon": "daemon", "instance": "host", telemetryexport.NameLabel: "metric", "job": telemetryexport.NameLabel},
		Add:    map[string]string{"cluster": "prod-eu", "env": "prod", telemetryexport.NameLabel: "renamed"},
	})
	require.Equal(t, []label{{telemetryexport.NameLabel, "ceph_osd_up"}, {"cluster", "prod-eu"}, {"daemon", "osd.3"}, {"env", "prod"}, {"job", "ceph-mgr"}}, got,
		"instance is dropped before it could be renamed; ceph_daemon keeps its value as daemon; the added cluster replaces the scraped one; __name__ stays")

	// A rename onto an existing name replaces it; an add onto a renamed name replaces that.
	for _, in := range [][]label{{{"a", "1"}, {"b", "2"}}, {{"b", "2"}, {"a", "1"}}} {
		got = transform(in, telemetryexport.Labels{Rename: map[string]string{"a": "b"}, Add: map[string]string{}})
		require.Equal(t, []label{{"b", "1"}}, got, "the renamed label wins over the existing one in either input order")
	}
	require.Equal(t, []label{{"a", "1"}}, transform([]label{{"a", "1"}}, telemetryexport.Labels{}))

	logs := destination("l", telemetryexport.KindLoki, telemetryexport.SignalLogs, "https://l.example.com/push", func(d *telemetryexport.Destination) {
		d.Labels = telemetryexport.Labels{Drop: []string{"container"}, Rename: map[string]string{"namespace": "k8s_namespace"}, Add: map[string]string{"cluster": "prod-eu"}}
	})
	it, ok := entryItem(logs, "", entry("rook-ceph", "rook-ceph-mon-a", "mon", "line", 5))
	require.True(t, ok)
	require.Equal(t, []label{{"cluster", "prod-eu"}, {"k8s_namespace", "rook-ceph"}, {"pod", "rook-ceph-mon-a"}}, it.labels)
}

// FuzzLabelTransform: for every input the result is sorted with one label per name, carries exactly the input's
// __name__, holds every added label with its value, and holds no dropped name unless a rule put it back.
func FuzzLabelTransform(f *testing.F) {
	f.Add("ceph_osd_up", "instance", "v1", "pool", "v2", "instance", "pool", "tenant", "cluster", "prod")
	f.Add("up", "a", "1", "a", "2", "b", "a", "b", "a", "x")
	f.Add("", "__name__", "x", "y", "z", "__name__", "y", "__name__", "__name__", "w")
	f.Fuzz(func(t *testing.T, metric, n1, v1, n2, v2, drop, from, to, add, addValue string) {
		in := []label{{telemetryexport.NameLabel, metric}, {n1, v1}, {n2, v2}}
		rules := telemetryexport.Labels{Drop: []string{drop}, Rename: map[string]string{from: to}, Add: map[string]string{add: addValue}}
		out := transform(in, rules)
		seen := map[string]string{}
		for i, l := range out {
			if i > 0 {
				require.Less(t, out[i-1].name, l.name, "sorted, one label per name")
			}
			seen[l.name] = l.value
		}
		// The first __name__ of the input wins nothing special: the last one does, as for any repeated name.
		wantName := metric
		for _, l := range in {
			if l.name == telemetryexport.NameLabel {
				wantName = l.value
			}
		}
		require.Equal(t, wantName, seen[telemetryexport.NameLabel], "__name__ is never dropped, renamed or added")
		if add != telemetryexport.NameLabel {
			require.Equal(t, addValue, seen[add], "an added label is present with its value")
		}
		if _, present := seen[drop]; present && drop != telemetryexport.NameLabel {
			require.True(t, drop == add || (to == drop && from != drop), "a dropped label is absent unless a rule put the name back")
		}
		require.LessOrEqual(t, len(out), len(in)+1)
	})
}

// TestRemoteWriteIsASnappyWriteRequest: the body decodes as a prometheus.WriteRequest with the labels of each
// series sorted and its samples in milliseconds, under remote write's headers (criterion 27).
func TestRemoteWriteIsASnappyWriteRequest(t *testing.T) {
	d := destination("m", telemetryexport.KindRemoteWrite, telemetryexport.SignalMetrics, "https://m.example.com/push", func(d *telemetryexport.Destination) {
		d.Labels.Add = map[string]string{"cluster": "prod-eu"}
	})
	a, _ := seriesItem(d, "", series("ceph_osd_up", map[string]string{"job": "ceph-mgr", "ceph_daemon": "osd.3"}, 1, 1731400000123))
	b, _ := seriesItem(d, "", &pb.TimeSeries{Labels: []*pb.Label{{Name: "pool", Value: "rbd"}, {Name: telemetryexport.NameLabel, Value: "ceph_pool_bytes_used"}},
		Samples: []*pb.Sample{{Value: 4096, Timestamp: 1731400000000}, {Value: 8192.5, Timestamp: 1731400015000}}})
	req, err := encode(d, []item{a, b})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"Content-Type": "application/x-protobuf", "Content-Encoding": "snappy", "X-Prometheus-Remote-Write-Version": "0.1.0"}, req.headers)

	raw, err := snappy.Decode(nil, req.body)
	require.NoError(t, err)
	var got prompb.WriteRequest
	require.NoError(t, got.Unmarshal(raw))
	require.Len(t, got.Timeseries, 2)
	require.Equal(t, []prompb.Label{{Name: "__name__", Value: "ceph_osd_up"}, {Name: "ceph_daemon", Value: "osd.3"}, {Name: "cluster", Value: "prod-eu"}, {Name: "job", Value: "ceph-mgr"}},
		got.Timeseries[0].Labels)
	require.Equal(t, []prompb.Sample{{Value: 1, Timestamp: 1731400000123}}, got.Timeseries[0].Samples)
	require.Equal(t, []prompb.Label{{Name: "__name__", Value: "ceph_pool_bytes_used"}, {Name: "cluster", Value: "prod-eu"}, {Name: "pool", Value: "rbd"}}, got.Timeseries[1].Labels)
	require.Equal(t, []prompb.Sample{{Value: 4096, Timestamp: 1731400000000}, {Value: 8192.5, Timestamp: 1731400015000}}, got.Timeseries[1].Samples)
}

// TestOTLPIsTheJSONEncoding: metrics are one gauge per series with the labels as data point attributes and
// nanosecond timestamps; logs one record per entry with the line as the body (criterion 28).
func TestOTLPIsTheJSONEncoding(t *testing.T) {
	m := destination("m", telemetryexport.KindOTLP, telemetryexport.SignalMetrics, "https://otel.example.com/v1/metrics", func(d *telemetryexport.Destination) {
		d.Format.Compression = telemetryexport.CompressionNone
	})
	it, _ := seriesItem(m, "", series("ceph_osd_up", map[string]string{"ceph_daemon": "osd.3"}, 1, 1731400000123))
	stale, _ := seriesItem(m, "", &pb.TimeSeries{Labels: []*pb.Label{{Name: telemetryexport.NameLabel, Value: "gone"}}, Samples: []*pb.Sample{{Value: nan()}}})
	req, err := encode(m, []item{it, stale})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"Content-Type": "application/json"}, req.headers)
	require.JSONEq(t, `{"resourceMetrics":[{"resource":{"attributes":[]},"scopeMetrics":[{"scope":{"name":"cefiro-storage-agent"},"metrics":[
	 {"name":"ceph_osd_up","gauge":{"dataPoints":[{"attributes":[{"key":"ceph_daemon","value":{"stringValue":"osd.3"}}],
	  "timeUnixNano":"1731400000123000000","asDouble":1}]}}]}]}]}`, string(req.body), "a sample with no JSON form is left out")

	l := destination("l", telemetryexport.KindOTLP, telemetryexport.SignalLogs, "https://otel.example.com/v1/logs", nil)
	logItem, _ := entryItem(l, "", entry("rook-ceph", "rook-ceph-mon-a", "mon", `mon.a "quoted" line`, 1731400000123456789))
	req, err = encode(l, []item{logItem})
	require.NoError(t, err)
	require.Equal(t, "gzip", req.headers["Content-Encoding"], "OTLP is compressed by default")
	require.JSONEq(t, `{"resourceLogs":[{"resource":{"attributes":[]},"scopeLogs":[{"scope":{"name":"cefiro-storage-agent"},"logRecords":[
	 {"timeUnixNano":"1731400000123456789","observedTimeUnixNano":"1731400000123456789","body":{"stringValue":"mon.a \"quoted\" line"},
	  "attributes":[{"key":"container","value":{"stringValue":"mon"}},{"key":"namespace","value":{"stringValue":"rook-ceph"}},{"key":"pod","value":{"stringValue":"rook-ceph-mon-a"}}]}]}]}]}`,
		string(gunzip(t, req.body)))
}

func nan() float64 {
	zero := 0.0
	return zero / zero
}

// TestLokiGroupsEntriesIntoStreams: one stream per distinct label set, its values in timestamp order as nanosecond
// strings; the line raw, or an object with the json line format (criterion 29).
func TestLokiGroupsEntriesIntoStreams(t *testing.T) {
	d := destination("l", telemetryexport.KindLoki, telemetryexport.SignalLogs, "https://l.example.com/loki/api/v1/push", func(d *telemetryexport.Destination) {
		d.Format.Compression = telemetryexport.CompressionNone
		d.Labels = telemetryexport.Labels{Drop: []string{"pod"}, Add: map[string]string{"cluster": "prod-eu"}}
	})
	var batch []item
	for _, e := range []*pb.LogEntry{
		entry("rook-ceph", "rook-ceph-mon-a", "mon", "third", 300),
		entry("rook-ceph", "rook-ceph-osd-1", "osd", "osd line", 150),
		entry("rook-ceph", "rook-ceph-mon-b", "mon", "first", 100),
		entry("rook-ceph", "rook-ceph-mon-a", "mon", "second", 200),
	} {
		it, ok := entryItem(d, "", e)
		require.True(t, ok)
		batch = append(batch, it)
	}
	req, err := encode(d, batch)
	require.NoError(t, err)
	require.JSONEq(t, `{"streams":[
	 {"stream":{"cluster":"prod-eu","container":"mon","namespace":"rook-ceph"},"values":[["100","first"],["200","second"],["300","third"]]},
	 {"stream":{"cluster":"prod-eu","container":"osd","namespace":"rook-ceph"},"values":[["150","osd line"]]}]}`, string(req.body))

	d.Format.LogLine = telemetryexport.LogLineJSON
	d.Labels = telemetryexport.Labels{}
	it, _ := entryItem(d, "", entry("rook-ceph", "rook-ceph-mon-a", "mon", "hello", 7))
	req, err = encode(d, []item{it})
	require.NoError(t, err)
	var body struct {
		Streams []struct {
			Values [][2]string `json:"values"`
		} `json:"streams"`
	}
	require.NoError(t, json.Unmarshal(req.body, &body))
	require.Equal(t, "7", body.Streams[0].Values[0][0])
	require.JSONEq(t, `{"line":"hello","namespace":"rook-ceph","pod":"rook-ceph-mon-a","container":"mon"}`, body.Streams[0].Values[0][1])
}

// TestLokiJSONBodyKeepsTheOriginalSource: the label rules shape the stream labels only; the json line still carries
// the namespace, pod and container the entry came from (criterion 29).
func TestLokiJSONBodyKeepsTheOriginalSource(t *testing.T) {
	d := destination("l", telemetryexport.KindLoki, telemetryexport.SignalLogs, "https://l.example.com/loki/api/v1/push", func(d *telemetryexport.Destination) {
		d.Format.Compression = telemetryexport.CompressionNone
		d.Format.LogLine = telemetryexport.LogLineJSON
		d.Labels = telemetryexport.Labels{Drop: []string{"container"}, Rename: map[string]string{"pod": "pod_name"}, Add: map[string]string{"env": "lab"}}
	})
	it, ok := entryItem(d, "", entry("rook-ceph", "rook-ceph-mgr-a", "mgr", "hello", 7))
	require.True(t, ok)
	req, err := encode(d, []item{it})
	require.NoError(t, err)
	require.JSONEq(t, `{"streams":[{"stream":{"env":"lab","namespace":"rook-ceph","pod_name":"rook-ceph-mgr-a"},"values":[["7","{\"container\":\"mgr\",\"line\":\"hello\",\"namespace\":\"rook-ceph\",\"pod\":\"rook-ceph-mgr-a\"}"]]}]}`, string(req.body))
}

// TestEntryItemSizeCountsTheKeptSource: only a loki destination with the json line format keeps the source strings
// and has them charged against the queue's byte bound, even when its labels drop them; every other destination
// keeps none and is charged for its labels alone.
func TestEntryItemSizeCountsTheKeptSource(t *testing.T) {
	const url = "https://l.example.com/loki/api/v1/push"
	e := entry("rook-ceph", "rook-ceph-mgr-a", "mgr", "hello", 7)
	dropAll := telemetryexport.Labels{Drop: []string{"namespace", "pod", "container"}}

	jsonLoki := destination("l", telemetryexport.KindLoki, telemetryexport.SignalLogs, url, func(d *telemetryexport.Destination) {
		d.Format.LogLine = telemetryexport.LogLineJSON
		d.Labels = dropAll
	})
	it, ok := entryItem(jsonLoki, "", e)
	require.True(t, ok)
	require.Equal(t, logSource{"rook-ceph", "rook-ceph-mgr-a", "mgr"}, it.source)
	require.Equal(t, 16+len("hello")+labelBytes(it.labels)+len("rook-ceph")+len("rook-ceph-mgr-a")+len("mgr"), it.size)

	rawLoki := destination("l", telemetryexport.KindLoki, telemetryexport.SignalLogs, url, func(d *telemetryexport.Destination) {
		d.Format.LogLine = telemetryexport.LogLineRaw
	})
	otlp := destination("o", telemetryexport.KindOTLP, telemetryexport.SignalLogs, "https://o.example.com/v1/logs", nil)
	ndjson := destination("h", telemetryexport.KindHTTPJSON, telemetryexport.SignalLogs, "https://siem.example.com/ingest", nil)
	for name, d := range map[string]telemetryexport.Destination{"raw loki": rawLoki, "otlp_http": otlp, "http_json": ndjson} {
		it, ok := entryItem(d, "", e)
		require.True(t, ok, name)
		require.Equal(t, logSource{}, it.source, name)
		require.Equal(t, 16+len("hello")+labelBytes(it.labels), it.size, name)
	}
}

// TestHTTPJSONIsOneObjectPerEntry: timestamp, message and the labels, as NDJSON or as one array (criterion 30).
func TestHTTPJSONIsOneObjectPerEntry(t *testing.T) {
	d := destination("h", telemetryexport.KindHTTPJSON, telemetryexport.SignalLogs, "https://siem.example.com/ingest", func(d *telemetryexport.Destination) {
		d.Labels.Add = map[string]string{"cluster": "prod-eu"}
	})
	one, _ := entryItem(d, "", entry("rook-ceph", "rook-ceph-mon-a", "mon", "first", 1731400000123456789))
	two, _ := entryItem(d, "", entry("rook-ceph", "rook-ceph-osd-1", "osd", "second", 1731400001000000000))
	req, err := encode(d, []item{one, two})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"Content-Type": "application/x-ndjson"}, req.headers)
	lines := strings.Split(strings.TrimSuffix(string(req.body), "\n"), "\n")
	require.Len(t, lines, 2)
	require.JSONEq(t, `{"timestamp":"2024-11-12T08:26:40.123456789Z","message":"first","namespace":"rook-ceph","pod":"rook-ceph-mon-a","container":"mon","cluster":"prod-eu"}`, lines[0])
	require.JSONEq(t, `{"timestamp":"2024-11-12T08:26:41Z","message":"second","namespace":"rook-ceph","pod":"rook-ceph-osd-1","container":"osd","cluster":"prod-eu"}`, lines[1])

	d.Format.Payload = telemetryexport.PayloadArray
	req, err = encode(d, []item{one, two})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"Content-Type": "application/json"}, req.headers)
	var records []map[string]string
	require.NoError(t, json.Unmarshal(req.body, &records))
	require.Len(t, records, 2)
	require.Equal(t, "second", records[1]["message"])
}

// FuzzGlobMatch: a pattern without '*' matches only itself; '*' alone matches everything; a pattern built as
// prefix*suffix matches exactly the strings with that prefix and suffix that are long enough.
func FuzzGlobMatch(f *testing.F) {
	f.Add("ceph_", "_bytes", "ceph_osd_stat_bytes")
	f.Add("", "", "")
	f.Add("a", "a", "a")
	f.Add("rook-ceph-osd-", "", "rook-ceph-osd-3-7d9f")
	f.Fuzz(func(t *testing.T, prefix, suffix, s string) {
		if strings.Contains(prefix, "*") || strings.Contains(suffix, "*") {
			t.Skip()
		}
		require.True(t, match("*", s))
		require.Equal(t, prefix == s, match(prefix, s))
		want := len(s) >= len(prefix)+len(suffix) && strings.HasPrefix(s, prefix) && strings.HasSuffix(s, suffix)
		require.Equal(t, want, match(prefix+"*"+suffix, s))
		require.Equal(t, strings.Contains(s, prefix), match("*"+prefix+"*", s))
		require.True(t, matchAny(nil, s))
		require.Equal(t, want, matchAny([]string{prefix + "*" + suffix}, s))
	})
}

// TestEverySeriesAndEntryCarriesTheAgentLabel: once an apply named the agent, every kind's body carries
// cefiro_agent with its name: a remote write label, an OTLP data point and log record attribute (the resource
// stays empty), a Loki stream label (the json line keeps its four keys) and an http_json field
// (docs/specs/telemetry-export.md, D16, criterion 41).
func TestEverySeriesAndEntryCarriesTheAgentLabel(t *testing.T) {
	const agent = "prod-east"
	e := testExporter(t, nil)
	_, err := e.Apply(telemetryexport.NewDocument(nil), agent)
	require.NoError(t, err)
	rw, otlpM, otlpL, loki, lokiJSON, hj := newBackend(t, nil), newBackend(t, nil), newBackend(t, nil), newBackend(t, nil), newBackend(t, nil), newBackend(t, nil)
	apply(t, e,
		destination("rw", telemetryexport.KindRemoteWrite, telemetryexport.SignalMetrics, rw.URL, nil),
		destination("om", telemetryexport.KindOTLP, telemetryexport.SignalMetrics, otlpM.URL, nil),
		destination("ol", telemetryexport.KindOTLP, telemetryexport.SignalLogs, otlpL.URL, nil),
		destination("lk", telemetryexport.KindLoki, telemetryexport.SignalLogs, loki.URL, nil),
		destination("lj", telemetryexport.KindLoki, telemetryexport.SignalLogs, lokiJSON.URL, func(d *telemetryexport.Destination) { d.Format.LogLine = telemetryexport.LogLineJSON }),
		destination("hj", telemetryexport.KindHTTPJSON, telemetryexport.SignalLogs, hj.URL, nil))
	e.OfferMetrics([]*pb.TimeSeries{series("ceph_osd_up", map[string]string{"job": "ceph-mgr", "ceph_daemon": "osd.3"}, 1, 1731400000123)})
	e.OfferLogs([]*pb.LogEntry{entry("rook-ceph", "rook-ceph-mon-a", "mon", "hello", 7)})

	raw, err := snappy.Decode(nil, rw.waitFor(t, 1)[0].body)
	require.NoError(t, err)
	var write prompb.WriteRequest
	require.NoError(t, write.Unmarshal(raw))
	require.Contains(t, write.Timeseries[0].Labels, prompb.Label{Name: telemetryexport.AgentLabel, Value: agent})

	attribute := map[string]any{"key": telemetryexport.AgentLabel, "value": map[string]any{"stringValue": agent}}
	var metrics struct {
		ResourceMetrics []struct {
			Resource     map[string][]any `json:"resource"`
			ScopeMetrics []struct {
				Metrics []struct {
					Gauge struct {
						DataPoints []struct {
							Attributes []any `json:"attributes"`
						} `json:"dataPoints"`
					} `json:"gauge"`
				} `json:"metrics"`
			} `json:"scopeMetrics"`
		} `json:"resourceMetrics"`
	}
	require.NoError(t, json.Unmarshal(gunzip(t, otlpM.waitFor(t, 1)[0].body), &metrics))
	require.Empty(t, metrics.ResourceMetrics[0].Resource["attributes"], "the resource stays empty")
	require.Contains(t, metrics.ResourceMetrics[0].ScopeMetrics[0].Metrics[0].Gauge.DataPoints[0].Attributes, attribute)
	var logs struct {
		ResourceLogs []struct {
			Resource  map[string][]any `json:"resource"`
			ScopeLogs []struct {
				LogRecords []struct {
					Attributes []any `json:"attributes"`
				} `json:"logRecords"`
			} `json:"scopeLogs"`
		} `json:"resourceLogs"`
	}
	require.NoError(t, json.Unmarshal(gunzip(t, otlpL.waitFor(t, 1)[0].body), &logs))
	require.Empty(t, logs.ResourceLogs[0].Resource["attributes"], "the resource stays empty")
	require.Contains(t, logs.ResourceLogs[0].ScopeLogs[0].LogRecords[0].Attributes, attribute)

	for _, b := range []*backend{loki, lokiJSON} {
		var push struct {
			Streams []struct {
				Stream map[string]string `json:"stream"`
				Values [][2]string       `json:"values"`
			} `json:"streams"`
		}
		require.NoError(t, json.Unmarshal(gunzip(t, b.waitFor(t, 1)[0].body), &push))
		require.Len(t, push.Streams, 1, "one stream, as without the label")
		require.Equal(t, map[string]string{"namespace": "rook-ceph", "pod": "rook-ceph-mon-a", "container": "mon", telemetryexport.AgentLabel: agent}, push.Streams[0].Stream)
		if b == lokiJSON {
			require.JSONEq(t, `{"line":"hello","namespace":"rook-ceph","pod":"rook-ceph-mon-a","container":"mon"}`, push.Streams[0].Values[0][1], "the json line keeps its four keys")
		}
	}

	var record map[string]string
	require.NoError(t, json.Unmarshal(hj.waitFor(t, 1)[0].body, &record))
	require.Equal(t, agent, record[telemetryexport.AgentLabel])
}

// TestTheAgentLabelIsAddedBeforeTheLabelRules: cefiro_agent joins the source labels before the destination's rules,
// so drop removes it, rename moves it, add and a rename onto it replace it; it replaces a scraped label of that name,
// and with no name there is none, never an empty one (docs/specs/telemetry-export.md, D16, criterion 41).
func TestTheAgentLabelIsAddedBeforeTheLabelRules(t *testing.T) {
	const agent = "prod-east"
	labelsOf := func(t *testing.T, rules telemetryexport.Labels, agent string, extra map[string]string) []label {
		t.Helper()
		d := destination("m", telemetryexport.KindRemoteWrite, telemetryexport.SignalMetrics, "https://m.example.com/push", func(d *telemetryexport.Destination) { d.Labels = rules })
		it, ok := seriesItem(d, agent, series("ceph_osd_up", extra, 1, 1))
		require.True(t, ok)
		return it.labels
	}
	base := map[string]string{"job": "ceph-mgr", "instance": "10.244.2.151:9283"}
	none := telemetryexport.Labels{Rename: map[string]string{}, Add: map[string]string{}}

	require.Equal(t, []label{{telemetryexport.NameLabel, "ceph_osd_up"}, {telemetryexport.AgentLabel, agent}, {"instance", "10.244.2.151:9283"}, {"job", "ceph-mgr"}},
		labelsOf(t, none, agent, base), "the existing labels are untouched")
	require.NotContains(t, labelsOf(t, telemetryexport.Labels{Drop: []string{telemetryexport.AgentLabel}}, agent, base), label{telemetryexport.AgentLabel, agent}, "drop removes it")
	renamed := labelsOf(t, telemetryexport.Labels{Rename: map[string]string{telemetryexport.AgentLabel: "cluster"}}, agent, base)
	require.Contains(t, renamed, label{"cluster", agent}, "rename moves it")
	require.NotContains(t, renamed, label{telemetryexport.AgentLabel, agent})
	require.Contains(t, labelsOf(t, telemetryexport.Labels{Add: map[string]string{telemetryexport.AgentLabel: "x"}}, agent, base), label{telemetryexport.AgentLabel, "x"}, "add replaces it")
	require.Contains(t, labelsOf(t, telemetryexport.Labels{Rename: map[string]string{"instance": telemetryexport.AgentLabel}}, agent, base),
		label{telemetryexport.AgentLabel, "10.244.2.151:9283"}, "a rename onto it replaces it, as the rename order says")

	spoofed := map[string]string{"job": "ceph-mgr", telemetryexport.AgentLabel: "spoof"}
	require.Contains(t, labelsOf(t, none, agent, spoofed), label{telemetryexport.AgentLabel, agent}, "a scraped label of that name gives way to the agent's")
	require.NotContains(t, labelsOf(t, none, agent, spoofed), label{telemetryexport.AgentLabel, "spoof"})
	for _, l := range labelsOf(t, none, "", spoofed) {
		require.NotEqual(t, telemetryexport.AgentLabel, l.name, "with no name there is no label: not the scraped one, not an empty one")
	}

	logs := destination("l", telemetryexport.KindLoki, telemetryexport.SignalLogs, "https://l.example.com/push", func(d *telemetryexport.Destination) {
		d.Labels = telemetryexport.Labels{Rename: map[string]string{telemetryexport.AgentLabel: "cluster"}}
	})
	it, ok := entryItem(logs, agent, entry("rook-ceph", "rook-ceph-mon-a", "mon", "line", 5))
	require.True(t, ok)
	require.Equal(t, []label{{"cluster", agent}, {"container", "mon"}, {"namespace", "rook-ceph"}, {"pod", "rook-ceph-mon-a"}}, it.labels)
	unnamed, ok := entryItem(logs, "", entry("rook-ceph", "rook-ceph-mon-a", "mon", "line", 5))
	require.True(t, ok)
	require.Equal(t, []label{{"container", "mon"}, {"namespace", "rook-ceph"}, {"pod", "rook-ceph-mon-a"}}, unnamed.labels)
	require.Equal(t, 16+len("line")+labelBytes(it.labels), it.size, "the queue's byte bound counts the label")
}
