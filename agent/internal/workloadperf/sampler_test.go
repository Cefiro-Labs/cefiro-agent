package workloadperf

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metricbatch"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"

	"github.com/prometheus/prometheus/model/value"
	"github.com/stretchr/testify/require"
)

func fixedClock(sec int64) func() time.Time { return func() time.Time { return time.Unix(sec, 0) } }

func oneImage(name string, readOps float64) []byte {
	return rbdReportJSON([]string{"replicapool"}, rbdImage{0, name, [6]float64{10, readOps, 4096, 1024, 2e6, 1e6}})
}

func statesOf(series []*pb.TimeSeries) map[string]string {
	out := map[string]string{}
	for _, ts := range series {
		if label(ts, "__name__") == wire.MetricState && !value.IsStaleNaN(ts.GetSamples()[0].GetValue()) {
			out[label(ts, wire.LabelNamespace)+"/"+label(ts, wire.LabelSource)] = label(ts, wire.LabelState)
		}
	}
	return out
}

// docs/specs/workload-performance.md, criterion 1: one sample sends the four
// sorted RBD reports with no pool_spec, fs ls and fs perf stats, with format
// json and nothing else, and no other command: never a module enable, a config
// change or a retry, even when a module is off. Criterion 21: the RBD reports
// go to the manager, which a monitor cannot forward them to, and the
// filesystem commands to a monitor.
func TestSamplerReadsOnlyItsCommandsThroughTheMonitor(t *testing.T) {
	reader := healthyReader(oneImage("csi-vol-1", 5), []byte(subvolumeReport))
	source := &fakeSource{namespaces: []string{"rook-ceph"}, readers: map[string]*fakeReader{"rook-ceph": reader}}
	New(source, (&sink{}).send, Config{Enabled: true, Now: fixedClock(1700000000)}).SampleOnce(context.Background())
	want := []map[string]any{
		{"prefix": "rbd perf image stats", "sort_by": "write_ops", "format": "json"},
		{"prefix": "rbd perf image stats", "sort_by": "read_ops", "format": "json"},
		{"prefix": "rbd perf image stats", "sort_by": "write_bytes", "format": "json"},
		{"prefix": "rbd perf image stats", "sort_by": "read_bytes", "format": "json"},
		{"prefix": "fs ls", "format": "json"},
		{"prefix": "fs perf stats", "format": "json"},
	}
	require.Equal(t, want, reader.commands())
	require.Equal(t, []string{"mgr", "mgr", "mgr", "mgr", "mon", "mon"}, reader.routes())

	// A module that is off is reported, never enabled; the other source is still read.
	off := healthyReader(oneImage("csi-vol-1", 5), nil)
	off.errs["fs perf stats"] = cephErrno(-errnoEOPNOTSUPP)
	out := &sink{}
	source = &fakeSource{namespaces: []string{"rook-ceph"}, readers: map[string]*fakeReader{"rook-ceph": off}}
	New(source, out.send, Config{Enabled: true, Now: fixedClock(1700000000)}).SampleOnce(context.Background())
	require.Equal(t, want, off.commands(), "the same commands, and no other, when the stats module is off")
	require.Equal(t, map[string]string{"rook-ceph/rbd": wire.StateOK, "rook-ceph/cephfs": wire.StateModuleDisabled}, statesOf(out.series()))
}

// Criterion 1: a namespace without a connection is skipped and the next one is
// sampled; a namespace's sample stops at its budget, the commands not sent by
// then are not sent, and their sources are read_failed.
func TestSamplerBoundsEachNamespace(t *testing.T) {
	slow := healthyReader(nil, nil)
	slow.block = true
	ok := healthyReader(oneImage("csi-vol-1", 5), []byte(`{}`))
	source := &fakeSource{namespaces: []string{"a-no-connection", "b-slow", "c-ok"},
		readers: map[string]*fakeReader{"b-slow": slow, "c-ok": ok}}
	out := &sink{}
	s := New(source, out.send, Config{Enabled: true, Now: fixedClock(1700000000), Budget: 200 * time.Millisecond})
	require.Equal(t, 20*time.Second, New(source, out.send, Config{}).cfg.Budget, "the budget is 20 seconds by default")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start := time.Now()
	s.SampleOnce(ctx)
	require.Less(t, time.Since(start), 5*time.Second, "one namespace's budget, plus the others")
	require.Len(t, slow.commands(), 1, "the first command used the whole budget; the others were not sent")
	require.Equal(t, map[string]string{
		"b-slow/rbd": wire.StateReadFailed, "b-slow/cephfs": wire.StateReadFailed,
		"c-ok/rbd": wire.StateOK, "c-ok/cephfs": wire.StateOK,
	}, statesOf(out.series()), "the namespace without a connection ships nothing; the others are sampled")
}

// Criterion 5: a series shipped in the previous sample and not in this one is
// sent once with the stale marker at this sample's time: a latency side that
// fell under one operation per second, a consumer that left the ranked set,
// the previous state of a source, and the consumers of a source that failed.
func TestDroppedSeriesGetStaleMarkers(t *testing.T) {
	reader := healthyReader(oneImage("csi-vol-1", 5), []byte(`{}`))
	source := &fakeSource{namespaces: []string{"rook-ceph"}, readers: map[string]*fakeReader{"rook-ceph": reader}}
	out := &sink{}
	now := int64(1700000000)
	s := New(source, out.send, Config{Enabled: true, Now: func() time.Time { return time.Unix(now, 0) }})
	answer := func(images ...rbdImage) {
		for _, sort := range rbdSorts {
			reader.answers[rbdPrefix+" "+sort] = rbdReportJSON([]string{"replicapool"}, images...)
		}
	}
	sample := func() (stale []string) {
		out.reset()
		now += 30
		s.SampleOnce(context.Background())
		for _, ts := range out.series() {
			v := ts.GetSamples()[0]
			if value.IsStaleNaN(v.GetValue()) {
				require.Equal(t, now*1000, v.GetTimestamp(), "the marker is at this sample's time")
				stale = append(stale, label(ts, "__name__")+" "+label(ts, wire.LabelImage)+label(ts, wire.LabelState)+" "+label(ts, wire.LabelOp))
			}
		}
		return stale
	}
	require.Empty(t, sample(), "the first sample marks nothing")

	// csi-vol-1's reads fall under one operation per second; csi-vol-2 joins.
	answer(rbdImage{0, "csi-vol-1", [6]float64{10, 0.5, 4096, 1024, 2e6, 1e6}}, rbdImage{0, "csi-vol-2", [6]float64{10, 5, 4096, 1024, 2e6, 1e6}})
	require.Equal(t, []string{"cefiro_workload_latency_seconds csi-vol-1 read"}, sample())

	// csi-vol-1 leaves the ranked set.
	answer(rbdImage{0, "csi-vol-2", [6]float64{10, 5, 4096, 1024, 2e6, 1e6}})
	require.ElementsMatch(t, []string{
		"cefiro_workload_iops csi-vol-1 read", "cefiro_workload_iops csi-vol-1 write",
		"cefiro_workload_throughput_bytes_per_second csi-vol-1 read", "cefiro_workload_throughput_bytes_per_second csi-vol-1 write",
		"cefiro_workload_latency_seconds csi-vol-1 write",
	}, sample())

	// The RBD source fails: its consumers and its ok state are marked stale.
	reader.errs[rbdPrefix+" write_ops"] = cephErrno(-13)
	require.ElementsMatch(t, []string{
		"cefiro_workload_source_state ok ",
		"cefiro_workload_iops csi-vol-2 read", "cefiro_workload_iops csi-vol-2 write",
		"cefiro_workload_throughput_bytes_per_second csi-vol-2 read", "cefiro_workload_throughput_bytes_per_second csi-vol-2 write",
		"cefiro_workload_latency_seconds csi-vol-2 read", "cefiro_workload_latency_seconds csi-vol-2 write",
	}, sample())
	for _, ts := range out.series() {
		if !value.IsStaleNaN(ts.GetSamples()[0].GetValue()) {
			require.Equal(t, wire.MetricState, label(ts, "__name__"), "a failed source ships no consumer")
		}
	}
	require.Equal(t, map[string]string{"rook-ceph/rbd": wire.StateNotPermitted, "rook-ceph/cephfs": wire.StateOK}, statesOf(out.series()))

	// A namespace that is no longer collectable has all its series marked stale.
	source.namespaces = nil
	require.ElementsMatch(t, []string{"cefiro_workload_source_state not_permitted ", "cefiro_workload_source_state ok "}, sample())
}

// Criterion 6: the state follows the error code alone, an answer that is not
// the report is unsupported output, no filesystem skips fs perf stats, and
// nothing is retried in the sample.
func TestSourceStateClassification(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*fakeReader)
		rbd     string
		cephfs  string
		noPerfs bool
	}{
		{name: "healthy", mutate: func(*fakeReader) {}, rbd: wire.StateOK, cephfs: wire.StateOK},
		{name: "module off", mutate: func(r *fakeReader) {
			r.errs[rbdPrefix+" read_ops"] = cephErrno(-95)
			r.errs["fs perf stats"] = cephErrno(-95)
		},
			rbd: wire.StateModuleDisabled, cephfs: wire.StateModuleDisabled},
		{name: "access", mutate: func(r *fakeReader) { r.errs[rbdPrefix+" write_ops"] = cephErrno(-13); r.errs["fs ls"] = cephErrno(-1) },
			rbd: wire.StateNotPermitted, cephfs: wire.StateNotPermitted, noPerfs: true},
		{name: "other code", mutate: func(r *fakeReader) {
			r.errs[rbdPrefix+" read_bytes"] = cephErrno(-110)
			r.errs["fs perf stats"] = cephErrno(-22)
		},
			rbd: wire.StateReadFailed, cephfs: wire.StateReadFailed},
		{name: "text that names a module is not a code", mutate: func(r *fakeReader) { r.errs["fs perf stats"] = errText("Module 'stats' is not enabled") },
			rbd: wire.StateOK, cephfs: wire.StateReadFailed},
		{name: "not the report", mutate: func(r *fakeReader) {
			r.answers[rbdPrefix+" write_bytes"] = []byte(`{"stat_descriptors":["x"]}`)
			r.answers["fs perf stats"] = []byte(`<html>`)
		}, rbd: wire.StateUnsupportedOutput, cephfs: wire.StateUnsupportedOutput},
		{name: "no filesystem", mutate: func(r *fakeReader) { r.answers["fs ls"] = []byte(`[]`) },
			rbd: wire.StateOK, cephfs: wire.StateNoFilesystem, noPerfs: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := healthyReader(oneImage("csi-vol-1", 5), []byte(subvolumeReport))
			tc.mutate(reader)
			out := &sink{}
			source := &fakeSource{namespaces: []string{"rook-ceph"}, readers: map[string]*fakeReader{"rook-ceph": reader}}
			New(source, out.send, Config{Enabled: true, Now: fixedClock(1700000000)}).SampleOnce(context.Background())
			require.Equal(t, map[string]string{"rook-ceph/rbd": tc.rbd, "rook-ceph/cephfs": tc.cephfs}, statesOf(out.series()))
			seen := map[string]int{}
			for _, c := range reader.commands() {
				key := c["prefix"].(string)
				if s, ok := c["sort_by"].(string); ok {
					key += " " + s
				}
				seen[key]++
			}
			for key, n := range seen {
				require.Equal(t, 1, n, "%s was retried", key)
			}
			if tc.noPerfs {
				require.Zero(t, seen["fs perf stats"], "fs perf stats is not sent without a filesystem")
			}
		})
	}
}

type errText string

func (e errText) Error() string { return string(e) }

// Criterion 8: disabled, the sampler sends no Ceph command and ships each
// source of each collectable namespace as disabled.
func TestDisabledSamplerSendsNoCephCommand(t *testing.T) {
	reader := healthyReader(oneImage("csi-vol-1", 5), []byte(subvolumeReport))
	source := &fakeSource{namespaces: []string{"rook-ceph", "other"}, readers: map[string]*fakeReader{"rook-ceph": reader}}
	out := &sink{}
	New(source, out.send, Config{Enabled: false, Now: fixedClock(1700000000)}).SampleOnce(context.Background())
	require.Empty(t, reader.commands())
	require.Equal(t, map[string]string{
		"rook-ceph/rbd": wire.StateDisabled, "rook-ceph/cephfs": wire.StateDisabled,
		"other/rbd": wire.StateDisabled, "other/cephfs": wire.StateDisabled,
	}, statesOf(out.series()))
	for _, ts := range out.series() {
		require.Equal(t, wire.MetricState, label(ts, "__name__"))
	}
}

// Criterion 9: one sample's series go to the telemetry lane in messages of at
// most metricbatch.MaxSeries, every one stamped with the sample's time, and
// the sampler runs on its interval until stopped.
func TestSamplerShipsOnTheTelemetryLane(t *testing.T) {
	readers := map[string]*fakeReader{}
	var namespaces []string
	var many []rbdImage
	for i := range 64 {
		many = append(many, rbdImage{0, "img-" + string(rune('A'+i%26)) + string(rune('a'+i/26)), [6]float64{float64(i + 1), float64(i + 1), float64(i + 1), 1, 2e6, 1e6}})
	}
	for _, ns := range []string{"a", "b", "c", "d", "e"} {
		namespaces = append(namespaces, ns)
		readers[ns] = healthyReader(rbdReportJSON([]string{"p"}, many...), []byte(subvolumeReport))
	}
	out := &sink{}
	s := New(&fakeSource{namespaces: namespaces, readers: readers}, out.send, Config{Enabled: true, Now: fixedClock(1700000000)})
	s.SampleOnce(context.Background())
	total := 0
	for _, m := range out.messages {
		n := len(m.GetScrapedMetrics().GetTimeseries())
		require.LessOrEqual(t, n, metricbatch.MaxSeries)
		total += n
		for _, ts := range m.GetScrapedMetrics().GetTimeseries() {
			require.Equal(t, int64(1700000000000), ts.GetSamples()[0].GetTimestamp())
			require.False(t, math.IsNaN(ts.GetSamples()[0].GetValue()))
		}
	}
	require.Greater(t, total, metricbatch.MaxSeries, "the fixture needs more than one message")
	require.Greater(t, len(out.messages), 1)

	// Start runs a sample at once and on each interval; Stop ends it.
	ticking := &sink{}
	runner := New(&fakeSource{namespaces: namespaces, readers: readers}, ticking.send, Config{Enabled: false, Interval: 10 * time.Millisecond})
	require.NoError(t, runner.Start(context.Background()))
	require.NoError(t, runner.Start(context.Background()), "a second start while it runs is a no-op")
	require.Eventually(t, func() bool { ticking.mu.Lock(); defer ticking.mu.Unlock(); return len(ticking.messages) >= 2 }, 5*time.Second, 5*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, runner.Stop(ctx))
	require.Equal(t, "workload_perf_sampler", runner.Name())
}

// tickingSource advances a fake clock by took on every read and records how
// many messages had been shipped when each namespace's read began.
type tickingSource struct {
	*fakeSource
	now     *int64
	took    int64
	out     *sink
	shipped map[string]int
}

func (s *tickingSource) Read(ctx context.Context, ns string, read func(context.Context, cephcontract.CephReader) error) error {
	s.out.mu.Lock()
	s.shipped[ns] = len(s.out.messages)
	s.out.mu.Unlock()
	err := s.fakeSource.Read(ctx, ns, read)
	*s.now += s.took
	return err
}

// Criterion 1: a sample carries the time its namespace was read and is shipped
// when that namespace ends. Slow namespaces ahead of a healthy one neither age
// its sample past the freshness the API accepts nor hold it back.
func TestSlowNamespacesDoNotAgeLaterSamples(t *testing.T) {
	names := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	readers := map[string]*fakeReader{}
	for _, n := range names {
		readers[n] = healthyReader(oneImage("csi-vol-"+n, 5), []byte(`{}`))
	}
	out := &sink{}
	start := int64(1700000000)
	now := start
	source := &tickingSource{fakeSource: &fakeSource{namespaces: names, readers: readers}, now: &now, took: 20, out: out, shipped: map[string]int{}}
	New(source, out.send, Config{Enabled: true, Now: func() time.Time { return time.Unix(now, 0) }}).SampleOnce(context.Background())

	require.Positive(t, source.shipped["b"], "a namespace is shipped when it ends, before the next one is read")
	require.Greater(t, source.shipped["h"], source.shipped["g"])
	var last int64
	for _, ts := range out.series() {
		if label(ts, wire.LabelNamespace) == "h" {
			last = ts.GetSamples()[0].GetTimestamp()
		}
	}
	require.Equal(t, (start+8*20)*1000, last, "the last namespace's sample is dated when it was read, not when the round began")
}
