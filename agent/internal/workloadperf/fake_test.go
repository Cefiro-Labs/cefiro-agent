package workloadperf

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// TestMain silences the sampler's state-change logs.
func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	os.Exit(m.Run())
}

// cephErrno mimics go-ceph's errors: the code is read through ErrorCode().
type cephErrno int

func (e cephErrno) Error() string  { return fmt.Sprintf("rados: ret=%d", int(e)) }
func (e cephErrno) ErrorCode() int { return int(e) }

// rbdPrefix is the command the RBD reports are, as the native client sends it.
const rbdPrefix = "rbd perf image stats"

// fakeReader answers MonCommand by prefix and RBDPerfImageStats by prefix and
// sort_by; every other method of the read port is nil and panics if called. It
// records each command it was sent and, in via, where it went.
type fakeReader struct {
	cephcontract.CephReader
	mu      sync.Mutex
	answers map[string][]byte
	errs    map[string]error
	sent    []map[string]any
	via     []string
	// block, when set, makes MonCommand wait for the context.
	block bool
}

func (f *fakeReader) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	return f.answer(ctx, args, "mon")
}

// RBDPerfImageStats is the manager read: the same answers, recorded as "mgr".
func (f *fakeReader) RBDPerfImageStats(ctx context.Context, sortBy string) ([]byte, error) {
	args, _ := json.Marshal(map[string]string{"prefix": rbdPrefix, "sort_by": sortBy, "format": "json"})
	out, _, err := f.answer(ctx, args, "mgr")
	return out, err
}

func (f *fakeReader) answer(ctx context.Context, args []byte, via string) ([]byte, string, error) {
	var cmd map[string]any
	if err := json.Unmarshal(args, &cmd); err != nil {
		return nil, "", err
	}
	f.mu.Lock()
	f.sent = append(f.sent, cmd)
	f.via = append(f.via, via)
	f.mu.Unlock()
	if f.block {
		<-ctx.Done()
		return nil, "", ctx.Err()
	}
	prefix, _ := cmd["prefix"].(string)
	keys := []string{prefix}
	if sort, ok := cmd["sort_by"].(string); ok {
		keys = []string{prefix + " " + sort, prefix}
	}
	for _, key := range keys {
		if err := f.errs[key]; err != nil {
			return nil, "", err
		}
		if out, ok := f.answers[key]; ok {
			return out, "", nil
		}
	}
	return nil, "", cephErrno(-22)
}

func (f *fakeReader) routes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.via...)
}

func (f *fakeReader) commands() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.sent...)
}

// fakeSource lends one reader per namespace; a namespace without one has no
// connection.
type fakeSource struct {
	namespaces []string
	readers    map[string]*fakeReader
}

var errNoConnection = errors.New("no Ceph connection material")

func (s *fakeSource) Namespaces() []string { return s.namespaces }

func (s *fakeSource) Read(ctx context.Context, ns string, read func(context.Context, cephcontract.CephReader) error) error {
	r, ok := s.readers[ns]
	if !ok {
		return errNoConnection
	}
	return read(ctx, r)
}

// sink collects what the sampler hands the telemetry lane.
type sink struct {
	mu       sync.Mutex
	messages []*pb.CommandResult
}

func (s *sink) send(r *pb.CommandResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = append(s.messages, r)
	return nil
}

func (s *sink) series() []*pb.TimeSeries {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*pb.TimeSeries
	for _, m := range s.messages {
		out = append(out, m.GetScrapedMetrics().GetTimeseries()...)
	}
	return out
}

func (s *sink) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = nil
}

// label is a series' label value.
func label(ts *pb.TimeSeries, name string) string {
	for _, l := range ts.GetLabels() {
		if l.GetName() == name {
			return l.GetValue()
		}
	}
	return ""
}

// rbdImage is one entry of a fixture report: write_ops, read_ops, write_bytes,
// read_bytes, write_latency (ns), read_latency (ns).
type rbdImage struct {
	pool   int
	image  string
	values [6]float64
}

// rbdReportJSON writes a report in rbd_support's shape.
func rbdReportJSON(pools []string, images ...rbdImage) []byte {
	descriptors := map[string]string{}
	for i, p := range pools {
		descriptors[fmt.Sprint(i)] = p
	}
	stats := make([]map[string][]float64, 0, len(images))
	for _, im := range images {
		stats = append(stats, map[string][]float64{fmt.Sprintf("%d/%s", im.pool, im.image): im.values[:]})
	}
	b, _ := json.Marshal(map[string]any{
		"timestamp":        1700000000.0,
		"stat_descriptors": rbdCounters,
		"pool_descriptors": descriptors,
		"stats":            stats,
	})
	return b
}

// healthyReader answers every command of a sample: the same RBD report for the
// four sorts, one filesystem and the given subvolume metrics.
func healthyReader(rbd []byte, fsPerf []byte) *fakeReader {
	answers := map[string][]byte{
		"fs ls":         []byte(`[{"name":"myfs","metadata_pool":"myfs-metadata","data_pools":["myfs-replicated"]}]`),
		"fs perf stats": fsPerf,
	}
	for _, s := range rbdSorts {
		answers[rbdPrefix+" "+s] = rbd
	}
	return &fakeReader{answers: answers, errs: map[string]error{}}
}
