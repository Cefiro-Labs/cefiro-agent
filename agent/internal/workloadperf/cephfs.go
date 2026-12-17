package workloadperf

import (
	"encoding/json"
	"path"
	"strings"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"
)

// The CephFS commands: `fs ls` (a monitor command) says whether a filesystem
// exists and which; `fs perf stats` is the stats module's report, read only
// for its subvolume_metrics section (D1).
const (
	fsListPrefix  = "fs ls"
	fsPerfPrefix  = "fs perf stats"
	subvolumeRoot = "volumes"
)

// subvolumeCounters are the counters of subvolume_metrics
// (src/pybind/mgr/stats/fs/perf_stats.py, MDS_SUBVOLUME_QUERY_COUNTERS).
var subvolumeCounters = []string{"subv_read_iops", "subv_write_iops", "subv_read_throughput", "subv_write_throughput",
	"subv_avg_read_latency", "subv_avg_write_latency"}

func jsonCommand(prefix string) []byte {
	b, _ := json.Marshal(map[string]string{"prefix": prefix, "format": "json"})
	return b
}

// parseFilesystems reads the names `fs ls` lists.
func parseFilesystems(raw []byte) ([]string, error) {
	if len(raw) > maxAnswerBytes {
		return nil, errUnsupportedOutput
	}
	var listed []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &listed); err != nil || listed == nil {
		return nil, errUnsupportedOutput
	}
	names := make([]string, 0, len(listed))
	for _, fs := range listed {
		if fs.Name == "" {
			return nil, errUnsupportedOutput
		}
		names = append(names, fs.Name)
	}
	return names, nil
}

// parseSubvolumeMetrics reads the subvolume_metrics of an `fs perf stats`
// report (criterion 3). Each path of the form /volumes/<group>/<subvolume>,
// with or without one more element, is one consumer; its six values follow
// valid_metrics, each a number or a pair whose first element is the number;
// latency is milliseconds in the report (lab trial T3) and seconds in the
// result. filesystem names the consumers when the cluster has exactly one.
// A report without the section has no consumer; one that is not JSON or is
// larger than maxAnswerBytes is errUnsupportedOutput.
func parseSubvolumeMetrics(raw []byte, filesystem string) ([]Consumer, error) {
	if len(raw) > maxAnswerBytes {
		return nil, errUnsupportedOutput
	}
	var report *struct {
		SubvolumeMetrics map[string]json.RawMessage `json:"subvolume_metrics"`
	}
	if err := json.Unmarshal(raw, &report); err != nil || report == nil {
		return nil, errUnsupportedOutput
	}
	if len(report.SubvolumeMetrics) == 0 {
		return nil, nil
	}
	var descriptors []string
	if err := json.Unmarshal(report.SubvolumeMetrics["valid_metrics"], &descriptors); err != nil {
		return nil, nil
	}
	index := make(map[string]int, len(descriptors))
	for i, d := range descriptors {
		index[d] = i
	}
	for _, want := range subvolumeCounters {
		if _, ok := index[want]; !ok {
			return nil, nil
		}
	}
	var out []Consumer
	for p, values := range report.SubvolumeMetrics {
		if p == "valid_metrics" {
			continue
		}
		group, subvolume, ok := subvolumeOfPath(p)
		if !ok || !validLabel(filesystem) {
			continue
		}
		numbers, ok := counterValues(values)
		if !ok || len(numbers) != len(descriptors) {
			continue
		}
		at := func(name string) float64 { return numbers[index[name]] }
		c := Consumer{Source: wire.SourceCephFS, Filesystem: filesystem, Group: group, Subvolume: subvolume,
			ReadOps: at("subv_read_iops"), WriteOps: at("subv_write_iops"),
			ReadBytes: at("subv_read_throughput"), WriteBytes: at("subv_write_throughput"),
			ReadLatency: at("subv_avg_read_latency") / 1e3, WriteLatency: at("subv_avg_write_latency") / 1e3}
		if c.validValues() {
			out = append(out, c)
		}
	}
	return out, nil
}

// subvolumeOfPath reads the group and subvolume of /volumes/<group>/<subvolume>
// or /volumes/<group>/<subvolume>/<incarnation>; any other path is none.
func subvolumeOfPath(p string) (group, subvolume string, ok bool) {
	if !strings.HasPrefix(p, "/") || path.Clean(p) != p {
		return "", "", false
	}
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	if (len(parts) != 3 && len(parts) != 4) || parts[0] != subvolumeRoot {
		return "", "", false
	}
	for _, part := range parts[1:] {
		if part == "" || !validLabel(part) {
			return "", "", false
		}
	}
	return parts[1], parts[2], true
}

// counterValues reads a list whose elements are numbers or pairs whose first
// element is the number.
func counterValues(raw json.RawMessage) ([]float64, bool) {
	var elements []json.RawMessage
	if err := json.Unmarshal(raw, &elements); err != nil {
		return nil, false
	}
	out := make([]float64, 0, len(elements))
	for _, e := range elements {
		// A null decodes into a float64 as 0 without an error; it is no counter.
		var n *float64
		if err := json.Unmarshal(e, &n); err == nil {
			if n == nil {
				return nil, false
			}
			out = append(out, *n)
			continue
		}
		var pair []*float64
		if err := json.Unmarshal(e, &pair); err != nil || len(pair) != 2 || pair[0] == nil {
			return nil, false
		}
		out = append(out, *pair[0])
	}
	return out, true
}
