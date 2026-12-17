package workloadperf

import (
	"encoding/json"
	"errors"
	"strings"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"
)

// rbdSorts are the counters the agent asks rbd_support to sort its report by,
// one command each (D3): the report is cut to 64 images after the sort, so
// operations and bytes of both sides each get theirs, and latency is ranked
// within their union.
var rbdSorts = []string{"write_ops", "read_ops", "write_bytes", "read_bytes"}

// rbdCounters are the six stat descriptors of rbd_support's report
// (src/pybind/mgr/rbd_support/perf.py, OSD_PERF_QUERY_COUNTERS).
var rbdCounters = []string{"write_ops", "read_ops", "write_bytes", "read_bytes", "write_latency", "read_latency"}

// maxAnswerBytes bounds every answer the sampler parses (D6).
const maxAnswerBytes = 1 << 20

// errUnsupportedOutput is an answer that is not the documented report.
var errUnsupportedOutput = errors.New("unsupported output")

// rbdReport is the JSON rbd_support's get_perf_data returns for "stats".
type rbdReport struct {
	StatDescriptors []string                `json:"stat_descriptors"`
	PoolDescriptors map[string]string       `json:"pool_descriptors"`
	Stats           []map[string][]*float64 `json:"stats"`
}

// parseRBDReport reads one report into its images (criterion 2). Every value is
// per second; latencies are nanoseconds per operation in the report (lab trial
// T1) and seconds in the result. An entry whose values are not six finite,
// non-negative numbers, whose descriptor names no pool of the report, or whose
// pool, namespace or image is not a valid label is skipped; a report that is
// not JSON, is larger than maxAnswerBytes, or whose descriptors are not the
// six counters is errUnsupportedOutput.
func parseRBDReport(raw []byte) ([]Consumer, error) {
	if len(raw) > maxAnswerBytes {
		return nil, errUnsupportedOutput
	}
	var report rbdReport
	if err := json.Unmarshal(raw, &report); err != nil {
		return nil, errUnsupportedOutput
	}
	index, ok := counterIndex(report.StatDescriptors, rbdCounters)
	if !ok {
		return nil, errUnsupportedOutput
	}
	var out []Consumer
	for _, entry := range report.Stats {
		if len(entry) != 1 {
			continue
		}
		for descriptor, values := range entry {
			c, ok := rbdConsumer(report.PoolDescriptors, descriptor, values, index)
			if ok {
				out = append(out, c)
			}
		}
	}
	return out, nil
}

func rbdConsumer(pools map[string]string, descriptor string, raw []*float64, index map[string]int) (Consumer, bool) {
	poolIndex, image, found := strings.Cut(descriptor, "/")
	spec, known := pools[poolIndex]
	if !found || !known || image == "" || len(raw) != len(rbdCounters) {
		return Consumer{}, false
	}
	values := make([]float64, len(raw))
	for i, v := range raw {
		if v == nil { // a null is not a counter of 0
			return Consumer{}, false
		}
		values[i] = *v
	}
	pool, namespace, _ := strings.Cut(spec, "/")
	if pool == "" || !validLabel(pool) || !validLabel(namespace) || !validLabel(image) {
		return Consumer{}, false
	}
	at := func(name string) float64 { return values[index[name]] }
	c := Consumer{Source: wire.SourceRBD, Pool: pool, RadosNamespace: namespace, Image: image,
		ReadOps: at("read_ops"), WriteOps: at("write_ops"), ReadBytes: at("read_bytes"), WriteBytes: at("write_bytes"),
		ReadLatency: at("read_latency") / 1e9, WriteLatency: at("write_latency") / 1e9}
	return c, c.validValues()
}

// counterIndex maps each wanted counter to its position in descriptors, which
// must hold exactly the wanted names, each once.
func counterIndex(descriptors, wanted []string) (map[string]int, bool) {
	if len(descriptors) != len(wanted) {
		return nil, false
	}
	index := make(map[string]int, len(descriptors))
	for i, d := range descriptors {
		if _, dup := index[d]; dup {
			return nil, false
		}
		index[d] = i
	}
	for _, w := range wanted {
		if _, ok := index[w]; !ok {
			return nil, false
		}
	}
	return index, true
}
