package workloadperf

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/specgolden"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"
)

// docs/specs/workload-performance.md, criterion 4: the series one sample
// ships, pinned as text (name, labels in order, value): a renamed metric or
// label, another unit or a Kubernetes label fails until the golden is
// rewritten on purpose. The RBD image does 0.5 read operations per second, so
// its read latency is not shipped.
func TestSeriesGolden(t *testing.T) {
	samples := map[string]sourceSample{
		wire.SourceRBD: {State: wire.StateOK, Consumers: []Consumer{{Source: wire.SourceRBD, Pool: "replicapool", RadosNamespace: "tenant-a",
			Image: "csi-vol-1", ReadOps: 0.5, WriteOps: 200, ReadBytes: 2048, WriteBytes: 819200, ReadLatency: 0.004, WriteLatency: 0.0015}}},
		wire.SourceCephFS: {State: wire.StateModuleDisabled},
	}
	var lines []string
	for _, ts := range seriesOf("rook-ceph", samples, 1700000000000) {
		var labels []string
		for _, l := range ts.GetLabels() {
			labels = append(labels, l.GetName()+"="+l.GetValue())
		}
		v := ts.GetSamples()[0].GetValue()
		if math.IsNaN(v) {
			t.Fatalf("a sample series carries NaN: %v", labels)
		}
		lines = append(lines, strings.Join(labels, ",")+" "+formatValue(v))
	}
	specgolden.Check(t, "series.json", lines)
}

func formatValue(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
