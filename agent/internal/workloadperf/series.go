package workloadperf

import (
	"math"
	"slices"
	"strings"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"

	"github.com/prometheus/prometheus/model/value"
)

// sourceSample is what one sample read of one source: its state and, when ok,
// its ranked set.
type sourceSample struct {
	State     string
	Consumers []Consumer
}

// seriesOf builds the series of one namespace's sample (criterion 4): for each
// ranked consumer its IOPS and throughput of both sides and the latency of
// each side that counts, and one state series per source. Labels are sorted,
// __name__ first; an empty identity label is left out.
func seriesOf(namespace string, samples map[string]sourceSample, tsMillis int64) []*pb.TimeSeries {
	var out []*pb.TimeSeries
	for _, source := range wire.Sources {
		s, ok := samples[source]
		if !ok {
			continue
		}
		out = append(out, series(wire.MetricState, 1, tsMillis, base(namespace, source), wire.LabelState, s.State))
		for _, c := range s.Consumers {
			id := identity(namespace, c)
			out = append(out,
				series(wire.MetricIOPS, c.ReadOps, tsMillis, id, wire.LabelOp, wire.OpRead),
				series(wire.MetricIOPS, c.WriteOps, tsMillis, id, wire.LabelOp, wire.OpWrite),
				series(wire.MetricThroughput, c.ReadBytes, tsMillis, id, wire.LabelOp, wire.OpRead),
				series(wire.MetricThroughput, c.WriteBytes, tsMillis, id, wire.LabelOp, wire.OpWrite))
			if c.readCounts() {
				out = append(out, series(wire.MetricLatency, c.ReadLatency, tsMillis, id, wire.LabelOp, wire.OpRead))
			}
			if c.writeCounts() {
				out = append(out, series(wire.MetricLatency, c.WriteLatency, tsMillis, id, wire.LabelOp, wire.OpWrite))
			}
		}
	}
	return out
}

func base(namespace, source string) []*pb.Label {
	return []*pb.Label{
		{Name: wire.LabelType, Value: wire.TypeValue},
		{Name: wire.LabelNamespace, Value: namespace},
		{Name: wire.LabelSource, Value: source},
	}
}

func identity(namespace string, c Consumer) []*pb.Label {
	labels := base(namespace, c.Source)
	for _, l := range []*pb.Label{
		{Name: wire.LabelPool, Value: c.Pool},
		{Name: wire.LabelRadosNamespace, Value: c.RadosNamespace},
		{Name: wire.LabelImage, Value: c.Image},
		{Name: wire.LabelFilesystem, Value: c.Filesystem},
		{Name: wire.LabelGroup, Value: c.Group},
		{Name: wire.LabelSubvolume, Value: c.Subvolume},
	} {
		if l.Value != "" {
			labels = append(labels, l)
		}
	}
	return labels
}

// series is one sample of name with the given labels plus one more.
func series(name string, v float64, tsMillis int64, labels []*pb.Label, extraName, extraValue string) *pb.TimeSeries {
	all := make([]*pb.Label, 0, len(labels)+2)
	all = append(all, &pb.Label{Name: "__name__", Value: name})
	for _, l := range labels {
		all = append(all, &pb.Label{Name: l.Name, Value: l.Value})
	}
	all = append(all, &pb.Label{Name: extraName, Value: extraValue})
	slices.SortFunc(all[1:], func(a, b *pb.Label) int { return strings.Compare(a.Name, b.Name) })
	return &pb.TimeSeries{Labels: all, Samples: []*pb.Sample{{Value: v, Timestamp: tsMillis}}}
}

// seriesKey is a series' identity: its labels, in order.
func seriesKey(ts *pb.TimeSeries) string {
	var b strings.Builder
	for _, l := range ts.Labels {
		b.WriteString(l.Name)
		b.WriteByte(0)
		b.WriteString(l.Value)
		b.WriteByte(0)
	}
	return b.String()
}

// staleMarkers ends, at tsMillis, every series of previous that current does
// not hold (criterion 5).
func staleMarkers(previous map[string][]*pb.Label, current map[string]bool, tsMillis int64) []*pb.TimeSeries {
	keys := make([]string, 0, len(previous))
	for k := range previous {
		if !current[k] {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	out := make([]*pb.TimeSeries, 0, len(keys))
	for _, k := range keys {
		out = append(out, &pb.TimeSeries{Labels: previous[k], Samples: []*pb.Sample{{Value: math.Float64frombits(value.StaleNaN), Timestamp: tsMillis}}})
	}
	return out
}
