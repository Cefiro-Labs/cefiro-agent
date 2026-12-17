package workloadperf

import (
	"context"
	"testing"
	"time"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"

	"github.com/stretchr/testify/require"
)

// allowedLabels are the only labels a series of the sampler may carry
// (criterion 4).
var allowedLabels = map[string]bool{"__name__": true, wire.LabelType: true, wire.LabelNamespace: true, wire.LabelSource: true,
	wire.LabelOp: true, wire.LabelState: true, wire.LabelPool: true, wire.LabelRadosNamespace: true, wire.LabelImage: true,
	wire.LabelFilesystem: true, wire.LabelGroup: true, wire.LabelSubvolume: true}

var identityLabels = []string{wire.LabelPool, wire.LabelRadosNamespace, wire.LabelImage, wire.LabelFilesystem, wire.LabelGroup, wire.LabelSubvolume}

// FuzzRankingStaysBounded is criterion 7: whatever the four RBD reports and
// the CephFS report say, one sample of one namespace ships at most MaxRanked
// consumers per source, six series per consumer and one state series per
// source, every identity label is at most 253 bytes, only the declared labels
// appear, and nothing panics.
func FuzzRankingStaysBounded(f *testing.F) {
	var many []rbdImage
	for i := range 64 {
		many = append(many, rbdImage{i % 3, string(rune('a'+i%26)) + "-img-" + string(rune('A'+i/26)), [6]float64{float64(i), float64(64 - i), float64(i * i), 1, 1e6, 2e6}})
	}
	f.Add(rbdReportJSON([]string{"p0", "p1/ns", "p2"}, many...), []byte(subvolumeReport))
	f.Add([]byte(`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"0/a":[1e308,1e308,1e308,1e308,1e308,1e308]}]}`), []byte(`{}`))
	f.Add([]byte(`{}`), []byte(`{"subvolume_metrics":{"valid_metrics":[]}}`))
	f.Add([]byte(`null`), []byte(`null`))
	f.Fuzz(func(t *testing.T, rbd, fsPerf []byte) {
		out := &sink{}
		source := &fakeSource{namespaces: []string{"rook-ceph"}, readers: map[string]*fakeReader{"rook-ceph": healthyReader(rbd, fsPerf)}}
		s := New(source, out.send, Config{Enabled: true, Now: func() time.Time { return time.Unix(1700000000, 0) }})
		s.SampleOnce(context.Background())

		consumers := map[string]map[string]int{}
		states := map[string]int{}
		for _, ts := range out.series() {
			for _, l := range ts.GetLabels() {
				require.True(t, allowedLabels[l.GetName()], "label %q is not declared", l.GetName())
			}
			for _, name := range identityLabels {
				require.LessOrEqual(t, len(label(ts, name)), wire.MaxLabelBytes)
			}
			source := label(ts, wire.LabelSource)
			if label(ts, "__name__") == wire.MetricState {
				states[source]++
				continue
			}
			id := ""
			for _, name := range identityLabels {
				id += label(ts, name) + "\x00"
			}
			if consumers[source] == nil {
				consumers[source] = map[string]int{}
			}
			consumers[source][id]++
		}
		for source, ids := range consumers {
			require.LessOrEqual(t, len(ids), wire.MaxRanked, "source %s ships too many consumers", source)
			for _, n := range ids {
				require.LessOrEqual(t, n, 6)
			}
		}
		for _, n := range states {
			require.Equal(t, 1, n)
		}
	})
}
