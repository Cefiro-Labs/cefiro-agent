package workloadperf

import (
	"strings"
	"testing"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"

	"github.com/stretchr/testify/require"
)

// docs/specs/workload-performance.md, criterion 2: a report in rbd_support's
// shape (stat_descriptors, pool_descriptors mapping an index to "pool" or
// "pool/namespace", stats of one-key objects "<index>/<image>" with six
// values) becomes its images, latency in seconds; a malformed entry is
// skipped and a malformed report is unsupported output.
func TestRBDReportParsing(t *testing.T) {
	raw := rbdReportJSON([]string{"replicapool", "replicapool/tenant-a"},
		rbdImage{0, "csi-vol-a", [6]float64{100, 50, 4096, 2048, 2e6, 1e6}},
		rbdImage{1, "csi-vol-b", [6]float64{1, 2, 3, 4, 5, 6}},
	)
	got, err := parseRBDReport(raw)
	require.NoError(t, err)
	require.Len(t, got, 2)
	byImage := map[string]Consumer{}
	for _, c := range got {
		byImage[c.Image] = c
	}
	a := byImage["csi-vol-a"]
	require.Equal(t, Consumer{Source: wire.SourceRBD, Pool: "replicapool", Image: "csi-vol-a",
		WriteOps: 100, ReadOps: 50, WriteBytes: 4096, ReadBytes: 2048, WriteLatency: 0.002, ReadLatency: 0.001}, a)
	require.Equal(t, "tenant-a", byImage["csi-vol-b"].RadosNamespace)

	// Descriptors in another order are read by name.
	reordered := strings.Replace(string(raw), `["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"]`,
		`["read_ops","write_ops","write_bytes","read_bytes","write_latency","read_latency"]`, 1)
	got, err = parseRBDReport([]byte(reordered))
	require.NoError(t, err)
	for _, c := range got {
		if c.Image == "csi-vol-a" {
			require.Equal(t, 50.0, c.WriteOps)
			require.Equal(t, 100.0, c.ReadOps)
		}
	}

	skipped := []string{
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"1/img":[1,1,1,1,1,1]}]}`,                   // unknown pool
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"0/img":[1,1,1,1,1]}]}`,                     // five values
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"0/img":[1,-1,1,1,1,1]}]}`,                  // negative
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"0/":[1,1,1,1,1,1]}]}`,                      // no image
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"0img":[1,1,1,1,1,1]}]}`,                    // no separator
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"0/a":[1,1,1,1,1,1],"0/b":[1,1,1,1,1,1]}]}`, // two keys
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"0/` + strings.Repeat("x", 254) + `":[1,1,1,1,1,1]}]}`,
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{"0":"p"},"stats":[{"0/img":[1,null,1,1,1,1]}]}`, // null counter
	}
	for _, report := range skipped {
		got, err := parseRBDReport([]byte(report))
		require.NoError(t, err, report)
		require.Empty(t, got, report)
	}

	unsupported := []string{
		`not json`,
		`{"stat_descriptors":["write_ops","read_ops"],"pool_descriptors":{},"stats":[]}`,
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","write_latency"],"pool_descriptors":{},"stats":[]}`,
		`{"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"],"pool_descriptors":{},"stats":[{"0/a":["x",1,1,1,1,1]}]}`,
		`{"stat_descriptors":["a","b","c","d","e","f"],"pool_descriptors":{},"stats":[]}`,
		`{"stats":[]}`,
	}
	for _, report := range unsupported {
		_, err := parseRBDReport([]byte(report))
		require.ErrorIs(t, err, errUnsupportedOutput, report)
	}
	_, err = parseRBDReport(make([]byte, maxAnswerBytes+1))
	require.ErrorIs(t, err, errUnsupportedOutput, "an answer over 1 MiB is not parsed")
}
