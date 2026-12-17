package workloadperf

import (
	"testing"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"

	"github.com/stretchr/testify/require"
)

const subvolumeReport = `{
  "version": 2,
  "global_counters": ["cap_hit"],
  "counters": [],
  "client_metadata": {"myfs": {}},
  "global_metrics": {"myfs": {}},
  "metrics": {"delayed_ranks": []},
  "subvolume_metrics": {
    "/volumes/csi/csi-vol-1": [[120, 0], [30, 0], [4096, 0], [1024, 0], [2.5, 0], [4, 0]],
    "/volumes/csi/csi-vol-2/7f3c": [10, 20, 30, 40, 1, 2],
    "/volumes/_nogroup/data": [[1, 0], [1, 0], [1, 0], [1, 0], [1, 0], [1, 0]],
    "/": [[9, 0], [9, 0], [9, 0], [9, 0], [9, 0], [9, 0]],
    "/volumes/csi": [[9, 0], [9, 0], [9, 0], [9, 0], [9, 0], [9, 0]],
    "/volumes/csi/csi-vol-3/a/b": [[9, 0], [9, 0], [9, 0], [9, 0], [9, 0], [9, 0]],
    "/volumes/csi/../csi-vol-4": [[9, 0], [9, 0], [9, 0], [9, 0], [9, 0], [9, 0]],
    "/other/csi/csi-vol-5": [[9, 0], [9, 0], [9, 0], [9, 0], [9, 0], [9, 0]],
    "/volumes/csi/csi-vol-6": [[1, 0], [1, 0]],
    "/volumes/csi/csi-vol-7": [["x"], [1, 0], [1, 0], [1, 0], [1, 0], [1, 0]],
    "/volumes/csi/short-counter": [[12], 20, 30, 40, 1, 2],
    "/volumes/csi/long-counter": [[12, 0, 0], 20, 30, 40, 1, 2],
    "valid_metrics": ["subv_read_iops", "subv_write_iops", "subv_read_throughput", "subv_write_throughput", "subv_avg_read_latency", "subv_avg_write_latency"]
  }
}`

// docs/specs/workload-performance.md, criterion 3: subvolume_metrics paths of
// the form /volumes/<group>/<subvolume>, with or without one more element,
// are consumers; values follow valid_metrics, numbers or pairs; latency is
// read as milliseconds; the filesystem is named only when it is the only one.
func TestCephFSSubvolumeMetricsByPath(t *testing.T) {
	_, perfErr := parseSubvolumeMetrics([]byte("null"), "myfs")
	require.ErrorIs(t, perfErr, errUnsupportedOutput)
	_, fsErr := parseFilesystems([]byte("null"))
	require.ErrorIs(t, fsErr, errUnsupportedOutput)
	got, err := parseSubvolumeMetrics([]byte(subvolumeReport), "myfs")
	require.NoError(t, err)
	by := map[string]Consumer{}
	for _, c := range got {
		by[c.Group+"/"+c.Subvolume] = c
	}
	require.Len(t, by, 3, "only the three subvolume paths with six readable values")
	require.Equal(t, Consumer{Source: wire.SourceCephFS, Filesystem: "myfs", Group: "csi", Subvolume: "csi-vol-1",
		ReadOps: 120, WriteOps: 30, ReadBytes: 4096, WriteBytes: 1024, ReadLatency: 0.0025, WriteLatency: 0.004}, by["csi/csi-vol-1"])
	require.Equal(t, 10.0, by["csi/csi-vol-2"].ReadOps, "a path with the incarnation directory is its subvolume")
	require.Contains(t, by, "_nogroup/data")

	unnamed, err := parseSubvolumeMetrics([]byte(subvolumeReport), "")
	require.NoError(t, err)
	for _, c := range unnamed {
		require.Empty(t, c.Filesystem, "with several filesystems no subvolume names one")
	}

	// Descriptors in another order are read by name.
	reordered := `{"subvolume_metrics":{"/volumes/g/s":[1,2,3,4,5,6],"valid_metrics":["subv_write_iops","subv_read_iops","subv_read_throughput","subv_write_throughput","subv_avg_read_latency","subv_avg_write_latency"]}}`
	got, err = parseSubvolumeMetrics([]byte(reordered), "")
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, 2.0, got[0].ReadOps)
	require.Equal(t, 1.0, got[0].WriteOps)

	for _, report := range []string{
		`{"version":2}`, // no subvolume I/O, or a release without the section
		`{"subvolume_metrics":{}}`,
		`{"subvolume_metrics":{"/volumes/g/s":[1,2,3,4,5,6]}}`, // no valid_metrics
		`{"subvolume_metrics":{"/volumes/g/s":[1,2,3,4,5,6],"valid_metrics":["subv_read_iops"]}}`,
	} {
		got, err := parseSubvolumeMetrics([]byte(report), "myfs")
		require.NoError(t, err, report)
		require.Empty(t, got, report)
	}
	_, err = parseSubvolumeMetrics([]byte(`[`), "myfs")
	require.ErrorIs(t, err, errUnsupportedOutput)

	fs, err := parseFilesystems([]byte(`[{"name":"a"},{"name":"b"}]`))
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, fs)
	_, err = parseFilesystems([]byte(`[{"metadata_pool":"x"}]`))
	require.ErrorIs(t, err, errUnsupportedOutput)
}
