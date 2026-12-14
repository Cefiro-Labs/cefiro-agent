package workloadperf

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The parser-level fuzzers of the two reports the sampler reads
// (docs/CODE_QUALITY.md, fuzzing); FuzzRankingStaysBounded covers the sampler
// end to end. Seeds are the shapes the 2026-11-18 audit found (A003): a null
// counter read as 0, empty or null-headed pairs, mixed numbers and pairs, and
// the shapes every Ceph parser must survive (blanks around the document, null,
// wrong types, a stray closer).

var reportBlanks = []string{"", "\n", " \t\r\n"}

const rbdDescriptors = `"stat_descriptors":["write_ops","read_ops","write_bytes","read_bytes","write_latency","read_latency"]`

// consumersAreSane checks what every consumer the parsers return must be:
// six finite, non-negative values and identity labels that are labels.
func consumersAreSane(t *testing.T, out []Consumer) {
	for _, c := range out {
		require.True(t, c.validValues(), "%+v", c)
		for _, l := range []string{c.Pool, c.RadosNamespace, c.Image, c.Filesystem, c.Group, c.Subvolume} {
			require.True(t, validLabel(l), "%q", l)
		}
		_, err := json.Marshal(c)
		require.NoError(t, err)
	}
}

// FuzzParseRBDReport: an entry whose values hold a null, or are not six, is
// no consumer (a null is not a counter of 0), and blanks around the report
// change nothing.
func FuzzParseRBDReport(f *testing.F) {
	for _, seed := range []string{
		`{` + rbdDescriptors + `,"pool_descriptors":{"1":"pool"},"stats":[{"1/img":[1,2,3,4,5,6]}]}`,
		`{` + rbdDescriptors + `,"pool_descriptors":{"1":"pool/ns"},"stats":[{"1/img":[0,null,1,2,3,4]}]}`,
		`{` + rbdDescriptors + `,"pool_descriptors":{"1":"pool"},"stats":[{"1/img":[1,2,3]}]}`,
		`{` + rbdDescriptors + `,"pool_descriptors":{"1":"pool"},"stats":[{"2/img":[1,2,3,4,5,6]},{"1/a":[1,2,3,4,5,6],"1/b":[1,2,3,4,5,6]}]}`,
		`{` + rbdDescriptors + `,"pool_descriptors":{"1":"pool"},"stats":[{"1/img":[-1,2,3,4,5,6]},{"1/":[1,2,3,4,5,6]},{"1img":[1,2,3,4,5,6]}]}`,
		`{` + rbdDescriptors + `,"pool_descriptors":{"1":"pool"},"stats":[{"1/img":["1","2","3","4","5","6"]}]}`,
		`{` + rbdDescriptors + `,"pool_descriptors":null,"stats":null}`,
		`{"stat_descriptors":["write_ops","write_ops","write_bytes","read_bytes","write_latency","read_latency"],"stats":[]}`,
		`{"stat_descriptors":[],"stats":[]}`, `null`, `{}`, `[]`, `{"a":1}}`,
	} {
		for _, b := range reportBlanks {
			f.Add([]byte(b + seed + b))
		}
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		out, err := parseRBDReport(raw)
		framed, framedErr := parseRBDReport(append(append([]byte("\n "), raw...), '\n'))
		if len(raw)+3 <= maxAnswerBytes {
			require.Equal(t, err == nil, framedErr == nil)
			require.Len(t, framed, len(out))
		}
		if err != nil {
			require.Empty(t, out)
			return
		}
		consumersAreSane(t, out)
		// One entry whose values hold a null is never a consumer.
		var report struct {
			Stats []map[string][]json.RawMessage `json:"stats"`
		}
		if json.Unmarshal(raw, &report) == nil && len(report.Stats) == 1 && len(report.Stats[0]) == 1 {
			for _, values := range report.Stats[0] {
				for _, v := range values {
					if strings.TrimSpace(string(v)) == "null" {
						require.Empty(t, out, "an entry with a null counter became a consumer")
					}
				}
			}
		}
	})
}

// FuzzSubvolumeMetrics: the CephFS report's counters are numbers or pairs
// whose first element is a number; a null, an empty pair or a null-headed
// pair is no counter (2026-11-18 A003), and the listing of filesystems names
// every filesystem it returns.
func FuzzSubvolumeMetrics(f *testing.F) {
	valid := `"valid_metrics":["subv_read_iops","subv_write_iops","subv_read_throughput","subv_write_throughput","subv_avg_read_latency","subv_avg_write_latency"]`
	for _, seed := range []string{
		subvolumeReport,
		`{"subvolume_metrics":{` + valid + `,"/volumes/g/s":[1,2,3,4,5,6]}}`,
		`{"subvolume_metrics":{` + valid + `,"/volumes/g/s/inc":[[1,0],[2,0],[3,0],[4,0],[5,0],[6,0]]}}`,
		`{"subvolume_metrics":{` + valid + `,"/volumes/g/s":[null,2,3,4,5,6]}}`,
		`{"subvolume_metrics":{` + valid + `,"/volumes/g/s":[[],2,3,4,5,6]}}`,
		`{"subvolume_metrics":{` + valid + `,"/volumes/g/s":[[null,1],2,3,4,5,6]}}`,
		`{"subvolume_metrics":{` + valid + `,"/volumes/g/s":[1,[2],3,[4,9],5,6]}}`,
		`{"subvolume_metrics":{` + valid + `,"/volumes/g/s":[1,2,3]}}`,
		`{"subvolume_metrics":{` + valid + `,"/volumes/../s":[1,2,3,4,5,6],"/other/g/s":[1,2,3,4,5,6]}}`,
		`{"subvolume_metrics":{"valid_metrics":null}}`, `{"subvolume_metrics":null}`,
		`[{"name":"fs1"},{"name":"fs2"}]`, `[{"name":""}]`, `[null]`, `null`, `{}`, `[]`, `{"a":1}]`,
	} {
		for _, b := range reportBlanks {
			f.Add([]byte(b + seed + b))
		}
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		out, err := parseSubvolumeMetrics(raw, "fs")
		if err != nil {
			require.Empty(t, out)
		}
		consumersAreSane(t, out)
		for _, c := range out {
			require.NotEmpty(t, c.Group)
			require.NotEmpty(t, c.Subvolume)
		}
		if names, err := parseFilesystems(raw); err == nil {
			for _, n := range names {
				require.NotEmpty(t, n)
			}
		}
		// counterValues alone: an element that is null, an empty pair or a
		// pair whose first element is null makes the list no counters.
		var elements []json.RawMessage
		if json.Unmarshal(raw, &elements) == nil {
			if numbers, ok := counterValues(raw); ok {
				require.Len(t, numbers, len(elements))
				for _, e := range elements {
					text := strings.TrimSpace(string(e))
					require.NotEqual(t, "null", text)
					var pair []json.RawMessage
					if json.Unmarshal(e, &pair) == nil {
						require.NotEmpty(t, pair)
						require.NotEqual(t, "null", strings.TrimSpace(string(pair[0])))
					}
				}
			}
		}
	})
}
