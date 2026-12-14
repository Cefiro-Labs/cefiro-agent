package reporting

import (
	"testing"
)

// BenchmarkConvertPodDocuments converts 1,000 OSD Pod documents the two ways
// they reach the converter: decoded, as watch events and command echoes send
// them, and encoded first by the full scan's batcher (ResourceChange.Encoded),
// each for an API that negotiated raw_json only and for one that still takes
// the Struct (docs/specs/agent-kinds-and-outbox.md, criteria 33-34).
func BenchmarkConvertPodDocuments(b *testing.B) {
	const pods = 1000
	for _, path := range []struct {
		name    string
		encoded bool
	}{{"decoded", false}, {"full_scan_encoded", true}} {
		for _, mode := range []struct {
			name    string
			rawOnly bool
		}{{"raw_json_only", true}, {"with_struct", false}} {
			b.Run(path.name+"/"+mode.name, func(b *testing.B) {
				c := rawOnlyConverters(mode.rawOnly)
				b.ReportAllocs()
				for n := 0; n < b.N; n++ {
					b.StopTimer()
					cs := kubernetesBatch(pods)
					b.StartTimer()
					if path.encoded {
						for i := range cs.Updated {
							cs.Updated[i] = cs.Updated[i].Encoded()
						}
					}
					if _, err := c.ConvertToProtoChangeSet(cs); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
