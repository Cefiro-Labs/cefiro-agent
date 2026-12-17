package native

import (
	"strings"
	"testing"

	"github.com/ceph/go-ceph/rbd"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// The native adapter's pure readers of what librbd hands back
// (docs/CODE_QUALITY.md, fuzzing): they run only with cgo and the Ceph headers,
// in the agent's test image.

// FuzzMirrorRowsCarryOnlyListedModes: an image the mode listing did not see
// is never a row, so it is never published as a non-primary journal image
// (2026-11-18 A004); a row carries the mode and primary flag the listing gave
// it, and the namespace never holds more rows than its bound.
func FuzzMirrorRowsCarryOnlyListedModes(f *testing.F) {
	f.Add("a,b,c", "a,c", uint8(2), uint8(5))
	f.Add("a,a,b", "", uint8(0), uint8(1))
	f.Add("", "x", uint8(255), uint8(0))
	f.Add("img-1,img-2,img-3,img-4", "img-2,img-4,img-9", uint8(3), uint8(3))
	f.Fuzz(func(t *testing.T, listedIDs, modeIDs string, primaryBits, maxImages uint8) {
		modes := map[string]mirrorImageFacts{}
		for i, id := range strings.Split(modeIDs, ",") {
			if id != "" {
				mode := rbd.ImageMirrorModeJournal
				if i%2 == 1 {
					mode = rbd.ImageMirrorModeSnapshot
				}
				modes[id] = mirrorImageFacts{mode: mode, primary: primaryBits&(1<<(i%8)) != 0}
			}
		}
		var out cephcontract.RBDMirrorNamespace
		for _, id := range strings.Split(listedIDs, ",") {
			item := &rbd.GlobalMirrorImageIDAndStatus{ID: id, Status: rbd.GlobalMirrorImageStatus{Name: "name-" + id}}
			before := len(out.Images)
			addMirrorRow(&out, int(maxImages), item, modes)
			if len(out.Images) == before {
				continue
			}
			facts, ok := modes[id]
			require.True(t, ok, "image %q without a listed mode became a row", id)
			row := out.Images[len(out.Images)-1]
			require.Equal(t, facts.mode.String(), row.Mode)
			require.Equal(t, facts.primary, row.Primary)
			require.Equal(t, "name-"+id, row.Name)
		}
		require.LessOrEqual(t, len(out.Images), int(maxImages))
	})
}

// FuzzCStringStopsAtTheFirstNUL: the UUID a binding returns with its
// terminator counted is cut at the first NUL, and a string without one is
// returned whole (docs/specs/mirroring-failover.md, criteria 21 and 22).
func FuzzCStringStopsAtTheFirstNUL(f *testing.F) {
	f.Add("4b0c1e7a-1f2b-4c3d-8e9f-0a1b2c3d4e5f\x00")
	f.Add("\x00")
	f.Add("")
	f.Add("a\x00b\x00")
	f.Fuzz(func(t *testing.T, s string) {
		got := cString(s)
		require.NotContains(t, got, "\x00")
		require.True(t, strings.HasPrefix(s, got))
		if !strings.Contains(s, "\x00") {
			require.Equal(t, s, got)
		} else {
			require.Equal(t, byte(0), s[len(got)])
		}
	})
}
