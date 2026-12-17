package native

import (
	"os"
	"regexp"
	"testing"

	"github.com/ceph/go-ceph/rbd"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// Criterion 4 (mirroring): an image with no mirror status is not mirrored, and
// the list is sorted.
func TestUnmirroredNamesAreTheImagesWithoutStatus(t *testing.T) {
	got := unmirroredNames([]string{"c", "a", "b"}, map[string]struct{}{"b": {}})
	require.Equal(t, []string{"a", "c"}, got)
	require.Equal(t, []string{}, unmirroredNames(nil, nil))
}

// Criterion 6 (mirroring): the native mirroring file never calls the function
// that returns a peer's attributes (key and monitor hosts).
func TestNativeMirroringNeverReadsPeerAttributes(t *testing.T) {
	src, err := os.ReadFile("rbd_mirroring.go")
	require.NoError(t, err)
	code := regexp.MustCompile(`(?m)^\s*//.*$`).ReplaceAll(src, nil)
	require.NotContains(t, string(code), "Attributes")
	require.NotContains(t, string(code), "BootstrapToken")
	require.Contains(t, string(code), "ListMirrorPeerSite")
}

// docs/specs/mirroring.md, criterion 2: an image's primary flag is the info
// list's. The global status list's embedded info always says false (librbd
// fills it without reading the promotion state), so a pool that only holds
// primaries, the source of one-way mirroring, read as a copy.
func TestMirrorImageRowTakesPrimaryFromTheInfoList(t *testing.T) {
	item := &rbd.GlobalMirrorImageIDAndStatus{ID: "abc", Status: rbd.GlobalMirrorImageStatus{
		Name: "csi-vol-1",
		Info: rbd.MirrorImageInfo{GlobalID: "g-1", State: rbd.MirrorImageEnabled, Primary: false},
	}}
	row := mirrorImageRow(item, mirrorImageFacts{mode: rbd.ImageMirrorModeSnapshot, primary: true})
	require.True(t, row.Primary, "the status list's flag must not decide")
	require.Equal(t, "snapshot", row.Mode)
	require.Equal(t, "g-1", row.GlobalID)

	row = mirrorImageRow(item, mirrorImageFacts{mode: rbd.ImageMirrorModeJournal})
	require.False(t, row.Primary)
	require.Equal(t, "journal", row.Mode)
}

// An image the first listing did not return has no known mode or primary flag,
// so it gets no row instead of a non-primary journal one.
func TestAddMirrorRowSkipsAnImageTheModeListingMissed(t *testing.T) {
	item := func(id string) *rbd.GlobalMirrorImageIDAndStatus {
		return &rbd.GlobalMirrorImageIDAndStatus{ID: id, Status: rbd.GlobalMirrorImageStatus{Name: "img-" + id}}
	}
	modes := map[string]mirrorImageFacts{"a": {mode: rbd.ImageMirrorModeSnapshot, primary: true}}
	var out cephcontract.RBDMirrorNamespace
	addMirrorRow(&out, 10, item("a"), modes)
	addMirrorRow(&out, 10, item("new"), modes)
	require.Len(t, out.Images, 1)
	require.Equal(t, "img-a", out.Images[0].Name)
	addMirrorRow(&out, 1, item("a"), modes)
	require.Len(t, out.Images, 1, "the namespace limit still applies")
}
