package agentwire

import (
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/specgolden"

	"github.com/stretchr/testify/require"
)

// TestKindCatalogGolden pins every kind with its sources and durability. It
// was recorded from the hand-written catalog, before the RADOS kinds were
// derived from the resource table, so the derivation cannot change the
// catalog.
func TestKindCatalogGolden(t *testing.T) {
	got := map[string][2]uint8{}
	for _, spec := range Kinds() {
		got[spec.Kind] = [2]uint8{uint8(spec.Sources), uint8(spec.Durability)}
	}
	specgolden.Check(t, "kinds_golden.json", got)
	require.Len(t, Kinds(), len(got))
}
