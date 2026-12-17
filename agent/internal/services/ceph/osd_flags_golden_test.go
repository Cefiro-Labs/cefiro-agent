package ceph

import (
	"maps"
	"slices"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/specgolden"
)

// The cluster-wide OSD flags the agent lets an operator toggle, as a golden
// the API reads to require its toggleable flags to be among them
// (docs/specs/ceph-admin-operations.md, criterion 61).
func TestAllowedOSDFlagsGolden(t *testing.T) {
	specgolden.Check(t, "allowed_osd_flags.json", slices.Sorted(maps.Keys(allowedOSDFlags)))
}
