package commandstream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
)

// docs/specs/mirroring.md criterion 7: the agent advertises ceph-mirroring-v1
// because its full scan lists CephRBDMirror and CephFilesystemMirror and its
// Ceph collection table holds the ceph_mirroring resource the automatic
// collector's mirroring loop fills. The capability is in the stream's opening
// header, since the API reads it before it reads the first report.
func TestCephMirroringCapabilityRequiresScanAndCollection(t *testing.T) {
	scanned := map[string]bool{}
	for _, gvk := range eventbased.ScannedKinds() {
		scanned[gvk.Group+"/"+gvk.Kind] = true
	}
	for _, kind := range []string{agentwire.CephRBDMirrorKind, agentwire.CephFilesystemMirrorKind} {
		require.True(t, scanned["ceph.rook.io/"+kind], "the full scan must list %s", kind)
	}
	resource, ok := agentwire.LookupRadosResource(mirroring.ObservationKind)
	require.True(t, ok, "the collector's resource table must hold %s", mirroring.ObservationKind)
	require.Equal(t, mirroring.ObservationKind, resource.Kind)
	require.True(t, resource.Optional, "a failed mirroring read must not make a full scan partial")

	md, ok := metadata.FromOutgoingContext(commandStreamContext(context.Background()))
	require.True(t, ok)
	require.Contains(t, md.Get(agentwire.CommandCapabilitiesHeader), mirroring.CapabilityObservation)
	require.Contains(t, staticCapabilities, mirroring.CapabilityObservation)
}
