package commandstream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"
)

// docs/specs/workload-performance.md criterion 10: every build runs the
// workload performance sampler, so the agent advertises workload-performance-v1
// statically, in the capabilities answer and in the stream's opening header,
// which the API reads at stream open to tell an older agent from one with no
// sample.
func TestWorkloadPerformanceCapabilityIsAdvertised(t *testing.T) {
	require.Contains(t, staticCapabilities, workloadperf.Capability)
	require.Contains(t, capabilitiesInHeader, workloadperf.Capability)
	md, ok := metadata.FromOutgoingContext(commandStreamContext(context.Background()))
	require.True(t, ok)
	require.Contains(t, md.Get(agentwire.CommandCapabilitiesHeader), workloadperf.Capability)

	d := NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(context.Background()))
	answer := d.capabilitiesResult(context.Background(), "cmd-1").GetCapabilitiesResponse()
	require.NotNil(t, answer)
	require.Contains(t, answer.GetCapabilities(), workloadperf.Capability)
}
