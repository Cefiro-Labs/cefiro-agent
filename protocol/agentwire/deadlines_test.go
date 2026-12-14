package agentwire

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The API gives up first, so an abandoned agent handler is always reported to
// the user as an unknown outcome, never as a definite agent error. A
// Kubernetes write's own budget ends before the API's default wait, so the
// API gets that write's answer instead of recording unknown.
func TestAPICommandWaitEndsBeforeAgentAbandonsHandler(t *testing.T) {
	require.Positive(t, DefaultCommandWait)
	require.LessOrEqual(t, DefaultCommandWait, MaxCommandWait)
	require.Less(t, MaxCommandWait, AgentHandlerTimeout)
	require.Less(t, AgentKubernetesWriteTimeout, DefaultCommandWait)
}
