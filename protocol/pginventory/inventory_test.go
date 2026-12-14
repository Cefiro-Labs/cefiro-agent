package pginventory

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPGSeverityExactTokens(t *testing.T) {
	for state, want := range map[string]string{"active+clean": "healthy", "active+clean+scrubbing": "healthy", "inactive": "critical", "active+undersized+degraded": "warning", "active+inconsistent": "critical", "active+recovering": "warning", "activating": "unknown"} {
		require.Equal(t, want, Severity(state), state)
	}
}
