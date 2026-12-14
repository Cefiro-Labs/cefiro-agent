package health

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// snapshotTokens has no GetToken: the checker's dependency is the token
// status alone (auth.TokenStatus), so by its type a health check cannot
// request OAuth (docs/operations/agents/durability-and-rollout.md).
type snapshotTokens struct{}

func (snapshotTokens) CachedToken() (string, error) { return "cached-valid-token", nil }
func (snapshotTokens) CredentialsRejected() bool    { return false }

func TestTokenHealthReadsSnapshotWithoutOAuth(t *testing.T) {
	result := NewTokenManagerHealthChecker(snapshotTokens{}).CheckHealth(t.Context())
	require.Equal(t, HealthStatusHealthy, result.Status)
}

type rejectedTokens struct{}

func (rejectedTokens) CachedToken() (string, error) {
	return "", errors.New("agent credentials rejected by the token endpoint (HTTP 401)")
}
func (rejectedTokens) CredentialsRejected() bool { return true }

// Spec: docs/specs/agent-connection.md, credential rotation. Readiness names a
// rejected client instead of a generic token failure.
func TestTokenHealthReportsRejectedCredentials(t *testing.T) {
	result := NewTokenManagerHealthChecker(rejectedTokens{}).CheckHealth(t.Context())
	require.Equal(t, HealthStatusUnhealthy, result.Status)
	require.Equal(t, true, result.Details["credentials_rejected"])
	require.Contains(t, result.Message, "credentials rejected")
}
