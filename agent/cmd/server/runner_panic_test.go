package main

import (
	"context"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A panic in the run loop must be RECORDED and SURFACED, not swallowed.
//
// Two bugs live here historically. The original `defer func(){ RecoverPanic() }()`
// was inert, because recover() only returns the panic value when called by the
// deferred function itself — so panics killed the process unrecorded. Recovering
// them without returning an error is just as wrong the other way: Run's result
// drives runMain, so a swallowed panic reports "Agent shut down gracefully" and
// exits 0 for what is a crash.
func TestRun_PanicIsRecoveredAndReturnedAsError(t *testing.T) {
	panics := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
	a := newTestAgent(t, withDependencies(func(deps *agentDependencies) {
		deps.runAPIConnect = func(*Agent, context.Context) error {
			panic("boom in the dial path")
		}
	}))

	err := a.Run(context.Background())

	require.Error(t, err, "a panic must not read as a clean shutdown")
	assert.Contains(t, err.Error(), "panic in agent run loop")
	assert.Contains(t, err.Error(), "boom in the dial path")
	assert.EqualValues(t, 1, panics.Added("component", "agent", "operation", "run"), "the panic is counted")
	// Run's error drives the exit: a run failure is exit 1, never a clean 0.
	assert.Equal(t, exitOutcome{code: exitCodeFailure, reason: exitRunFailed, detail: err.Error()}, classifyExit(nil, err, nil))
}
