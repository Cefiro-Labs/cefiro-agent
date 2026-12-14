package main

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// A transport failing on its certificate is probed for the failure exit only
// once connection_grace_period has passed. The runner reads the validated
// value: a 0 is the configuration's 90s default (TestZeroMeansDeclaredDefault).
func TestWaitForConnectionLoss_GracePeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := cloneAgentDependencies(defaultAgentDependencies())
		deps.connectionLossGetState = func(*grpc.ClientConn) connectivity.State { return connectivity.TransientFailure }
		deps.connectionLossNudgeConnect = func(*grpc.ClientConn) {}
		var probedAt time.Time
		deps.connectionLossLastError = func(context.Context, *grpc.ClientConn) (string, bool) {
			probedAt = time.Now()
			return "x509: certificate signed by unknown authority", true
		}
		cfg := minimalTestConfig()
		cfg.ConnectionGracePeriod = 90 * time.Second
		a := &Agent{dependencies: deps, config: cfg, logger: testLogger()}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()

		start := time.Now()
		a.waitForConnectionLoss(ctx, nil)
		require.NotNil(t, a.requestedExit(), "the failure exit was requested")
		assert.GreaterOrEqual(t, probedAt.Sub(start), 90*time.Second, "never before the grace period")
		assert.Less(t, probedAt.Sub(start), 90*time.Second+2*deps.connectionLossPollInterval)
	})
}
