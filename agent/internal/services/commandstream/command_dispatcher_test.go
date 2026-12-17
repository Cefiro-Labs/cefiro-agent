package commandstream

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A payload no handler takes is refused before anything ran, so the result
// says the mutation did not start (agent-mutation-lifecycle criterion 37).
// Past the policy gate, a command of unknown effect, one without a payload,
// is refused by the write scope (kubernetes-writes criterion 61); a payload
// the dispatcher has no case for (a ping, which the stream reader answers
// before the dispatcher) reaches its default.
func TestDispatch_UnknownCommandReturnsError(t *testing.T) {
	cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))

	for want, cmd := range map[string]*v1.Command{
		"no write-scope rule":      {Id: "cmd-unknown"},
		"unsupported command type": {Id: "cmd-unknown", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}},
	} {
		result := cd.dispatch(context.Background(), cmd)

		require.Equal(t, "cmd-unknown", result.GetCommandId())
		require.Contains(t, result.GetErrorResponse().GetError(), want)
		require.True(t, result.GetMutationNotStarted(), "a payload with no handler ran nothing")
	}
}

func TestHandleShutdownNotification_UsesCallback(t *testing.T) {
	cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	var called atomic.Bool
	cd.shutdown.restart = func(reason string) {
		called.Store(true)
		assert.Equal(t, "rolling", reason, "the API's reason, without a prefix the exit reason already carries")
	}

	result := cd.HandleShutdownNotification("shut-1", &v1.ShutdownNotification{
		Reason:             "rolling",
		GracePeriodSeconds: 0,
	})
	require.NotNil(t, result.GetShutdownAcknowledgment())

	require.Eventually(t, func() bool { return called.Load() }, 2*time.Second, 10*time.Millisecond)
}

// A nil inner message must produce the same clean error every sibling handler
// returns, not a recovered panic — and must never fire the shutdown callback.
func TestHandleShutdownNotification_NilRequest(t *testing.T) {
	cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	var called atomic.Bool
	cd.shutdown.restart = func(string) { called.Store(true) }

	result := cd.HandleShutdownNotification("shut-nil", nil)
	require.NotNil(t, result.GetErrorResponse())
	assert.Equal(t, "shut-nil", result.CommandId)
	assert.Nil(t, result.GetShutdownAcknowledgment())
	assert.False(t, called.Load())
}

// An ApplyYaml dispatch must queue an immediate discovery full scan so the
// freshly installed resources surface without waiting for a watcher match.
func TestDispatchApplyYaml_TriggersFullScan(t *testing.T) {
	cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	triggered := 0
	cd.hooks.FullScanTrigger = func() bool { triggered++; return true }

	res := cd.DispatchApplyYaml(context.Background(), "apply-1", &v1.ApplyYamlRequest{})
	require.NotNil(t, res)
	assert.Equal(t, 1, triggered, "full scan trigger should fire after an apply, even a failed one")
}

func TestGuardedDeleteRequiresIdentityAndAdvertisesCapability(t *testing.T) {
	cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	// Criterion 7: a guarded delete without an expected UID (or without a
	// resource) is refused as not started, before any call.
	for _, request := range []*v1.GuardedDeleteResourceRequest{nil, {Resource: &v1.DeleteResourceRequest{Kind: "Pod", Name: "p"}}} {
		res := cd.dispatch(context.Background(), &v1.Command{Id: "guarded", Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: request}})
		require.NotNil(t, res.GetErrorResponse())
		require.True(t, res.GetMutationNotStarted())
	}
	res := cd.dispatch(context.Background(), &v1.Command{Id: "guarded", Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{Resource: &v1.DeleteResourceRequest{Kind: "Pod", Namespace: "apps", Name: "p"}}}})
	require.Contains(t, res.GetErrorResponse().GetError(), "UID", "the handler, not the dispatcher, reports the missing UID")
	require.True(t, res.GetMutationNotStarted())
	res = cd.dispatch(context.Background(), &v1.Command{Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}})
	require.Contains(t, res.GetCapabilitiesResponse().GetCapabilities(), v1.CapabilityDeleteIfUID)
}

func TestDispatch_HandlerPanicRecovered(t *testing.T) {
	cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), panicResourceManager{}, nil, nil, newRunContext(context.Background())))
	cmd := &v1.Command{
		Id:      "panic-cmd",
		Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: &v1.ListResourcesRequest{Group: "apps", ApiVersion: "v1", Kind: "Deployment"}},
	}
	result := cd.Dispatch(cmd)
	require.NotNil(t, result.GetErrorResponse())
	assert.Contains(t, result.GetErrorResponse().GetError(), "panic")
}

func TestHandleShutdownNotification_GracePeriodAndNoCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
		var restarts atomic.Int32
		cd.shutdown.restart = func(string) { restarts.Add(1) }

		result := cd.HandleShutdownNotification("shut-grace", &v1.ShutdownNotification{
			Reason:             "deploy",
			GracePeriodSeconds: 1,
		})
		require.NotNil(t, result.GetShutdownAcknowledgment())

		synctest.Wait()
		require.Zero(t, restarts.Load(), "the agent must not restart before the grace period")
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 1, restarts.Load())

		// A dispatcher built outside NewService has no callback: it logs and
		// the agent keeps running. Nothing in the package exits the process.
		bare := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
		require.NotNil(t, bare.HandleShutdownNotification("shut-bare", &v1.ShutdownNotification{Reason: "deploy"}).GetShutdownAcknowledgment())
		synctest.Wait()
	})
}
