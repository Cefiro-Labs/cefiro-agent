package main

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

// closed reports whether ch is closed, without waiting.
func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Spec: agent-connection.md lifecycle step 5 and criterion 36. The Ceph stack
// starts before the dial, and once the dial succeeded the transport
// supervision, both streams and the connection monitor start without waiting
// for the report stream's initial full scan, which can last up to
// discovery.full_scan_timeout: the discoverer runs it in the background once
// the report stream is up. The session used to start the Ceph stack and the
// supervision only once the scan finished: until then every Ceph command
// found no connection material and a rotated certificate went unnoticed.
func TestCephStackStartsWhileInitialScanRuns(t *testing.T) {
	api := &shutdownAPI{ready: make(chan struct{})}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, api)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })

	scanning, releaseScan := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseScan) }) }
	t.Cleanup(release)
	var scanOnce sync.Once
	rm := newFakeResourceManagerForCeph(t, func(c *fake.FakeDynamicClient) {
		c.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
			scanOnce.Do(func() { close(scanning) })
			<-releaseScan // The initial full scan is still reading the cluster.
			return false, nil, nil
		})
	})

	cephStarted, supervising, monitorStarted := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var cephBeforeDial atomic.Bool
	a := newTestAgent(t, withInMemoryAPI(listener), withResourceManager(rm),
		withConfig(func(cfg *config.Config) { cfg.ConnectionMonitor.Enabled = true }),
		withDependencies(func(deps *agentDependencies) {
			dial := deps.runAPIConnect
			deps.runAPIConnect = func(a *Agent, ctx context.Context) error {
				cephBeforeDial.Store(closed(cephStarted))
				return dial(a, ctx)
			}
			deps.waitForConnectionLossFn = func(_ *Agent, ctx context.Context, _ *grpc.ClientConn) {
				close(supervising)
				<-ctx.Done()
			}
			deps.connectionMonitorStartFn = func(*Agent, context.Context) error { close(monitorStarted); return nil }
		}))
	a.cephStack = startableGroup(&stubComponent{name: "ceph_conn_manager", start: func(context.Context) error {
		close(cephStarted)
		return nil
	}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	defer func() {
		release()
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after the run context ended")
		}
		_ = a.Shutdown(context.Background())
	}()

	select {
	case <-scanning:
	case <-time.After(10 * time.Second):
		t.Fatal("the report stream's initial full scan never started")
	}
	require.True(t, cephBeforeDial.Load(), "the Ceph stack waits for the API dial")
	require.Eventually(t, func() bool { return closed(supervising) && closed(monitorStarted) }, 10*time.Second, 10*time.Millisecond,
		"the transport supervision or the connection monitor waits for the initial full scan")
}
