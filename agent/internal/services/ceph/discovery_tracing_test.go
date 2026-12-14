package ceph

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestDiscoveryTracingKeepsCyclesSeparateAndPrivate(t *testing.T) {
	deps := newTestDependencies()

	oldProvider := otel.GetTracerProvider()
	defer otel.SetTracerProvider(oldProvider)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(context.Background())
	otel.SetTracerProvider(provider)
	info := readyConnInfo("private-namespace")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	mock.rbdSnapsErr = errors.New("private-native-error")
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	collector := collectorFor(mgrWithConnInfoDeps(deps, info), nil, time.Second)
	defer collector.CloseConnections(context.Background())
	// spansUnder returns the spans that ended since before, checking that the
	// last one is the root, named root and the child of parent, that every
	// other one is its child, and that none carries a secret.
	spansUnder := func(before int, root string, parent trace.Span) map[string]sdktrace.ReadOnlySpan {
		t.Helper()
		spans := recorder.Ended()[before:]
		require.NotEmpty(t, spans)
		top := spans[len(spans)-1]
		require.Equal(t, root, top.Name())
		require.Equal(t, parent.SpanContext().SpanID(), top.Parent().SpanID())
		found := map[string]sdktrace.ReadOnlySpan{}
		for _, span := range spans {
			found[span.Name()] = span
			if span != top {
				require.Equal(t, top.SpanContext().SpanID(), span.Parent().SpanID())
			}
			require.Equal(t, parent.SpanContext().TraceID(), span.SpanContext().TraceID())
			require.Empty(t, span.Events())
			rendered := fmt.Sprintf("%s %v %v", span.Name(), span.Attributes(), span.Status())
			for _, secret := range []string{"private-namespace", "private-native-error", info.SecretKey} {
				require.NotContains(t, rendered, secret)
			}
		}
		return found
	}
	for cycle := 0; cycle < 2; cycle++ {
		before := len(recorder.Ended())
		ctx, parent := provider.Tracer("test").Start(context.Background(), "discovery.cycle")
		_, err := collector.Collect(ctx, info.Namespace)
		require.NoError(t, err) // Optional native failures do not change collection semantics.
		found := spansUnder(before, "ceph.discovery.collect", parent)
		require.Greater(t, len(found), 3)
		for _, name := range []string{"connection", "mon", "rbd_inventory"} {
			require.Contains(t, found, "ceph.discovery."+name)
		}

		// The snapshot walk runs in its own loop, under its own span; its
		// failed pool listing is retried once the round's backoff passed.
		collector.inventoryMu.Lock()
		if st := collector.inventories[info.Namespace]; st != nil {
			st.retryAt = time.Time{}
		}
		collector.inventoryMu.Unlock()
		before = len(recorder.Ended())
		collector.walkSnapshots(ctx, info.Namespace)
		found = spansUnder(before, "ceph.discovery.snapshot_walk", parent)
		if cycle == 0 {
			require.Contains(t, found, "ceph.discovery.mon", "a new walk lists the pools and filesystems")
		}
		require.Contains(t, found, "ceph.discovery.rbd_snapshots")
		require.Equal(t, codes.Error, found["ceph.discovery.rbd_snapshots"].Status().Code)
		require.Equal(t, codes.Error, found["ceph.discovery.snapshot_walk"].Status().Code)
		parent.End()
	}
	require.IsType(t, mock, collector.conns[info.Namespace].client, "the cached client must not retain a trace context")
}
