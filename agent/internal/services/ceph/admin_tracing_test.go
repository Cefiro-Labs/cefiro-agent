package ceph

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type adminTracingCase struct {
	name, operation, child             string
	connectFail, nativeFail, guardFail bool
}

func TestAdminTracingNestsNativeCallsWithoutSensitiveData(t *testing.T) {
	deps := newTestDependencies()

	oldProvider := otel.GetTracerProvider()
	defer otel.SetTracerProvider(oldProvider)
	for _, tc := range []adminTracingCase{
		{"mon", "osd_set_flag", "ceph.command", false, false, false},
		{"mgr", "balancer_on", "ceph.command", false, false, false},
		{"native", "rbd_trash_purge", "ceph.native", false, false, false},
		{"connect error", "osd_set_flag", "", true, false, false},
		{"native error", "rbd_trash_purge", "ceph.native", false, true, false},
		{"guard refusal", "rbd_trash_purge", "", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runAdminTracingCase(t, deps, tc)
		})
	}
}

func runAdminTracingCase(t *testing.T, deps *testDependencies, tc adminTracingCase) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(context.Background())
	otel.SetTracerProvider(provider)
	info := readyConnInfo("private-namespace")
	mock := newMockCephClient(info)
	configureAdminTracingFailure(mock, tc)
	mock.monByPrefix["fsid"] = fsidReply(testFSID)
	if tc.guardFail {
		mock.monByPrefix["fsid"] = fsidReply("11111111-2222-4333-8444-555555555555")
	}
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	ctx, parent := provider.Tracer("test").Start(context.Background(), "agent.execute")
	defer parent.End()
	_, _, err := adminFor(mgrWithConnInfoDeps(deps, info)).ExecuteBoundAdminCommand(ctx, info.Namespace, tc.operation, map[string]string{"flag": "noout", "pool": "private-pool"}, testFSID)
	require.Equal(t, tc.connectFail || tc.nativeFail || tc.guardFail, err != nil)
	assertAdminTracingSpans(t, recorder.Ended(), parent, tc)
}

func configureAdminTracingFailure(mock *mockCephClient, tc adminTracingCase) {
	if tc.connectFail {
		mock.connectErr = errors.New("private-connection-secret")
	}
	if tc.nativeFail {
		mock.trashErr = errors.New("private-native-error")
	}
}

func assertAdminTracingSpans(t *testing.T, spans []sdktrace.ReadOnlySpan, parent trace.Span, tc adminTracingCase) {
	t.Helper()
	// connect, the operation's own call, admin; a refused connect or guard
	// ends before the operation's call.
	expected := 3
	if tc.connectFail || tc.guardFail {
		expected = 2
	}
	require.Len(t, spans, expected)
	admin := spans[len(spans)-1]
	require.Equal(t, "ceph.admin", admin.Name())
	require.Equal(t, parent.SpanContext().SpanID(), admin.Parent().SpanID())
	require.Equal(t, "ceph.connect", spans[0].Name())
	if tc.child != "" {
		require.Equal(t, tc.child, spans[1].Name())
	}
	if tc.connectFail || tc.nativeFail || tc.guardFail {
		require.Equal(t, codes.Error, admin.Status().Code)
	}
	if tc.connectFail || tc.nativeFail {
		require.Equal(t, codes.Error, spans[len(spans)-2].Status().Code)
	}
	for index, span := range spans {
		assertAdminTracingSpan(t, span, parent, admin, index < len(spans)-1)
	}
}

func assertAdminTracingSpan(t *testing.T, span sdktrace.ReadOnlySpan, parent trace.Span, admin sdktrace.ReadOnlySpan, child bool) {
	t.Helper()
	require.Equal(t, parent.SpanContext().TraceID(), span.SpanContext().TraceID())
	if child {
		require.Equal(t, admin.SpanContext().SpanID(), span.Parent().SpanID())
	}
	require.Empty(t, span.Events())
	rendered := fmt.Sprintf("%s %v %v", span.Name(), span.Attributes(), span.Status())
	for _, secret := range []string{"private-namespace", "private-pool", "private-connection-secret", "private-native-error"} {
		require.NotContains(t, rendered, secret)
	}
}
