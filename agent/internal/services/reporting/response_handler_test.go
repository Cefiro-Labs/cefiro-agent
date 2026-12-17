package reporting

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func testResponseHandler(t *testing.T) *ResponseHandler {
	t.Helper()
	eh := agenterrors.NewErrorHandler(slog.Default())
	return NewResponseHandler(slog.Default(), eh)
}

func TestResponseHandler_HandleResponses_EOFTriggersCallback(t *testing.T) {
	synctest.Test(t, testResponseHandlerHandleResponsesEOFTriggersCallback)
}

func testResponseHandlerHandleResponsesEOFTriggersCallback(t *testing.T) {
	rh := testResponseHandler(t)
	var called atomic.Bool
	rh.SetStreamErrorCallback(func(error) { called.Store(true) })

	stream := &mockReportChangesStream{recvErr: io.EOF}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go rh.HandleResponses(ctx, stream)
	synctest.Wait() // the handler has seen the error and returned
	require.True(t, called.Load())
}

// Every receipt status the API sends (agentwire.Status*) is a known one: a
// rejected receipt is not warned as unknown, since its send fails and logs the
// reason at Error (agent-kinds-and-outbox criterion 22). The capabilities are
// the opening's (acceptReportProtocol), which the API sends once before this
// reader starts: here they are unknown, like "error", which only an old proto
// comment named and no API sends, or any other value. A policy_rejected
// receipt is a counted drop, warned at most once a minute: its level depends
// on LogDrop's process-wide budget, which TestCountDropLogsAtMostOncePerInterval
// proves.
func TestResponseHandler_ProcessResponseKnowsEveryAPIStatus(t *testing.T) {
	for _, tc := range []struct {
		status string
		levels []string
	}{
		{agentwire.StatusCapabilities, []string{"WARN"}},
		{agentwire.StatusAck, []string{"DEBUG"}},
		{agentwire.StatusRejected, []string{"DEBUG"}},
		{agentwire.StatusPolicyRejected, []string{"WARN", "DEBUG"}},
		{"error", []string{"WARN"}},
		{"weird", []string{"WARN"}},
	} {
		var logged bytes.Buffer
		rh := testResponseHandler(t)
		rh.logger = slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
		rh.processResponse(&v1.ChangeResponse{Status: tc.status, Message: "m"})
		var levels []string
		unknown := false
		for _, line := range bytes.Split(bytes.TrimSpace(logged.Bytes()), []byte("\n")) {
			if len(line) == 0 {
				continue
			}
			var record struct{ Level, Msg string }
			require.NoError(t, json.Unmarshal(line, &record))
			if record.Msg == "Received response from server" {
				continue
			}
			levels = append(levels, record.Level)
			unknown = unknown || record.Msg == "Received unknown response status"
		}
		require.Len(t, levels, 1, tc.status)
		require.Contains(t, tc.levels, levels[0], tc.status)
		require.Equal(t, tc.status == agentwire.StatusCapabilities || tc.status == "error" || tc.status == "weird", unknown, tc.status)
	}
	testResponseHandler(t).processResponse(nil)
}

func TestResponseHandler_HandleResponses_NonEOFErrorPath(t *testing.T) {
	synctest.Test(t, testResponseHandlerHandleResponsesNonEOFErrorPath)
}

func testResponseHandlerHandleResponsesNonEOFErrorPath(t *testing.T) {
	rh := testResponseHandler(t)
	var logged bytes.Buffer
	rh.logger = slog.New(slog.NewJSONHandler(&logged, nil))
	var called atomic.Bool
	rh.SetStreamErrorCallback(func(error) { called.Store(true) })
	stream := &mockReportChangesStream{recvErr: status.Error(codes.Internal, "boom")}
	go rh.HandleResponses(context.Background(), stream)
	synctest.Wait() // the handler has seen the error and returned
	require.True(t, called.Load())
	require.Contains(t, logged.String(), `"level":"ERROR"`, "an unexpected receive error is an error")
}

func TestResponseHandler_HandleResponses_UnavailableUsesWarnPath(t *testing.T) {
	synctest.Test(t, testResponseHandlerHandleResponsesUnavailableUsesWarnPath)
}

func testResponseHandlerHandleResponsesUnavailableUsesWarnPath(t *testing.T) {
	rh := testResponseHandler(t)
	var logged bytes.Buffer
	rh.logger = slog.New(slog.NewJSONHandler(&logged, nil))
	var called atomic.Bool
	rh.SetStreamErrorCallback(func(error) { called.Store(true) })
	stream := &mockReportChangesStream{recvErr: status.Error(codes.Unavailable, "eof")}
	go rh.HandleResponses(context.Background(), stream)
	synctest.Wait() // the handler has seen the error and returned
	require.True(t, called.Load())
	require.Contains(t, logged.String(), `"level":"WARN"`, "an expected disconnect is a warning")
	require.NotContains(t, logged.String(), `"level":"ERROR"`)
}

func TestResponseHandler_ContextCancelled(t *testing.T) {
	synctest.Test(t, testResponseHandlerContextCancelled)
}

func testResponseHandlerContextCancelled(t *testing.T) {
	rh := testResponseHandler(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stream := &mockReportChangesStream{recvCh: make(chan *v1.ChangeResponse)}
	done := make(chan struct{})
	go func() { rh.HandleResponses(ctx, stream); close(done) }()
	synctest.Wait()
	select {
	case <-done:
	default:
		t.Fatal("the handler is still running after its context was cancelled")
	}
}

// panickingResponseStream runs before (when set) and then panics in Recv.
type panickingResponseStream struct {
	v1.AgentCommand_ReportChangesClient
	before func()
}

func (s panickingResponseStream) Recv() (*v1.ChangeResponse, error) {
	if s.before != nil {
		s.before()
	}
	panic("response reader bug")
}

// A recovered panic in the ReportChanges reader hands the stream to the
// reconnector like a receive error; returning quietly left the stream open,
// kept alive by the send worker, with nobody reading the API's
// acknowledgements. A retired generation's reader stays quiet
// (agent-connection criterion 43).
func TestResponseHandlerPanicReportsStreamError(t *testing.T) {
	rh := testResponseHandler(t)
	var reported []error
	rh.SetStreamErrorCallback(func(err error) { reported = append(reported, err) })

	rh.HandleResponses(context.Background(), panickingResponseStream{})
	require.Len(t, reported, 1, "a reader panic must reach the reconnector exactly once")
	require.ErrorContains(t, reported[0], "panicked")

	reported = nil
	ctx, cancel := context.WithCancel(context.Background())
	rh.HandleResponses(ctx, panickingResponseStream{before: cancel})
	require.Empty(t, reported, "a retired reader's panic must not reconnect the replacement")
}

// The end of a stream the ordered shutdown half-closed is the shutdown's: the
// reader leaves without reporting a stream error, so nothing reconnects.
func TestResponseHandler_StreamEndedForShutdownDoesNotReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rh := testResponseHandler(t)
		var called atomic.Bool
		rh.SetStreamErrorCallback(func(error) { called.Store(true) })
		rh.streamEnding = func() bool { return true }
		go rh.HandleResponses(context.Background(), &mockReportChangesStream{recvErr: io.EOF})
		synctest.Wait()
		require.False(t, called.Load())
	})
}
