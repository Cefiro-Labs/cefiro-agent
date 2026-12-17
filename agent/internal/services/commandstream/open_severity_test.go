package commandstream

import (
	"context"
	"io"
	"testing"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// createStream is the reconnector's Reestablish: during an API outage it runs
// up to 16 times a round, and the reconnector already logs a warning per failed
// attempt (and its retry metrics count it). An expected disconnect (Unavailable,
// EOF) is therefore a WARN line, without the high-severity handler and its
// stack trace, as SendResult and the result lane already do; only an unexpected
// failure (identity conflict, Unauthenticated, internal) stays high.
func TestCreateStreamExpectedDisconnectIsNotHighSeverity(t *testing.T) {
	verdictAfterEOF := func(verdict error) v1.AgentCommandClient {
		return &mockAgentCommandClient{stream: &bidirectionalCommandStream{sendErr: io.EOF, failsLeft: -1, recvErr: verdict}}
	}
	for _, tc := range []struct {
		name   string
		client v1.AgentCommandClient
		high   int64
	}{
		{"open finds the API unavailable", &mockAgentCommandClient{streamErr: status.Error(codes.Unavailable, "connection refused")}, 0},
		{"the server drains the new stream", verdictAfterEOF(status.Error(codes.Unavailable, "server shutting down")), 0},
		{"the server closes the new stream", verdictAfterEOF(io.EOF), 0},
		{"open is unauthenticated", &mockAgentCommandClient{streamErr: status.Error(codes.Unauthenticated, "token rejected")}, 1},
		{"another instance holds the identity", verdictAfterEOF(status.Error(codes.AlreadyExists, "identity in use")), 1},
		{"open fails internally", &mockAgentCommandClient{streamErr: status.Error(codes.Internal, "boom")}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := metricstest.Default(t).Watch("cefiro_storage_agent_errors_total")
			eh := agenterrors.NewErrorHandler(discardLogger())
			sm := NewStreamManager(discardLogger(), tc.client, eh, nil, newRunContext(context.Background()), time.Second, commandQueues{})

			require.Error(t, sm.createStream(sm.run.get()))

			counts := streamManagerErrorsBySeverity(t, reader)
			assert.Equal(t, tc.high, counts[agenterrors.SeverityHigh.String()], "high-severity errors: %v", counts)
			assert.Zero(t, counts[agenterrors.SeverityCritical.String()], "critical errors: %v", counts)
		})
	}
}

// streamManagerErrorsBySeverity is what the stream manager added to
// cefiro_storage_agent_errors_total, by severity.
func streamManagerErrorsBySeverity(t *testing.T, errs *metricstest.Delta) map[string]int64 {
	t.Helper()
	counts := map[string]int64{}
	for _, severity := range []agenterrors.ErrorSeverity{agenterrors.SeverityMedium, agenterrors.SeverityHigh, agenterrors.SeverityCritical} {
		counts[severity.String()] = int64(errs.Added("component", "stream_manager", "severity", severity.String()))
	}
	return counts
}
