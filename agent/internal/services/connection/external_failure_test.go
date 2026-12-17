package connection

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Spec: agent-connection.md criterion 17 and Error classification. Whatever
// the API answered is remote, any gRPC status (its Internal, Unknown, Aborted,
// DataLoss and Canceled included): a restart of the agent cannot repair the server, so neither
// stream's failure restarts it. A failure the agent detected in itself still
// does, and a remote failure on one stream does not mask it on the other.
func TestExternalFailuresNeverRestartEitherChannel(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Unauthenticated, codes.PermissionDenied, codes.AlreadyExists,
		codes.ResourceExhausted, codes.FailedPrecondition, codes.Unimplemented, codes.Internal, codes.Unknown, codes.Aborted, codes.DataLoss,
		codes.Canceled, codes.InvalidArgument, codes.NotFound, codes.OutOfRange} {
		t.Run(code.String(), func(t *testing.T) {
			cm := createTestConnectionMonitor()
			remote := probe{err: status.Error(code, "remote rejection")}
			old := time.Now().Add(-time.Hour)
			cm.SetServices(remote, remote)
			require.False(t, cm.decides(false, 100, old, true, 0, old))
			require.False(t, cm.decides(true, 0, old, false, 100, old))
			require.False(t, cm.decides(false, 100, old, false, 100, old))
			// An external fault in one channel must not mask an internal fault in the other.
			cm.SetServices(remote, probe{err: agenterrors.LocalFailure(status.Error(codes.DeadlineExceeded, "command stream receive progress timed out"))})
			require.True(t, cm.decides(false, 100, old, false, 100, old))

			// Spec: agent-connection.md criterion 17. That restart names the
			// stream whose failure decided it: the report stream, never both.
			reason, label := mixedFailureReboot(t, status.Error(code, "remote rejection"))
			require.Equal(t, "report_changes_down", label)
			require.Contains(t, reason, "ReportChanges")
			require.NotContains(t, reason, "CommandStream")
		})
	}
}

// Spec: agent-connection.md criterion 17. An identity conflict is a remote
// failure: whichever stream the API refuses with AlreadyExists, a health check
// long past the failure threshold does not restart the agent. The monitor
// reads the conflict from the very service whose health it checks, as
// cmd/server wires it, so no second predicate is needed for it.
func TestIdentityConflictOnEitherStreamNeverReboots(t *testing.T) {
	conflict := status.Error(codes.AlreadyExists, "agent identity belongs to another live instance")
	for _, stream := range []string{"command_stream", "report_changes"} {
		t.Run(stream, func(t *testing.T) {
			require.True(t, rebootsOnSustainedFailure(t, stream == "command_stream", errors.New("receive commands panic: boom")),
				"control: an internal failure past the threshold restarts the agent")
			require.False(t, rebootsOnSustainedFailure(t, stream == "command_stream", conflict),
				"an identity conflict restarted the agent")
		})
	}
}

// rebootsOnSustainedFailure runs one health check with one stream down for
// downErr, an hour past the threshold, and the other stream healthy, and
// reports whether the monitor asked for an ordered reboot.
func rebootsOnSustainedFailure(t *testing.T, commandFails bool, downErr error) bool {
	t.Helper()
	cm := createTestConnectionMonitor()
	failing, healthy := probe{err: downErr}, probe{healthy: true}
	state := cm.reportChanges
	if commandFails {
		cm.SetServices(failing, healthy)
		state = cm.commandStream
	} else {
		cm.SetServices(healthy, failing)
	}
	rebooted := false
	cm.SetRebootCallback(func(string) { rebooted = true })
	cm.observeCommandStream(context.Background(), true, time.Time{})
	cm.observeReportChanges(context.Background(), true, time.Time{})
	cm.performHealthCheck(context.Background()) // the failing stream goes down
	state.mu.Lock()
	require.False(t, state.Connected, "the failing stream was not marked down")
	state.FailureCount, state.LastFailure = 100, time.Now().Add(-time.Hour)
	state.mu.Unlock()
	cm.performHealthCheck(context.Background())
	return rebooted
}

// mixedFailureReboot runs one health check with the command stream down for
// remoteErr and the report stream down for an internal error, both long past
// the threshold, and returns the reboot reason and its metric label.
func mixedFailureReboot(t *testing.T, remoteErr error) (string, string) {
	t.Helper()
	collector, g := metricstest.New(t)
	cm := NewConnectionMonitor(slog.New(slog.NewTextHandler(io.Discard, nil)), config.ConnectionMonitorConfig{}, nil, collector)
	cm.SetServices(probe{err: remoteErr}, probe{err: errors.New("reconnection panic: boom")})
	var reason string
	cm.SetRebootCallback(func(r string) { reason = r })
	cm.observeCommandStream(context.Background(), false, time.Time{})
	cm.observeReportChanges(context.Background(), false, time.Time{})
	old := time.Now().Add(-time.Hour)
	for _, s := range []*ConnectionState{cm.commandStream, cm.reportChanges} {
		s.mu.Lock()
		s.FailureCount, s.LastFailure = 100, old
		s.mu.Unlock()
	}
	cm.performHealthCheck(context.Background())
	require.NotEmpty(t, reason, "the internal report stream failure did not restart the agent")

	var labels []string
	for _, series := range g.Series("cefiro_storage_agent_connection_reboot_triggers_total") {
		labels = append(labels, series.Labels["reason"])
	}
	require.Len(t, labels, 1)
	return reason, labels[0]
}
