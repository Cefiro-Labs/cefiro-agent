package ceph

// Tests for docs/specs/ceph-admin-operations.md criteria 18 and 19.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"

	"github.com/stretchr/testify/require"
)

func requireOutcomeUnknown(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.Contains(t, err.Error(), "outcome is unknown")
	require.NotContains(t, strings.ToLower(err.Error()), "retry")
	require.False(t, cephcontract.IsNotStarted(err), "an uncertain outcome must not carry not-started evidence")
}

// Criterion 18: a cancelled mutating operation may have reached Ceph, so it is
// reported like a timeout: outcome unknown, verify first, never retry.
func TestMutatingCancellationIsOutcomeUnknown(t *testing.T) {
	for op, spec := range adminOps {
		if cephadmin.IsReadOnly(op) {
			continue
		}
		args, ok := validAdminArgs[op]
		require.True(t, ok, "op %q needs a fixture", op)
		t.Run(op, func(t *testing.T) {
			mock := safeCluster()
			mock.trashErr, mock.snapRmErr, mock.qosErr = context.Canceled, context.Canceled, context.Canceled
			cmd, err := spec.build(args)
			require.NoError(t, err)
			if prefix, ok := cmd["prefix"].(string); ok {
				mock.monErrByPrefix[prefix] = context.Canceled
			}
			_, _, err = adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, args, testFSID)
			requireOutcomeUnknown(t, err)
		})
	}
}

// Criterion 19: failures that provably happen before anything reaches Ceph
// carry not-started evidence, end to end through the command handler.
func TestProvablyNotStartedFailuresCarryEvidence(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	t.Run("connect failure", func(t *testing.T) {
		mock := safeCluster()
		mock.connectErr = errors.New("mon unreachable")
		req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "osd_out", Args: map[string]string{"ids": "3"}}
		result := handlers.HandleAdminCommand(context.Background(), "cmd-1", req, adminFor(managerFor(mock)), nil, logger)
		require.True(t, result.GetMutationNotStarted())
		require.Contains(t, result.GetCephAdminCommandResponse().GetError(), "mon unreachable")
		require.Zero(t, executedCalls(mock))
	})
	t.Run("pg not active", func(t *testing.T) {
		mock := safeCluster()
		mock.monByPrefix["pg dump"] = []byte(`{"pg_stats":[{"pgid":"1.0","state":"down+peering"}]}`)
		_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "pg_repair", map[string]string{"pgid": "1.0"}, "")
		requireNotStarted(t, err)
		require.Contains(t, err.Error(), "down+peering")
	})
	t.Run("command never sent", func(t *testing.T) {
		mock := safeCluster()
		// The deadline expired before the client handed the command to librados.
		mock.monErrByPrefix["osd out"] = cephcontract.NotStarted("%w", context.DeadlineExceeded)
		_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "osd_out", map[string]string{"ids": "3"}, "")
		requireNotStarted(t, err)
		require.NotContains(t, err.Error(), "outcome is unknown")
	})
	// The monitor and the manager check a client's caps before they dispatch
	// a command, and the monitor refuses to proxy a manager command when its
	// proxy queue is full: both prove a single mon or mgr command never ran.
	// The error keeps Ceph's code.
	for name, refusal := range map[string]struct {
		op, prefix, status string
		args               map[string]string
		err                error
	}{
		"access denied":              {"osd_set_flag", "osd set", "access denied", map[string]string{"flag": "noout"}, codedErr{code: -13}},
		"access denied by the mgr":   {"balancer_on", "balancer on", "", map[string]string{}, codedErr{code: -13}},
		"proxied mgr commands limit": {"balancer_off", "balancer off", "hit limit on proxied mgr commands", map[string]string{}, codedErr{code: -11}},
	} {
		t.Run(name, func(t *testing.T) {
			client := &statusRefusingClient{mockCephClient: safeCluster(), prefix: refusal.prefix, status: refusal.status, err: refusal.err}
			req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: refusal.op, Args: refusal.args}
			result := handlers.HandleAdminCommand(context.Background(), "cmd-1", req, adminFor(managerForClient(client)), nil, logger)
			require.True(t, result.GetMutationNotStarted(), result.GetCephAdminCommandResponse().GetError())
			require.Contains(t, result.GetCephAdminCommandResponse().GetError(), fmt.Sprint(refusal.err))
		})
	}
	// Any other refusal, EAGAIN for another reason included, a timeout, and
	// a refusal inside a native multi-step operation stay without evidence.
	for name, refusal := range map[string]struct {
		op, prefix, status string
		args               map[string]string
		err                error
	}{
		"EAGAIN for another reason": {"osd_set_flag", "osd set", "pgs not active", map[string]string{"flag": "noout"}, codedErr{code: -11}},
		"EINVAL":                    {"osd_set_flag", "osd set", "invalid command", map[string]string{"flag": "noout"}, codedErr{code: -22}},
		"timed out":                 {"osd_set_flag", "osd set", "", map[string]string{"flag": "noout"}, codedErr{code: -110}},
	} {
		t.Run(name, func(t *testing.T) {
			client := &statusRefusingClient{mockCephClient: safeCluster(), prefix: refusal.prefix, status: refusal.status, err: refusal.err}
			_, _, err := adminFor(managerForClient(client)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", refusal.op, refusal.args, "")
			require.Error(t, err)
			require.False(t, cephcontract.IsNotStarted(err), "%v", err)
		})
	}
	t.Run("access denied inside a native operation", func(t *testing.T) {
		mock := safeCluster()
		mock.snapRmErr = codedErr{code: -13}
		args := map[string]string{"pool": "rbd", "name": "csi-snap-1", "kind": "clone", "source": "csi-vol-1"}
		req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "rbd_snap_rm", Args: args, ExpectedFsid: testFSID}
		result := handlers.HandleAdminCommand(context.Background(), "cmd-1", req, adminFor(managerFor(mock)), nil, logger)
		require.False(t, result.GetMutationNotStarted(), "a native multi-step operation may have changed something before its refusal")
	})
}

// Criteria 19 and 21: a native (exec) mutation whose request never reached
// librados keeps its not-started evidence end to end, through the command
// handler, for every mutating operation that dispatches itself: the deadline
// ended before the request was handed over, or the native client had no free
// operation slot. A snapshot removal refused that way neither moves the
// removal epoch nor wakes the snapshot walk; nor does a cephfs_snap_rm refused
// because its subvolume groups could not be listed.
func TestExecOpsPreserveNotStartedEndToEnd(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var execOps []string
	for op, spec := range adminOps {
		if spec.exec != nil && !cephadmin.IsReadOnly(op) {
			execOps = append(execOps, op)
		}
	}
	slices.Sort(execOps)
	require.NotEmpty(t, execOps)

	run := func(t *testing.T, mock *mockCephClient, op string) {
		t.Helper()
		manager := managerFor(mock)
		wake := epochsOf(manager).Requests()
		req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: op, Args: validAdminArgs[op], ExpectedFsid: testFSID}
		result := handlers.HandleAdminCommand(context.Background(), "cmd-1", req, adminFor(manager), nil, logger)
		msg := result.GetCephAdminCommandResponse().GetError()
		require.NotEmpty(t, msg, "the operation must fail")
		require.True(t, result.GetMutationNotStarted(), msg)
		require.NotContains(t, msg, "outcome is unknown")
		require.Zero(t, epochsOf(manager).Epoch("rook-ceph"), "a removal that never reached Ceph owes no re-walk")
		require.Empty(t, wake, "a removal that never reached Ceph does not wake the walk")
	}

	for name, notStarted := range map[string]error{
		"deadline ended before librados": cephcontract.NotStarted("%w", context.DeadlineExceeded),
		"no free native operation slot":  cephcontract.NotStarted("%w", errors.New("native Ceph operation capacity exhausted")),
	} {
		for _, op := range execOps {
			t.Run(op+"/"+name, func(t *testing.T) {
				mock := safeCluster()
				mock.trashErr, mock.snapRmErr, mock.qosErr = notStarted, notStarted, notStarted
				cmd, err := adminOps[op].build(validAdminArgs[op])
				require.NoError(t, err)
				if prefix, ok := cmd["prefix"].(string); ok {
					mock.monErrByPrefix[prefix] = notStarted
				}
				run(t, mock, op)
			})
		}
	}
	t.Run("cephfs_snap_rm/unreadable subvolume groups", func(t *testing.T) {
		mock := safeCluster()
		mock.monErrByPrefix["fs subvolumegroup ls"] = codedErr{code: -5}
		run(t, mock, "cephfs_snap_rm")
		require.Zero(t, executedCalls(mock))
	})
}

// statusRefusingClient refuses one mon command prefix with err and Ceph's
// status line, as librados reports it.
type statusRefusingClient struct {
	*mockCephClient
	prefix, status string
	err            error
}

func (c *statusRefusingClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	if json.Unmarshal(args, &req) == nil && req["prefix"] == c.prefix {
		c.record("mon", req)
		return nil, c.status, c.err
	}
	return c.mockCephClient.MonCommand(ctx, args)
}

func managerForClient(client CephClient) *CephConnManager {
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	return mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph"))
}

// Criterion 18: an error raised after a native step already changed something
// is uncertain too; a refusal before any change is a plain failure. The native
// client marks the former with cephcontract.AfterMutation at every step
// (TestSnapshotRemovalMarksErrorsAfterAMutation in the native package).
func TestErrorAfterNativeMutationIsOutcomeUnknown(t *testing.T) {
	args := map[string]string{"pool": "rbd", "name": "csi-snap-1", "kind": "clone", "source": "csi-vol-1"}
	run := func(nativeErr error) error {
		mock := safeCluster()
		mock.snapRmErr = nativeErr
		_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "rbd_snap_rm", args, testFSID)
		return err
	}

	// Clone image snapshots purged, image removal refused.
	requireOutcomeUnknown(t, run(cephcontract.AfterMutation(fmt.Errorf("removing clone image %q: %w", "csi-snap-1", codedErr{code: -5}))))
	// Clone image removed, parent snapshot refused.
	requireOutcomeUnknown(t, run(cephcontract.AfterMutation(fmt.Errorf("clone image removed but parent snapshot remains: %w", codedErr{code: -16}))))
	// Cancelled between the purge and the image removal.
	requireOutcomeUnknown(t, run(cephcontract.AfterMutation(context.Canceled)))
	// A later step refused at admission, after an earlier one changed
	// something: the mark after a mutation wins over the not-started evidence,
	// end to end through the command handler.
	afterAdmission := cephcontract.AfterMutation(fmt.Errorf("removing clone image %q: %w", "csi-snap-1", cephcontract.NotStarted("native Ceph connection capacity exhausted")))
	requireOutcomeUnknown(t, run(afterAdmission))
	mock := safeCluster()
	mock.snapRmErr = afterAdmission
	req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "rbd_snap_rm", Args: args, ExpectedFsid: testFSID}
	result := handlers.HandleAdminCommand(context.Background(), "cmd-1", req, adminFor(managerFor(mock)), nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.False(t, result.GetMutationNotStarted())
	require.Contains(t, result.GetCephAdminCommandResponse().GetError(), "outcome is unknown")

	// A direct snapshot whose single removal is refused changed nothing.
	err := run(codedErr{code: -16})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "outcome is unknown")
	require.Contains(t, err.Error(), `ceph "rbd_snap_rm" failed`)
}
