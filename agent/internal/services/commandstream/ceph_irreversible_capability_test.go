package commandstream

import (
	"context"
	"log/slog"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"

	"github.com/stretchr/testify/require"
)

type fsidRecordingAdmin struct{ expected []string }

func (a *fsidRecordingAdmin) ExecuteBoundAdminCommand(_ context.Context, _, _ string, _ map[string]string, expectedFSID string) (string, string, error) {
	a.expected = append(a.expected, expectedFSID)
	return `{}`, "", nil
}

// docs/specs/ceph-admin-operations.md criterion 12: the agent advertises the
// guard only when it has an executor that applies it, and forwards the
// request's expected FSID to that executor unchanged.
func TestIrreversibleGuardCapabilityAndFSIDReachTheExecutor(t *testing.T) {
	caps := &v1.Command{Id: "caps", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
	without := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	require.NotContains(t, without.Dispatch(caps).GetCapabilitiesResponse().GetCapabilities(), cephadmin.IrreversibleGuardCapability)

	admin := &fsidRecordingAdmin{}
	with := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, admin, newRunContext(context.Background())))
	require.Contains(t, with.Dispatch(caps).GetCapabilitiesResponse().GetCapabilities(), cephadmin.IrreversibleGuardCapability)

	const fsid = "8e0a5c9d-1234-4abc-9def-0123456789ab"
	result := with.Dispatch(&v1.Command{Id: "purge", Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{
		Namespace: "rook-ceph", Operation: "osd_purge", Args: map[string]string{"id": "3"}, ExpectedFsid: fsid,
	}}})
	require.Empty(t, result.GetCephAdminCommandResponse().GetError())
	require.Equal(t, []string{fsid}, admin.expected)
}
