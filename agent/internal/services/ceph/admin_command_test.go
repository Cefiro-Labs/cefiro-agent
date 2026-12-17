package ceph

import (
	"context"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Lab trial 2026-12-10 (Talos, Rook v1.21.4, Ceph 20.2.5): the monitor answers
// `osd destroy` and `osd purge` with -22 (EINVAL), the manager runs the same
// JSON. This pins the transport of every admin operation that sends a command.
func TestOSDDestroyAndPurgeGoToTheManagerAndNothingElseDoes(t *testing.T) {
	managerOps := map[string]bool{"osd_destroy": true, "osd_purge": true}
	for op := range adminOps {
		args, ok := validAdminArgs[op]
		if !ok {
			continue
		}
		mock := safeCluster()
		_, _, _ = adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, args, testFSID)
		via := mock.sentCommandsVia()
		viaManager := 0
		for i, cmd := range mock.sentCommands() {
			prefix, _ := cmd["prefix"].(string)
			if managerOps[op] && (prefix == "osd destroy" || prefix == "osd purge") {
				assert.Equal(t, "mgr", via[i], "%s: %q must go to the manager", op, prefix)
				viaManager++
				continue
			}
			assert.Equal(t, "mon", via[i], "%s: %q must go to a monitor", op, prefix)
		}
		if managerOps[op] {
			assert.Equal(t, 1, viaManager, "%s: exactly one command goes to the manager", op)
		} else {
			assert.Zero(t, viaManager, "%s sends nothing to the manager", op)
		}
	}
	assert.Equal(t, map[string]bool{"osd destroy": true, "osd purge": true}, managerOnlyPrefixes)
}

// What the manager answers is classified like any single command, with the
// same rules as a monitor's answer: an EINVAL is a failure that carries
// Ceph's own status text; a timeout of a mutation is an unknown outcome; a
// refusal before the manager was reached is not started.
func TestManagerCommandErrorsAreClassifiedThroughTheAdminPath(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		check   func(t *testing.T, err error)
		wantMsg string
	}{
		{"timeout", context.DeadlineExceeded, func(t *testing.T, err error) { requireOutcomeUnknown(t, err) }, "timed out"},
		{"coded ETIMEDOUT", codedErr{code: -cephcontract.ErrnoETIMEDOUT}, func(t *testing.T, err error) { requireOutcomeUnknown(t, err) }, "timed out"},
		{"coded EINVAL", codedErr{code: -cephcontract.ErrnoEINVAL}, func(t *testing.T, err error) {
			require.False(t, cephcontract.IsNotStarted(err), "a command the manager refused ran")
			require.NotContains(t, err.Error(), "outcome is unknown")
		}, `ceph "osd_purge" failed`},
		{"not started", cephcontract.NotStarted("%w", context.DeadlineExceeded), func(t *testing.T, err error) { requireNotStarted(t, err) }, "was not sent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := safeCluster()
			mock.monErrByPrefix["osd purge"] = tc.err
			_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "osd_purge", validAdminArgs["osd_purge"], testFSID)
			require.Error(t, err)
			tc.check(t, err)
			assert.Contains(t, err.Error(), tc.wantMsg)
			via, cmds := mock.sentCommandsVia(), mock.sentCommands()
			sent := 0
			for i, cmd := range cmds {
				if cmd["prefix"] == "osd purge" {
					assert.Equal(t, "mgr", via[i], "the purge went to the manager")
					sent++
				}
			}
			assert.Equal(t, 1, sent, "exactly one purge reached the manager")
		})
	}
}

// The read port never sends a manager-only command: only the admin client has
// the manager path, so cephCommand refuses osd purge as not started and the
// monitor's EINVAL never reaches the operator as an unknown outcome.
func TestManagerOnlyCommandOnTheReadPortIsNotStarted(t *testing.T) {
	mock := safeCluster()
	_, _, err := cephCommand(context.Background(), mock, map[string]any{"prefix": "osd purge", "id": 3})
	require.Error(t, err)
	require.True(t, cephcontract.IsNotStarted(err))
	assert.Empty(t, mock.sentCommands(), "nothing was sent")
	_, _, err = cephCommand(context.Background(), mock, map[string]any{"prefix": "osd out", "ids": []string{"3"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"mon"}, mock.sentCommandsVia())
}
