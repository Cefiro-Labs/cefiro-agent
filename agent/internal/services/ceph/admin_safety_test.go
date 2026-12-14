package ceph

// Tests for docs/specs/ceph-admin-operations.md criteria 33 and 34.

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Criterion 33: osd destroy and osd purge are manager commands that re-run
// safe-to-destroy atomically when they execute, unless `force` or its synonym
// `yes_i_really_mean_it` is set. The agent never sends either, whatever the
// request carries, so the manager's own check stays behind the agent's guard.
func TestOsdDestroyAndPurgeNeverSendForce(t *testing.T) {
	for _, op := range []string{"osd_destroy", "osd_purge"} {
		t.Run(op, func(t *testing.T) {
			args := map[string]string{"id": "3", "force": "true", "yes_i_really_mean_it": "true"}
			cmd, err := adminOps[op].build(args)
			require.NoError(t, err)
			require.NotContains(t, cmd, "force")
			require.NotContains(t, cmd, "yes_i_really_mean_it")

			mock := safeCluster()
			_, _, err = adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, args, testFSID)
			require.NoError(t, err)
			prefix := cmd["prefix"].(string)
			sent := 0
			for _, c := range mock.sentCommands() {
				if c["prefix"] != prefix {
					continue
				}
				sent++
				require.NotContains(t, c, "force", "%s reached Ceph with force", prefix)
				require.NotContains(t, c, "yes_i_really_mean_it", "%s reached Ceph with force's synonym", prefix)
			}
			require.Equal(t, 1, sent)
		})
	}
}

// poolVarSample is a value pool_set must accept for a validator type.
func poolVarSample(varType string) string {
	switch {
	case varType == "int":
		return "1"
	case varType == "float":
		return "0.5"
	case strings.HasPrefix(varType, "enum:"):
		return strings.Split(strings.TrimPrefix(varType, "enum:"), "|")[0]
	}
	return ""
}

// Criterion 34: every allow-listed pool variable has a validator: it builds
// with a valid value and refuses garbage. A variable whose validator type
// pool_set does not know is refused, never forwarded unchecked.
func TestEveryAllowedPoolVarBuildsAndRejectsGarbage(t *testing.T) {
	build := func(varName, val string) error {
		_, err := adminOps["pool_set"].build(map[string]string{"pool": "rbd", "var": varName, "val": val})
		return err
	}
	for varName, varType := range allowedPoolVars {
		sample := poolVarSample(varType)
		require.NotEmpty(t, sample, "%s has validator type %q, which pool_set does not know", varName, varType)
		require.NoError(t, build(varName, sample), varName)
		for _, garbage := range []string{"x", "-1", "1e9x", strconv.Quote(sample)} {
			require.Error(t, build(varName, garbage), "%s accepted %q", varName, garbage)
		}
	}

	allowedPoolVars["pg_num_max"] = "integer" // a typo in a future entry
	t.Cleanup(func() { delete(allowedPoolVars, "pg_num_max") })
	for _, val := range []string{"-1", "1e9", "x"} {
		err := build("pg_num_max", val)
		require.ErrorContains(t, err, `pool variable "pg_num_max" has no validator`)
	}
}
