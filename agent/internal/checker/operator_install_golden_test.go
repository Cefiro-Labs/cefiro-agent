package checker

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

var updateOperatorInstallPermissions = flag.Bool("update-operator-install-permissions", false, "rewrite testdata/operator_install_permissions.json")

// operatorInstallAccess is one entry of testdata/operator_install_permissions.json.
type operatorInstallAccess struct {
	Verb     string `json:"verb"`
	Group    string `json:"group"`
	Resource string `json:"resource"`
}

// The file holds exactly the accesses the operator-install probe reviews. The
// chart test test_operator_install_probe_matches_the_chart_role
// (tests/unit/test_helm_agent_hardening.py) reads it and checks them against
// the rendered roles: docs/specs/agent-commands.md criterion 26.
func TestOperatorInstallPermissionsGolden(t *testing.T) {
	got := make([]operatorInstallAccess, 0, len(operatorInstallPermissions))
	for _, p := range operatorInstallPermissions {
		got = append(got, operatorInstallAccess{Verb: p.verb, Group: p.group, Resource: p.resource})
	}
	path := filepath.Join("testdata", "operator_install_permissions.json")
	if *updateOperatorInstallPermissions {
		raw, err := json.MarshalIndent(got, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, append(raw, '\n'), 0o644))
	}
	raw, err := os.ReadFile(path)
	require.NoError(t, err, "go test ./internal/checker -run TestOperatorInstallPermissionsGolden -update-operator-install-permissions")
	var want []operatorInstallAccess
	require.NoError(t, json.Unmarshal(raw, &want))
	require.Equal(t, want, got, "the probed accesses changed: rerun with -update-operator-install-permissions and run the chart test")
}
