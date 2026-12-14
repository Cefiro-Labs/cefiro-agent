package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-connection.md criterion 92. AGENT_CEPH_NAMESPACES
// lists the namespaces the chart's Roles cover; empty means every namespace,
// and a name that is not a DNS-1123 label fails the configuration check.
func TestCephNamespacesAreParsedAndValidated(t *testing.T) {
	cfg := &Config{CephNamespaces: " rook-ceph, ceph-two,,"}
	require.Equal(t, []string{"rook-ceph", "ceph-two"}, cfg.CephNamespaceList())
	require.Nil(t, (&Config{}).CephNamespaceList())

	var refused []string
	add := func(key string, _ any, _ string) {
		if key == "ceph_namespaces" {
			refused = append(refused, key)
		}
	}
	validateGeneralConfig(&Config{CephNamespaces: "rook-ceph,ceph-two"}, add)
	require.Empty(t, refused)
	validateGeneralConfig(&Config{CephNamespaces: "rook-ceph,Bad_Name"}, add)
	require.Equal(t, []string{"ceph_namespaces"}, refused)
}
