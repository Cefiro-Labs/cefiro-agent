package native

import (
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/require"
)

func readyConnInfo(ns string) CephConnInfo {
	return CephConnInfo{
		Namespace:   ns,
		ClusterName: "rook-ceph",
		MonHosts:    []string{"10.0.0.1:6789"},
		Username:    "client.admin",
		SecretKey:   "AQABCD==",
	}
}

func requireNotStarted(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.True(t, cephcontract.IsNotStarted(err), "want a not-started refusal, got %v", err)
}
