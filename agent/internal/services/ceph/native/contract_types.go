// Package native is the go-ceph (librados/librbd) adapter behind the
// cephcontract ports: the only agent package that calls into Ceph's C
// libraries. Everything else talks to a cephcontract.CephAdminClient.
package native

import "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

// Aliases keep the adapter's signatures short.
type (
	CephConnInfo        = cephcontract.CephConnInfo
	CephAdminClient     = cephcontract.CephAdminClient
	RBDPoolInventory    = cephcontract.RBDPoolInventory
	RBDSnapEntry        = cephcontract.RBDSnapEntry
	RBDNamespaceStats   = cephcontract.RBDNamespaceStats
	RBDTrashPurgeResult = cephcontract.RBDTrashPurgeResult
	RBDTrashPurgeItem   = cephcontract.RBDTrashPurgeItem
)
