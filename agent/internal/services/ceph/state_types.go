package ceph

import "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

// Short names for the cephcontract types this package's code uses. The
// native adapter keeps its own (native/contract_types.go); the aliases only
// the tests use live in mock_client_test.go.
type CephStateSnapshot = cephcontract.CephStateSnapshot
type CephResourceChange = cephcontract.CephResourceChange
type CephReader = cephcontract.CephReader
type CephAdminClient = cephcontract.CephAdminClient
type RBDPoolInventory = cephcontract.RBDPoolInventory
type RBDSnapEntry = cephcontract.RBDSnapEntry
type CephConnInfo = cephcontract.CephConnInfo
