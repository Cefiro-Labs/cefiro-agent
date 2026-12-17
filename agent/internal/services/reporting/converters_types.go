// Package reporting provides type definitions for the converters component.
package reporting

import "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

// CephResourceChange is the Ceph collector's change, which
// BuildChangeSetFromRadosChange converts as it arrives.
type CephResourceChange = cephcontract.CephResourceChange
