package core

import (
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
)

// ResourceIdentifier unique identifier for a resource
type ResourceIdentifier struct {
	Kind      string
	Name      string
	Namespace string
}

// ChangeSet represents a set of detected changes
type ChangeSet struct {
	Added    []ResourceChange `json:"added"`
	Updated  []ResourceChange `json:"updated"`
	Deleted  []ResourceChange `json:"deleted"`
	Metadata ChangeMetadata   `json:"metadata"`

	// budget and held are the share of a ByteBudget this set keeps while it
	// waits between its producer and its consumer (ByteBudget.Hold, Release).
	budget *ByteBudget
	held   int64
}

// ResourceChange represents a change to a specific resource
type ResourceChange struct {
	Identifier      ResourceIdentifier `json:"identifier"`
	ResourceVersion string             `json:"resource_version"`
	Data            interface{}        `json:"data"`
	// RawJSON is the document already encoded as its exact wire JSON
	// (Encoded), in place of Data. The full scan keeps its changes this way:
	// a queued batch then holds its JSON, not decoded maps that cost about
	// seven times as much heap.
	RawJSON    []byte `json:"raw_json,omitempty"`
	ChangeType string `json:"change_type"` // one of ChangeType*
}

// Encoded returns the change with its decoded document replaced by the exact
// JSON the reporting converter would send as raw_json
// (resourcewire.EncodeExact: U+0000 replaced, exact integers kept, keys
// sorted), marshalled once (resourcewire.EncodeValue). Those bytes are a
// fixed point of EncodeExact, so the converter sends them as they are. A
// change whose Data is not a JSON object map, or does not encode, is returned
// unchanged: the converter then skips it as it always did, and a full-scan
// batch that lost it breaks its scan's cycle.
func (c ResourceChange) Encoded() ResourceChange {
	data, ok := c.Data.(map[string]interface{})
	if !ok || data == nil {
		return c
	}
	_, exact, err := resourcewire.EncodeValue(data, false)
	if err != nil {
		return c
	}
	c.Data, c.RawJSON = nil, exact
	return c
}

// ChangeMetadata describes a ChangeSet emitted by discovery. IsFinalBatch marks
// the empty completion signal at the end of a full scan, which the API keys
// stale-resource cleanup on. Wire-level batch sequencing and message dedup are
// transport concerns owned by the reporting layer, not modelled here.
type ChangeMetadata struct {
	ScanTime     time.Time `json:"scan_time"`
	ScanType     string    `json:"scan_type"` // agentwire.ScanFull, ScanEvent, ScanCommand or ScanCapacity
	TotalChanges int       `json:"total_changes"`
	IsFinalBatch bool      `json:"is_final_batch"` // last (empty) batch of a full scan
	// TotalBatches is set only on the full-scan completion signal (IsFinalBatch):
	// the number of ChangeSets in the cycle, counting the data batches plus this
	// trailer. The API honors stale-cleanup only once it has received exactly this
	// many, which lets a genuinely empty cluster (TotalBatches=1, zero data
	// batches) be cleaned while a partial/orphaned trailer is not. The trailer's
	// ScanTime is the scan's start, shared with its data batches, which binds it
	// to them (docs/specs/scan-cycle-stale-cleanup.md).
	TotalBatches int `json:"total_batches,omitempty"`
	// KindAvailability is set only on the full-scan trailer: the kinds the
	// scan confirmed absent. Nil means the set does not report.
	KindAvailability *KindAvailability `json:"kind_availability,omitempty"`
}

// KindAvailability lists the kinds whose CRD a complete full scan confirmed
// absent, sorted by group then kind.
type KindAvailability struct {
	ConfirmedAbsent      []GroupKind       `json:"confirmed_absent"`
	CollectionMembership map[string][]byte `json:"collection_membership_v1,omitempty"`
}

// GroupKind names a kind by its API group and Kind.
type GroupKind struct {
	Group string `json:"group"`
	Kind  string `json:"kind"`
}
