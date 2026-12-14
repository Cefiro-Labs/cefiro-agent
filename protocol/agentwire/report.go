package agentwire

import (
	"crypto/sha256"
	"encoding/binary"
	"strings"
)

// The ReportChanges vocabulary: the opening headers, ChangeResponse.status,
// ChangeMetadata.scan_type and ResourceChange.change_type. The agent and the
// API spell these strings only through the constants below; agents and APIs
// in the field compare the same bytes, so a value never changes
// (TestAgentwireVocabularyIsStable). Contract:
// docs/specs/agent-kinds-and-outbox.md and
// docs/specs/scan-cycle-stale-cleanup.md.

// Opening headers of a ReportChanges stream.
const (
	// ReportProtocolHeader set to ReportProtocolV2 asks for report-v2: the
	// API answers the opening with StatusCapabilities before anything else.
	ReportProtocolHeader = "x-cefiro-report-protocol"
	ReportProtocolV2     = "2"
	// ReportRejectionHeader set to ReportRejectionV1 opts the stream in to
	// StatusRejected receipts. An agent without it ignores that status, so
	// it keeps getting InvalidArgument (the stream closes) instead.
	ReportRejectionHeader = "x-cefiro-report-rejection"
	ReportRejectionV1     = "1"
)

// ChangeResponse.status values. The API sends no other; the "error" an
// earlier proto comment named was never sent.
const (
	// StatusCapabilities answers a report-v2 opening and lists the API's
	// report capabilities. It correlates with no report.
	StatusCapabilities = "capabilities"
	// StatusAck is the receipt of a persisted report.
	StatusAck = "ack"
	// StatusRejected is the receipt of a report the API can never persist,
	// sent only on a stream that sent ReportRejectionHeader.
	StatusRejected = "rejected"
	// StatusPolicyRejected is the receipt of a report the subscription
	// excludes, sent only on a stream that sent CapacityProtocolHeader.
	// Nothing was stored.
	StatusPolicyRejected = "policy_rejected"
)

// ChangeMetadata.scan_type values. Besides these, ReportHello opens a
// session against an older API.
const (
	// ScanFull marks every batch and the trailer of the Kubernetes full
	// scan: the only ScanType that counts toward a cleanup cycle.
	ScanFull = "full"
	// ScanEvent marks a Kubernetes watch upsert or deletion, and the
	// Kubernetes Events timeline.
	ScanEvent = "event"
	// ScanCommand marks an object a command just wrote, as the Kubernetes
	// API returned it.
	ScanCommand = "command"
	// ScanCapacity marks the capacity census.
	ScanCapacity = "capacity"
	// ScanRADOSPrefix starts the ScanType of every RADOS collector report;
	// the collector's own scan type follows it ("rados:full").
	ScanRADOSPrefix = "rados:"
)

// IsRADOSScan reports whether scanType is a RADOS collector report's.
func IsRADOSScan(scanType string) bool { return strings.HasPrefix(scanType, ScanRADOSPrefix) }

// ResourceChange.change_type values, upper case. The API reads the list a
// change sits in (added, updated, deleted) and spells that list's type with
// the same constants.
const (
	ChangeAdded   = "ADDED"
	ChangeUpdated = "UPDATED"
	ChangeDeleted = "DELETED"
)

// A fixed-size Bloom filter attests only negative membership. Four digest words
// select bit positions. Collisions keep verification
// pending; positives are never interpreted as proof that a resource exists.
const CollectionFilterBytes = 2048

func collectionNameBits(namespace, name string) [4]uint16 {
	digest := sha256.Sum256([]byte(namespace + "\x00" + name))
	var positions [4]uint16
	for i := range positions {
		positions[i] = binary.BigEndian.Uint16(digest[i*2:]) % (8 * CollectionFilterBytes)
	}
	return positions
}

// AddCollectionName includes an observed name. An empty slice represents an empty collection.
func AddCollectionName(filter []byte, namespace, name string) []byte {
	if len(filter) == 0 {
		filter = make([]byte, CollectionFilterBytes)
	}
	for _, bit := range collectionNameBits(namespace, name) {
		filter[bit/8] |= 1 << (bit % 8)
	}
	return filter
}

// CollectionExcludesName returns true only when the listing proves the name was
// absent. For a namespaced target, an item reported without its namespace is also a possible match.
func CollectionExcludesName(filter []byte, namespace, name string) bool {
	if name == "" {
		return false
	}
	if len(filter) == 0 {
		return true
	}
	if len(filter) != CollectionFilterBytes {
		return false
	}
	possible := func(ns string) bool {
		for _, bit := range collectionNameBits(ns, name) {
			if filter[bit/8]&(1<<(bit%8)) == 0 {
				return false
			}
		}
		return true
	}
	return !possible(namespace) && (namespace == "" || !possible(""))
}
