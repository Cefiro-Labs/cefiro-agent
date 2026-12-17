package ceph

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"
)

// computeDigest computes a SHA256 hash of the provided bytes.
// Returns a hex string of the hash, or an empty string if the bytes are empty.
func computeDigest(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// resourceDigest is the digest that decides whether a resource changed since
// it was last queued. The capacity census carries the time it was collected,
// which changed its digest on every collect, so its digest leaves that out:
// an unchanged census is resent by the namespace's full scan or a forced
// resync (inside the API's 15-minute census freshness), a changed one at once.
func resourceDigest(resource string, payload json.RawMessage) string {
	if resource == capacitywire.StorageKind && len(payload) > 0 {
		var census capacitywire.Storage
		if json.Unmarshal(payload, &census) == nil {
			census.CollectedAt = time.Time{}
			if material, err := json.Marshal(census); err == nil {
				return computeDigest(material)
			}
		}
	}
	return computeDigest(payload)
}
