// Outcome classification for admin operations. Contract:
// docs/specs/ceph-admin-operations.md (criteria 8, 10, 18, 19).
//
// Every failure of a mutating operation is one of three things, and the
// operator is told which:
//   - not started (*cephcontract.NotStartedError): provably nothing reached Ceph; the API
//     releases the operation;
//   - outcome unknown: the request may have reached Ceph (a timeout, a
//     cancellation, or an error after a native step already changed
//     something); the operator must verify the cluster before doing anything;
//   - failed: Ceph refused the request and nothing changed.

package ceph

import (
	"context"
	"errors"
	"fmt"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// outcomeUnknown is the message for a mutating operation whose request may
// have reached Ceph. It never invites a retry.
func outcomeUnknown(operation, cause string, err error) error {
	// The cause stays text: wrapped, a not-started cause would mark this
	// unknown outcome as nothing executed (the handler reads that evidence
	// with errors.As).
	return fmt.Errorf("%s %s, so the outcome is unknown — the change may or may not have been applied. Verify the cluster state before issuing any further command (%v)", operation, cause, err) //nolint:errorlint // see above
}

// mapNativeAdminError classifies a failure of a client-level (librbd or
// multi-step) operation.
func mapNativeAdminError(operation string, readOnly bool, err error) error {
	if cephcontract.IsNotStarted(err) {
		return err
	}
	if !readOnly {
		switch {
		case isTimeout(err):
			return outcomeUnknown(operation, "timed out before Ceph confirmed it", err)
		case errors.Is(err, context.Canceled):
			return outcomeUnknown(operation, "was cancelled before Ceph confirmed it", err)
		case cephcontract.IsMutationStarted(err):
			return outcomeUnknown(operation, "failed after part of it was already applied", err)
		}
	}
	return fmt.Errorf("ceph %q failed: %w", operation, err)
}
