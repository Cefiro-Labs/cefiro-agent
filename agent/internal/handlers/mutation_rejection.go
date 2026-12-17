package handlers

import (
	"errors"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
)

// MutationRejected is for validation before dispatch, never for a journal or
// transport error. Old APIs ignore the flag; old agents leave it false.
func MutationRejected(cmdID, message string) *pb.CommandResult {
	result := ErrorResult(cmdID, message)
	result.MutationNotStarted = true
	return result
}

// writeNotStarted reports whether a single write's error proves it had no
// effect: a refusal before any request (the resource manager's not-started
// evidence), or an explicit Kubernetes rejection of its only attempt. 415 is
// the answer to a strategic merge patch of a custom resource, the default
// patch type; 413 and 406 refuse the request before the write too
// (docs/specs/agent-mutation-lifecycle.md, mutation_not_started).
// Do not use for force-delete, apply, or other operations with preparatory writes.
func writeNotStarted(err error) bool {
	var evidence notStartedEvidence
	if errors.As(err, &evidence) && evidence.MutationNotStarted() {
		return true
	}
	return k8serrors.IsForbidden(err) || k8serrors.IsUnauthorized(err) ||
		k8serrors.IsInvalid(err) || k8serrors.IsBadRequest(err) ||
		k8serrors.IsConflict(err) || k8serrors.IsNotFound(err) ||
		k8serrors.IsMethodNotSupported(err) || k8serrors.IsUnsupportedMediaType(err) ||
		k8serrors.IsRequestEntityTooLargeError(err) || k8serrors.IsNotAcceptable(err)
}

// KindNotInstalledCode is ErrorResponse.code of a write refused because the
// kind's CRD is confirmed absent (docs/specs/object-storage.md, criterion 322).
const KindNotInstalledCode = "KIND_NOT_INSTALLED"

// kindNotInstalledResult is the typed refusal for err when it carries
// kube.KindNotInstalledError, with mutation_not_started, and nil otherwise.
func kindNotInstalledResult(cmdID string, err error) *pb.CommandResult {
	var absent *kube.KindNotInstalledError
	if !errors.As(err, &absent) {
		return nil
	}
	return &pb.CommandResult{
		CommandId:          cmdID,
		MutationNotStarted: true,
		Payload: &pb.CommandResult_ErrorResponse{ErrorResponse: &pb.ErrorResponse{
			Error: err.Error(), Code: KindNotInstalledCode, Group: absent.GVK.Group, Kind: absent.GVK.Kind,
		}},
	}
}
