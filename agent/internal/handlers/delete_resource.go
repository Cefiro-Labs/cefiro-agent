package handlers

import (
	"context"
	"fmt"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const resourceMessagePrefix = "Resource "

func HandleDeleteResource(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.DeleteResourceRequest) *pb.CommandResult {
	return handleDeleteResource(ctx, cmdID, rm, req, "", "")
}

func HandleGuardedDeleteResource(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.GuardedDeleteResourceRequest) *pb.CommandResult {
	if req.GetExpectedUid() == "" {
		return MutationRejected(cmdID, "expected UID is required for guarded deletion")
	}
	return handleDeleteResource(ctx, cmdID, rm, req.GetResource(), req.GetExpectedUid(), req.GetExpectedResourceVersion())
}

func handleDeleteResource(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.DeleteResourceRequest, expectedUID, expectedVersion string) *pb.CommandResult {
	res := &pb.DeleteResourceResponse{}
	notStarted := false
	// A nil inner message would panic here; the per-command recover swallows it
	// and the API-side command hangs. Return a clean error result instead.
	if req == nil {
		res.Error = "request cannot be nil"
		return &pb.CommandResult{
			CommandId:          cmdID,
			MutationNotStarted: true,
			Payload:            &pb.CommandResult_DeleteResourceResponse{DeleteResourceResponse: res},
		}
	}
	gvk := schema.GroupVersionKind{Group: req.Group, Version: req.ApiVersion, Kind: req.Kind}
	if req.Kind == "" || req.Name == "" {
		res.Error = "kind and name are required for delete operations"
		return &pb.CommandResult{
			CommandId:          cmdID,
			MutationNotStarted: true,
			Payload:            &pb.CommandResult_DeleteResourceResponse{DeleteResourceResponse: res},
		}
	}

	var err error
	if expectedUID != "" {
		err = rm.DeleteResourceIfUID(ctx, gvk, req.Namespace, req.Name, expectedUID, expectedVersion, req.Force)
	} else if req.Force {
		// Forcing strips finalizers; by name alone it could hit a replacement
		// created after the caller looked. Only the guarded payload may force.
		notStarted = true
		err = fmt.Errorf("force deletion requires the guarded delete payload with the observed UID")
	} else {
		err = rm.DeleteResource(ctx, gvk, req.Namespace, req.Name)
	}
	if typed := kindNotInstalledResult(cmdID, err); typed != nil {
		return typed
	}
	if err != nil {
		res.Error = err.Error()
		notStarted = notStarted || (!req.Force && writeNotStarted(err))
		res.PreconditionFailed = k8serrors.IsConflict(err)
	} else {
		res.Message = resourceMessagePrefix + req.Name + " deleted successfully."
		// The delete call only accepts the deletion; an object held by a finalizer
		// (pvc-protection, Rook dependency check) stays in Terminating. Report that
		// so the API doesn't optimistically prune a row the next scan re-reports.
		//
		// Fail CLOSED on a read failure: still_exists=false is what makes the API
		// call PruneResourceRow, so treating "couldn't read" as "gone" deletes the
		// row of an object that may well be alive. An extra non-prune only delays
		// the cleanup to the next full scan.
		exists, gerr := rm.ResourceExists(ctx, gvk, req.Namespace, req.Name)
		switch {
		case gerr != nil:
			res.StillExists = true
			res.Message = resourceMessagePrefix + req.Name + " deletion was accepted, but its removal could not be confirmed: " + gerr.Error()
		case exists:
			res.StillExists = true
			res.Message = resourceMessagePrefix + req.Name + " is terminating (held by a finalizer or dependency)."
		}
	}

	return &pb.CommandResult{
		CommandId:          cmdID,
		MutationNotStarted: notStarted,
		Payload:            &pb.CommandResult_DeleteResourceResponse{DeleteResourceResponse: res},
	}
}
