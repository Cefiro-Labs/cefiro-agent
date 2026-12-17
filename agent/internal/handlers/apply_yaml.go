package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// HandleApplyYAML applies a (possibly multi-document) manifest to the cluster
// using idempotent server-side apply. This is the helm-free install/upgrade
// primitive: the API sends a rendered Rook operator bundle (CRDs + RBAC +
// ConfigMap + Deployment) and the agent applies every document directly.
//
// A failed server-side dry-run pre-flight fails the whole bundle: nothing is
// applied. When it sent only dry-run requests, the answer is a flagged
// ErrorResponse, like every refusal before a write; otherwise only error is
// set. After a clean pre-flight, per-document runtime failures produce a
// per-object summary in json_output, with error set whenever any document
// failed (see ResourceManager.ApplyManifest for the contract).
func HandleApplyYAML(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.ApplyYamlRequest) *pb.CommandResult {
	return handleManifest(ctx, cmdID, rm, req, manifestApply)
}
func HandleCreateYAML(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.ApplyYamlRequest) *pb.CommandResult {
	return handleManifest(ctx, cmdID, rm, req, manifestCreate)
}

// HandleEditorApplyYAML is HandleApplyYAML for the generic editor: the
// manifest applies under the editor's own field manager, never as Cefiro's
// features (docs/specs/kubernetes-writes.md, criterion 52).
func HandleEditorApplyYAML(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.ApplyYamlRequest) *pb.CommandResult {
	return handleManifest(ctx, cmdID, rm, req, manifestEditorApply)
}

// manifestWrite is how handleManifest writes a manifest.
type manifestWrite int

const (
	manifestApply manifestWrite = iota
	manifestCreate
	manifestEditorApply
)

func handleManifest(ctx context.Context, cmdID string, rm kube.CommandResourceManager, req *pb.ApplyYamlRequest, write manifestWrite) *pb.CommandResult { // NOSONAR -- preserves the multi-document result contract in one transaction-shaped flow
	res := &pb.ApplyYamlResponse{}

	if req == nil || len(req.Yaml) == 0 {
		return MutationRejected(cmdID, "ApplyYaml validation failed: empty manifest")
	}

	var results []kube.AppliedResource
	var err error
	switch write {
	case manifestCreate:
		results, err = rm.CreateManifest(ctx, []byte(req.Yaml))
	case manifestEditorApply:
		results, err = rm.ApplyEditorManifest(ctx, []byte(req.Yaml))
	default:
		results, err = rm.ApplyManifest(ctx, []byte(req.Yaml))
	}
	if err != nil && len(results) == 0 {
		// Refused before any write (no documents, a decode error, a pre-flight
		// that sent only dry-run requests): the shape the API accepts as a
		// confirmed rejection for every mutating payload.
		if typed := kindNotInstalledResult(cmdID, err); typed != nil {
			return typed
		}
		var evidence notStartedEvidence
		if errors.As(err, &evidence) && evidence.MutationNotStarted() {
			return MutationRejected(cmdID, err.Error())
		}
		res.Error = err.Error()
		return applyResult(cmdID, res)
	}

	// Count failures across documents so a partial failure surfaces clearly.
	// A document created without its CSI ownership (Unowned) exists: it is
	// counted apart from the documents whose own write failed, and the first
	// error comes from one of those when there is one, so the Kubernetes
	// error that stopped the bundle leads (docs/specs/kubernetes-writes.md,
	// criterion 6).
	var applied, failed, writeFailed, unowned int
	var firstWriteErr, firstUnownedErr string
	for _, r := range results {
		switch {
		case r.Error == "":
			applied++
		case r.Unowned:
			failed++
			unowned++
			if firstUnownedErr == "" {
				firstUnownedErr = fmt.Sprintf("%s/%s: %s", r.Kind, r.Name, r.Error)
			}
		default:
			failed++
			writeFailed++
			if firstWriteErr == "" {
				firstWriteErr = fmt.Sprintf("%s/%s: %s", r.Kind, r.Name, r.Error)
			}
		}
	}
	firstErr := firstWriteErr
	if firstErr == "" {
		firstErr = firstUnownedErr
	}

	// Two ints and AppliedResource's string fields: json.Marshal cannot fail on
	// them.
	summary, _ := json.Marshal(map[string]interface{}{
		"applied":   applied,
		"failed":    failed,
		"resources": results,
	})
	res.JsonOutput = string(summary)

	// Any failed or unowned document makes the whole apply an error, so the
	// API can map it to a non-2xx response.
	total := applied + failed
	switch {
	case writeFailed > 0 && writeFailed == total:
		res.Error = fmt.Sprintf("all %d documents failed to apply (first error: %s)", total, firstErr)
	case writeFailed > 0 && unowned > 0:
		res.Error = fmt.Sprintf("%d of %d documents failed to apply; %d created without established ownership (first error: %s)", writeFailed, total, unowned, firstErr)
	case writeFailed > 0:
		res.Error = fmt.Sprintf("%d of %d documents failed to apply (first error: %s)", writeFailed, total, firstErr)
	case unowned > 0:
		res.Error = fmt.Sprintf("%d of %d documents created without established ownership (first error: %s)", unowned, total, firstErr)
	}

	return applyResult(cmdID, res)
}

func applyResult(cmdID string, res *pb.ApplyYamlResponse) *pb.CommandResult {
	return &pb.CommandResult{
		CommandId: cmdID,
		Payload:   &pb.CommandResult_ApplyYamlResponse{ApplyYamlResponse: res},
	}
}
