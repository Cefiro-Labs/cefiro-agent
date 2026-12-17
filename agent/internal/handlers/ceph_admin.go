package handlers

import (
	"context"
	"errors"
	"log/slog"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// CephAdminExecutor runs an allow-listed native Ceph administrative command
// against the RADOS cluster for the given namespace. It is implemented by the
// agent's CephConnManager. Keeping it as an interface here avoids a hard
// dependency on the ceph services package and keeps the handler testable.
//
// expectedFSID is the reviewed cluster's FSID from the request. The executor
// refuses an irreversible operation whose FSID is missing or does not match
// the live cluster (docs/specs/ceph-admin-operations.md).
type CephAdminExecutor interface {
	ExecuteBoundAdminCommand(ctx context.Context, namespace, operation string, args map[string]string, expectedFSID string) (jsonOutput string, status string, err error)
}

// RGWAdminExecutor runs the rgw_ operations of the HTTP executor class against
// the RADOS Gateway of a store (docs/specs/rgw-admin-operations.md). It returns
// the JSON of an api/pkg/rgwadmin Result; a failure is an error that names a
// refusal code (RGWCode) and whose text is that code's fixed text.
type RGWAdminExecutor interface {
	Execute(ctx context.Context, namespace, operation string, args map[string]string) (jsonOutput string, status string, err error)
}

// rgwCoded is implemented by the RGW executor's errors.
type rgwCoded interface{ RGWCode() rgwadmin.Code }

// notStartedEvidence is implemented by executor errors raised before the
// operation's own Ceph command was sent.
type notStartedEvidence interface{ MutationNotStarted() bool }

// HandleAdminCommand validates the request shape and forwards the operation to
// its executor, which enforces the allow-list and argument validation: an
// operation of the HTTP class (cephadmin.Executor) goes to rgw, every other to
// the RADOS executor. An rgw_ operation with no RGW executor is refused as not
// started. The security boundary lives in the executors (agent side, closest to
// the cluster): only known operations with validated parameters ever reach
// librados or the gateway.
//
// A refusal that provably happened before execution sets mutation_not_started,
// so the API can release the operation instead of treating it as uncertain.
func HandleAdminCommand(ctx context.Context, cmdID string, req *pb.CephAdminCommandRequest, exec CephAdminExecutor, rgw RGWAdminExecutor, logger *slog.Logger) *pb.CommandResult {
	errResult := func(msg string) *pb.CommandResult {
		return &pb.CommandResult{
			CommandId:          cmdID,
			MutationNotStarted: true,
			Payload: &pb.CommandResult_CephAdminCommandResponse{
				CephAdminCommandResponse: &pb.CephAdminCommandResponse{Error: msg},
			},
		}
	}

	if req == nil {
		return errResult("request cannot be nil")
	}
	if req.GetNamespace() == "" || req.GetOperation() == "" {
		return errResult("namespace and operation are required")
	}
	if cephadmin.Executor(req.GetOperation()) == cephadmin.ExecutorHTTP {
		return handleRGWCommand(ctx, cmdID, req, rgw, logger)
	}
	if exec == nil {
		return errResult("ceph admin executor not available on this agent")
	}

	logger.Info("handling ceph admin command",
		"namespace", req.GetNamespace(),
		"operation", req.GetOperation(),
	)

	jsonOutput, status, err := exec.ExecuteBoundAdminCommand(ctx, req.GetNamespace(), req.GetOperation(), req.GetArgs(), req.GetExpectedFsid())
	if err != nil {
		var evidence notStartedEvidence
		notStarted := errors.As(err, &evidence) && evidence.MutationNotStarted()
		logger.Warn("ceph admin command failed",
			"namespace", req.GetNamespace(),
			"operation", req.GetOperation(),
			"not_started", notStarted,
			"error", err,
		)
		return &pb.CommandResult{
			CommandId:          cmdID,
			MutationNotStarted: notStarted,
			Payload: &pb.CommandResult_CephAdminCommandResponse{
				CephAdminCommandResponse: &pb.CephAdminCommandResponse{
					JsonOutput: jsonOutput,
					Status:     status,
					Error:      err.Error(),
				},
			},
		}
	}

	logger.Info("ceph admin command succeeded",
		"namespace", req.GetNamespace(),
		"operation", req.GetOperation(),
	)
	return &pb.CommandResult{
		CommandId: cmdID,
		Payload: &pb.CommandResult_CephAdminCommandResponse{
			CephAdminCommandResponse: &pb.CephAdminCommandResponse{
				JsonOutput: jsonOutput,
				Status:     status,
			},
		},
	}
}

// handleRGWCommand runs an rgw_ operation. A failure answers the code's status
// and fixed text and no output: the text of an Admin Ops failure is never
// carried (it could embed a response body), and nothing here logs the output.
// The one output a failure may carry is that of a bucket write that failed after
// its guard read (the bucket's figures and previous rate limit, for the audit,
// docs/specs/object-buckets.md criterion 14); the executor builds it from its own
// projections.
func handleRGWCommand(ctx context.Context, cmdID string, req *pb.CephAdminCommandRequest, rgw RGWAdminExecutor, logger *slog.Logger) *pb.CommandResult {
	response := func(notStarted bool, r *pb.CephAdminCommandResponse) *pb.CommandResult {
		return &pb.CommandResult{CommandId: cmdID, MutationNotStarted: notStarted,
			Payload: &pb.CommandResult_CephAdminCommandResponse{CephAdminCommandResponse: r}}
	}
	mutation := !rgwadmin.IsReadOnly(req.GetOperation())
	if rgw == nil {
		code := rgwadmin.CodeDisabled
		return response(true, &pb.CephAdminCommandResponse{Status: rgwadmin.Status(code), Error: rgwadmin.Text(code, mutation)})
	}
	logger.Info("handling rgw admin command", "namespace", req.GetNamespace(), "operation", req.GetOperation())
	out, _, err := rgw.Execute(ctx, req.GetNamespace(), req.GetOperation(), req.GetArgs())
	if err == nil {
		return response(false, &pb.CephAdminCommandResponse{JsonOutput: out})
	}
	code := rgwadmin.CodeGatewayError
	var coded rgwCoded
	if errors.As(err, &coded) {
		code = coded.RGWCode()
	}
	// A failed read before a write is not started and reads as a read failure.
	notStarted := rgwadmin.NotStarted(code)
	var evidence notStartedEvidence
	if errors.As(err, &evidence) && evidence.MutationNotStarted() {
		notStarted = true
		if !rgwadmin.NotStarted(code) {
			mutation = false
		}
	}
	logger.Warn("rgw admin command failed", "namespace", req.GetNamespace(), "operation", req.GetOperation(), "code", string(code))
	failed := &pb.CephAdminCommandResponse{Status: rgwadmin.Status(code), Error: rgwadmin.TextFor(req.GetOperation(), code, mutation)}
	if rgwadmin.IsBucketWrite(req.GetOperation()) {
		failed.JsonOutput = out
	}
	return response(notStarted, failed)
}
