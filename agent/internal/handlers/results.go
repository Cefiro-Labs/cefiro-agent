package handlers

import pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

// ErrorResult builds a CommandResult carrying a generic ErrorResponse. Handlers
// whose response type has no typed error field use this for validation and
// execution failures.
func ErrorResult(cmdID, msg string) *pb.CommandResult {
	return &pb.CommandResult{
		CommandId: cmdID,
		Payload: &pb.CommandResult_ErrorResponse{
			ErrorResponse: &pb.ErrorResponse{Error: msg},
		},
	}
}
