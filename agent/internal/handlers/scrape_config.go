package handlers

import (
	"context"
	"errors"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// HandleSetScrapeConfig depends on the interface, making it testable.
func HandleSetScrapeConfig(ctx context.Context, cmdID string, sm scraper.ManagerInterface, req *pb.SetScrapeConfigRequest) *pb.CommandResult {
	// A nil inner message would panic on req.YamlConfig; the per-command recover
	// swallows it and the API-side command hangs. Return a clean error instead.
	if req == nil {
		return ErrorResult(cmdID, "request cannot be nil")
	}
	if sm == nil {
		return ErrorResult(cmdID, "scraper manager not available on this agent")
	}
	// The scraper refuses, before anything changes, YAML that could scrape
	// more than discovery finds in this cluster (scraper.ValidatePushedConfig).
	err := sm.ApplyConfig(ctx, req.YamlConfig)
	if rejected := (*scraper.RejectedError)(nil); errors.As(err, &rejected) {
		return MutationRejected(cmdID, rejected.Error())
	}
	if err != nil {
		return ErrorResult(cmdID, err.Error())
	}

	return &pb.CommandResult{
		CommandId: cmdID,
		Payload: &pb.CommandResult_SetScrapeConfigResponse{
			SetScrapeConfigResponse: &pb.SetScrapeConfigResponse{Message: "Scrape config applied successfully"},
		},
	}
}
