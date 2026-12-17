package scraper

import (
	"context"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// ManagerInterface is what the command stream needs from the Prometheus scrape
// manager: dynamic configuration and the send stream. Consumers depend on this
// instead of *Manager so tests can inject a stub. Its lifecycle (Run, then
// StopContext once Run returned) is the orchestrator's, through a
// lifecycle.LoopComponent.
type ManagerInterface interface {
	// ApplyConfig applies a new Prometheus scrape configuration from a YAML
	// string. *Manager validates it first and refuses one outside the
	// pushed-configuration rules with a *RejectedError, having changed
	// nothing. *Manager does not read ctx: Prometheus' reloads cannot be
	// cancelled, so a deadline does not bound the apply.
	ApplyConfig(ctx context.Context, configYAML string) error

	// SetResultSender provides the serialized callback used to ship scraped
	// metrics up the command stream as CommandResults. It must enqueue onto the
	// stream's single sender (never call stream.Send directly — concurrent Send
	// on one gRPC stream corrupts it). It must not evict messages it already
	// accepted: one flush is many messages, in order. It may wait for room,
	// bounded, and then return an error wrapping ErrNoRoom, which stops the
	// flush. Passing nil detaches the sender.
	SetResultSender(send func(*pb.CommandResult) error)
}

// Fails the build if the real implementation ever drifts from the contract.
var _ ManagerInterface = (*Manager)(nil)
