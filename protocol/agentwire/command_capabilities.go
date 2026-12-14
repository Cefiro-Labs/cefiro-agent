package agentwire

import (
	"context"

	"google.golang.org/grpc/metadata"
)

// CommandCapabilitiesHeader lists, on CommandStream, the command-protocol
// capabilities of the agent that opened it. Bound to that stream: an older
// agent reconnecting opens a stream without it.
const CommandCapabilitiesHeader = "x-cefiro-command-capabilities"

// WithCommandCapabilities adds the agent's command capabilities to the
// outgoing metadata of a CommandStream opening.
func WithCommandCapabilities(ctx context.Context, capabilities ...string) context.Context {
	pairs := make([]string, 0, 2*len(capabilities))
	for _, capability := range capabilities {
		pairs = append(pairs, CommandCapabilitiesHeader, capability)
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...)
}

// HasCommandCapability reports whether the CommandStream whose incoming
// context is ctx advertised capability.
func HasCommandCapability(ctx context.Context, capability string) bool {
	md, _ := metadata.FromIncomingContext(ctx)
	for _, value := range md.Get(CommandCapabilitiesHeader) {
		if value == capability {
			return true
		}
	}
	return false
}

// CommandCapabilities returns the capabilities the CommandStream whose incoming
// context is ctx advertised, in the order sent. It is empty for an older agent
// whose stream carried none: its capabilities are unknown, not absent.
func CommandCapabilities(ctx context.Context) []string {
	md, _ := metadata.FromIncomingContext(ctx)
	return append([]string(nil), md.Get(CommandCapabilitiesHeader)...)
}
