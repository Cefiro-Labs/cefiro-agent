// Package instance provides the agent process's instance identity, sent as
// gRPC metadata on every AgentCommand RPC. The API uses it to enforce
// single-instance ownership of an agent identity: the same process may
// reconnect freely, but a SECOND process presenting the same credentials
// (cloned secret, accidental replicas>1, zombie pod) is rejected with
// ALREADY_EXISTS instead of silently evicting the incumbent.
package instance

import (
	"context"
	"os"
	"sync"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// id is fixed for the process lifetime: reconnects keep it (so they replace
// this process's own sessions), restarts get a fresh one.
var id = uuid.NewString()

// ID returns the process-lifetime instance identifier.
func ID() string { return id }

// name is read once: the host name of a running pod does not change.
var name = sync.OnceValue(func() string {
	host, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return host
})

// Name returns a human-readable instance label for diagnostics — in
// Kubernetes the hostname is the pod name.
func Name() string { return name() }

// UnaryClientInterceptor and StreamClientInterceptor set the instance headers
// on every RPC of the ClientConn they are installed on (saas.Client installs
// both on the agent's single connection), so no call site can forget them.
// They replace any value a caller set: the identity is the process's.
func UnaryClientInterceptor(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	return invoker(withHeaders(ctx), method, req, reply, cc, opts...)
}

// StreamClientInterceptor: see UnaryClientInterceptor.
func StreamClientInterceptor(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return streamer(withHeaders(ctx), desc, cc, method, opts...)
}

func withHeaders(ctx context.Context) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Set(agentwire.InstanceIDHeader, ID())
	md.Set(agentwire.InstanceNameHeader, Name())
	return metadata.NewOutgoingContext(ctx, md)
}
