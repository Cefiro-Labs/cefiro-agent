// Package grpcutil holds small gRPC client helpers shared across the agent.
package grpcutil

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// DialTarget adapts a plain "host:port" address for grpc.NewClient.
//
// The deprecated grpc.DialContext defaulted to the "passthrough" resolver, but
// grpc.NewClient defaults to "dns". That difference breaks bare/custom targets
// (bufconn test dialers, anything the OS dialer resolves itself) and changes
// name-resolution semantics for normal host:port endpoints. Wrapping the address
// in the explicit passthrough scheme keeps grpc.NewClient behaving exactly like
// the old DialContext default. Addresses that already carry a scheme (e.g.
// "dns:///host", "unix:///path") are returned unchanged.
func DialTarget(addr string) string {
	if strings.Contains(addr, "://") {
		return addr
	}
	return "passthrough:///" + addr
}

// WaitForReady reproduces the behaviour of the deprecated grpc.WithBlock dial
// option for connections created with grpc.NewClient.
//
// grpc.NewClient connects lazily (the channel stays IDLE until the first RPC or
// an explicit Connect), so callers that need the connection established up front
// — to fail fast when the server is unreachable, the way WithBlock did — must
// trigger and wait for it explicitly.
//
// It triggers the connection and blocks until the channel reaches Ready or ctx
// is done. Transient failures are tolerated (the channel keeps retrying with its
// own backoff) exactly as WithBlock did — only a ctx deadline/cancel or a
// channel shutdown ends the wait. On a deadline the returned error is a
// *NotReadyError that wraps ctx.Err() and carries the channel's last
// connection error, so a TLS or certificate failure is not reported as a bare
// "context deadline exceeded"; a cancellation returns ctx.Err() unchanged.
//
// On error the caller still owns conn and is responsible for closing it.
func WaitForReady(ctx context.Context, conn *grpc.ClientConn) error {
	conn.Connect()
	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			return nil
		}
		if state == connectivity.Shutdown {
			return fmt.Errorf("grpc connection is shutting down")
		}
		if !conn.WaitForStateChange(ctx, state) {
			// ctx deadline exceeded or cancelled before reaching Ready.
			if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return ctx.Err()
			}
			last := lastConnectionError(ctx, conn)
			if last == "" {
				return ctx.Err()
			}
			return &NotReadyError{Cause: ctx.Err(), LastConnectionError: last}
		}
	}
}

// lastConnectionErrorProbe bounds the probe that recovers the channel's last
// connection error after the wait timed out.
const lastConnectionErrorProbe = time.Second

// probeMethod names no real service. A fail-fast RPC on a channel in
// TRANSIENT_FAILURE fails at once with the last connection error, which grpc
// exposes no other way; the method only reaches a server if the channel has
// become Ready meanwhile, and then the server answers Unimplemented.
const probeMethod = "/cefiro.agent.grpcutil.v1.ConnectionProbe/LastError"

// lastConnectionError returns the reason the channel is not Ready, or "".
func lastConnectionError(ctx context.Context, conn *grpc.ClientConn) string {
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lastConnectionErrorProbe)
	defer cancel()
	err := conn.Invoke(probeCtx, probeMethod, &emptypb.Empty{}, &emptypb.Empty{})
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unavailable {
		return ""
	}
	return st.Message()
}

// LastConnectionError probes a channel that is not Ready for its last
// connection error, and reports whether redialling cannot repair it (the
// same classification as NotReadyError.Permanent). It returns "", false when
// the channel has no recorded failure.
func LastConnectionError(ctx context.Context, conn *grpc.ClientConn) (string, bool) {
	last := lastConnectionError(ctx, conn)
	if last == "" {
		return "", false
	}
	return last, permanentConnectionError(last)
}

// NotReadyError is a dial that did not reach Ready before its deadline.
type NotReadyError struct {
	// Cause is the context error that ended the wait.
	Cause error
	// LastConnectionError is the channel's last transport failure.
	LastConnectionError string
}

func (e *NotReadyError) Error() string {
	return fmt.Sprintf("%v; last connection error: %s", e.Cause, e.LastConnectionError)
}

func (e *NotReadyError) Unwrap() error { return e.Cause }

// Permanent reports a failure that redialling cannot repair: certificate
// verification, a TLS peer that refuses the handshake (including a missing or
// rejected client certificate), or TLS spoken to a plaintext server. Anything
// else (name resolution, refused or reset connections, handshake timeouts or
// EOFs) stays transient. errors.IsTransient honours this method.
func (e *NotReadyError) Permanent() bool {
	return permanentConnectionError(e.LastConnectionError)
}

// tlsCompanions are the phrases that make a "tls:" clause a configuration
// failure: a certificate problem, a handshake or alert the peer sent, or a
// plaintext peer.
var tlsCompanions = []string{"certificate", "handshake failure", "first record does not look like", "remote error"}

// permanentConnectionError classifies a channel's last connection error. It
// reads only TLS text: an "x509:" clause, or a "tls:" clause together with
// one of tlsCompanions. The message also carries the dialer's error, which
// names the API host ("dial tcp: lookup <host> on <dns>: no such host"), so
// matching "certificate" anywhere made a DNS failure for a host such as
// certificate-gw.example permanent and the agent exited instead of retrying.
func permanentConnectionError(msg string) bool {
	msg = strings.ToLower(msg)
	if hasClause(msg, "x509:") {
		return true
	}
	if !hasClause(msg, "tls:") {
		return false
	}
	for _, phrase := range tlsCompanions {
		if strings.Contains(msg, phrase) {
			return true
		}
	}
	return false
}

// hasClause reports whether marker starts a clause of msg: at its start,
// after a quote, or after the ": " that joins wrapped errors. A host name
// never does: the dialer always prefixes it ("lookup x509: no such host",
// "dial tcp tls:443"), and it cannot hold ':' itself.
func hasClause(msg, marker string) bool {
	for rest, offset := msg, 0; ; {
		i := strings.Index(rest, marker)
		if i < 0 {
			return false
		}
		at := offset + i
		if at == 0 || msg[at-1] == '"' || strings.HasSuffix(msg[:at], ": ") {
			return true
		}
		offset = at + len(marker)
		rest = msg[offset:]
	}
}
