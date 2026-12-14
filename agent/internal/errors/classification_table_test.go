package errors

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"syscall"
	"testing"

	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// permanentDial stands for a failure whose Permanent() method says no retry
// can fix it (a dial that failed on its certificate).
type permanentDial struct{}

func (permanentDial) Error() string   { return "dial: x509: certificate signed by unknown authority" }
func (permanentDial) Permanent() bool { return true }

// peerAnswer stands for an error the agent derives from a peer's answer (the
// token endpoint's malformed access token, auth.errMalformedAccessToken).
type peerAnswer struct{}

func (peerAnswer) Error() string       { return "token endpoint returned a malformed access token" }
func (peerAnswer) RemoteFailure() bool { return true }

func oauthStatus(code int) error {
	return &oauth2.RetrieveError{Response: &http.Response{StatusCode: code}}
}

// Spec: docs/specs/agent-connection.md, Error classification, and criterion
// 17. One row per error class of the table, asserting both classifiers:
// IsTransient (retry or stop) and ExternalConnectionFailure (the connection
// monitor never restarts for it). The monitor classifies by origin: whatever
// the API, the token endpoint or the network answered is remote, whatever the
// agent detected in itself is internal. restart is nil for a class that never
// reaches the monitor (only the pre-flight and the dial build it, and they
// exit on their own).
func TestErrorClassificationTable(t *testing.T) {
	yes, no := true, false
	for _, row := range []struct {
		name      string
		err       error
		transient bool
		restart   *bool
	}{
		{"gRPC Unauthenticated", status.Error(codes.Unauthenticated, "token expired, retry"), false, &no},
		{"gRPC PermissionDenied", fmt.Errorf("open: %w", status.Error(codes.PermissionDenied, "not a member")), false, &no},
		{"gRPC Unavailable", status.Error(codes.Unavailable, "API restarting"), true, &no},
		{"gRPC DeadlineExceeded", status.Error(codes.DeadlineExceeded, "deadline"), true, &no},
		{"gRPC ResourceExhausted (API transfer slots)", status.Error(codes.ResourceExhausted, "report transfer concurrency exhausted"), true, &no},
		{"gRPC AlreadyExists (identity conflict)", status.Error(codes.AlreadyExists, "agent identity in use"), false, &no},
		{"gRPC InvalidArgument", status.Error(codes.InvalidArgument, "connection refused"), false, &no},
		{"gRPC FailedPrecondition", status.Error(codes.FailedPrecondition, "API did not negotiate report-v2"), false, &no},
		{"gRPC Unimplemented", status.Error(codes.Unimplemented, "unknown method"), false, &no},
		{"gRPC Internal from the API", status.Error(codes.Internal, "handler failed"), false, &no},
		{"gRPC Unknown from the API", status.Error(codes.Unknown, "handler failed"), false, &no},
		{"gRPC Aborted from the API", status.Error(codes.Aborted, "handler failed"), false, &no},
		{"gRPC DataLoss from the API", status.Error(codes.DataLoss, "handler failed"), false, &no},
		{"gRPC Canceled from the API", status.Error(codes.Canceled, "handler cancelled"), false, &no},
		{"gRPC NotFound from the API", status.Error(codes.NotFound, "no such agent"), false, &no},
		{"command stream acceptance timeout (the API's opening)", status.Error(codes.DeadlineExceeded, "command stream acceptance timed out"), true, &no},
		{"report negotiation timeout (the API's opening)", status.Error(codes.DeadlineExceeded, "context deadline exceeded"), true, &no},
		{"persistence receipt timeout (the API's persistence)", status.Error(codes.Unavailable, "report persistence receipt not received: context deadline exceeded"), true, &no},
		{"io.EOF", fmt.Errorf("recv: %w", io.EOF), true, &no},
		{"io.ErrUnexpectedEOF", io.ErrUnexpectedEOF, true, &no},
		{"context.DeadlineExceeded", fmt.Errorf("send: %w", context.DeadlineExceeded), true, &no},
		{"net.Error timeout", &net.OpError{Op: "read", Net: "tcp", Err: timeoutError{}}, true, &no},
		{"net.DNSError", &net.DNSError{Err: "no such host", Name: "api.example", IsNotFound: true}, true, &no},
		{"net.Error refused", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connect: connection refused")}, true, &no},
		{"OAuth RetrieveError 503", oauthStatus(http.StatusServiceUnavailable), true, &no},
		{"OAuth RetrieveError 429", oauthStatus(http.StatusTooManyRequests), true, &no},
		{"OAuth RetrieveError 401", oauthStatus(http.StatusUnauthorized), false, &no},
		{"malformed access token", fmt.Errorf("failed to get authentication token: %w", peerAnswer{}), false, &no},
		{"receive watchdog after acceptance (local)", LocalFailure(status.Error(codes.DeadlineExceeded, "command stream receive progress timed out")), true, &yes},
		{"control-reply queue full (local)", LocalFailure(status.Error(codes.ResourceExhausted, "command control reply queue full")), true, &yes},
		{"reader panic (local)", errors.New("receive commands panic: index out of range"), false, &yes},
		{"reconnect loop panic (local)", errors.New("reconnection panic: nil map"), false, &yes},
		{"HTTPStatusError 503 (pre-flight)", &HTTPStatusError{StatusCode: http.StatusServiceUnavailable}, true, nil},
		{"HTTPStatusError 404 (pre-flight)", &HTTPStatusError{StatusCode: http.StatusNotFound}, false, nil},
		{"Kubernetes 503 (pre-flight)", apierrors.NewServiceUnavailable("apiserver down"), true, nil},
		{"Kubernetes 403 (pre-flight)", apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "x", errors.New("denied")), false, nil},
		{"Permanent() (dial, RBAC review)", permanentDial{}, false, nil},
		// Errors that reach the classifier only as text (a wrapped message, a
		// library's string): matched case-insensitively.
		{"text: connection reset by peer", errors.New("connection reset by peer"), true, nil},
		{"text: context deadline exceeded", errors.New("context deadline exceeded"), true, nil},
		{"text: temporary DNS failure", errors.New("temporary failure in name resolution"), true, nil},
		{"text: 503 service unavailable", errors.New("503 service unavailable"), true, nil},
		{"text: gRPC Unavailable rendered as text", errors.New("rpc error: code = Unavailable desc = transport is closing"), true, nil},
		{"text: rate limit", errors.New("rate limit exceeded"), true, nil},
		{"text: too many requests", errors.New("too many requests"), true, nil},
		{"text: broken pipe", errors.New("write: broken pipe"), true, nil},
		{"text: matching is case-insensitive", errors.New("Connection Refused"), true, nil},
		{"text: authentication failed", errors.New("authentication failed"), false, nil},
		{"text: TLS handshake failure", errors.New("tls handshake failed"), false, nil},
		{"text: invalid argument", errors.New("invalid argument"), false, nil},
		{"text: permission denied", errors.New("permission denied"), false, nil},
		{"text: an unknown error", errors.New("some other error"), false, nil},
		{"syscall ECONNREFUSED", syscall.ECONNREFUSED, true, nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			if got := IsTransient(row.err); got != row.transient {
				t.Errorf("IsTransient(%v) = %t, want %t", row.err, got, row.transient)
			}
			if row.restart == nil {
				return
			}
			if got := !ExternalConnectionFailure(row.err); got != *row.restart {
				t.Errorf("the monitor may restart for %v: %t, want %t", row.err, got, *row.restart)
			}
		})
	}
	if IsTransient(nil) {
		t.Error("a nil error is not transient")
	}
	if ExternalConnectionFailure(nil) || IsLocalFailure(nil) || LocalFailure(nil) != nil {
		t.Error("a nil error is neither remote nor local")
	}
}
