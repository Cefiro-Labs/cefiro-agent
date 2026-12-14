package errors

// The agent-wide retry classifier: IsTransient and the tables it falls back
// on (docs/specs/agent-connection.md, Error classification).

import (
	"errors"
	"io"
	"net"
	"strings"

	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// Transient/permanent text classification tables, used only for untyped
// errors. Package-level: they are constant and were rebuilt on every
// IsTransient call. Permanent patterns are checked first: a message carries
// more than the failure (an operation, a URL, a host name), and a host that
// contained "eof" or "timeout" used to turn a certificate failure into an
// endless retry.
var (
	// transientOverrides are permanent-looking messages that describe an
	// outage: net/http's "TLS handshake timeout" is a slow server, not a bad
	// certificate.
	transientOverrides = []string{
		"tls handshake timeout",
	}

	recoverablePatterns = []string{
		"connection refused",
		"connection reset",
		"broken pipe",
		"timeout", // also covers "i/o timeout"
		"deadline exceeded",
		"temporary failure",
		"unavailable", // gRPC Unavailable, also "503 service unavailable"
		"rate limit",
		"too many requests",
		"network is unreachable",
		"host is down",
		"no route to host",
		// EOF is not matched as text: "eof" is a substring of ordinary words and
		// host names. A dropped connection is io.EOF/io.ErrUnexpectedEOF in the
		// chain, which IsTransient checks with errors.Is.
	}

	nonRecoverablePatterns = []string{
		"authentication failed",
		"unauthorized",
		"forbidden",
		"access denied",
		"invalid credentials",
		"certificate",
		"x509:",
		"tls handshake",
		"remote error: tls:",
		"tls: first record does not look like a tls handshake",
		"protocol error",
		"malformed request",
	}
)

// permanentError is implemented by errors that know a retry cannot repair
// them, such as grpcutil's dial failure caused by a certificate problem. It is
// duck-typed so leaf packages need not import this one.
type permanentError interface {
	Permanent() bool
}

// IsTransient decides whether a failure is retried (true) or ends the attempt
// (false). It is the agent's retry classifier: the runner's redial decision
// and every retrier gate on it. Whether the connection monitor may restart
// the agent for a failure is the other classifier, ExternalConnectionFailure.
// Typed signals win over message text, and a credential denial (gRPC
// Unauthenticated/PermissionDenied, Kubernetes 401/403) is never transient
// whatever else the error wraps or says. Text matching is only a fallback for
// untyped errors. The full table is in docs/specs/agent-connection.md.
func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied:
		return false
	}
	var permanent permanentError
	if errors.As(err, &permanent) && permanent.Permanent() {
		return false
	}
	if transient, ok := kubernetesStatusTransient(err); ok {
		return transient
	}
	var httpErr *HTTPStatusError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == 429 || httpErr.StatusCode >= 500 && httpErr.StatusCode <= 599
	}

	// OAuth descriptions are not a reliable classification boundary.
	var oauthErr *oauth2.RetrieveError
	if errors.As(err, &oauthErr) && oauthErr.Response != nil {
		code := oauthErr.Response.StatusCode
		return code == 429 || code >= 500 && code <= 599
	}
	// A connection dropped mid-request.
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	// Inspect wrapped network errors.
	var netErr net.Error
	if errors.As(err, &netErr) {
		// Consider timeout errors as recoverable; avoid deprecated Temporary().
		if netErr.Timeout() {
			return true
		}
	}
	// Name resolution failures retry, including "no such host": in-cluster DNS
	// is often not ready when the pod starts and a new API record may still be
	// propagating. Exiting would only trade the bounded retry for a
	// CrashLoopBackOff with the same outcome.
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}

	// Check gRPC status codes for transient errors
	st, ok := status.FromError(err)
	if ok {
		switch st.Code() {
		case
			codes.Unavailable,
			codes.DeadlineExceeded,
			codes.ResourceExhausted:
			return true
		case codes.InvalidArgument:
			return false
		}
	}

	return transientErrorText(err)
}

// kubernetesStatusTransient classifies a Kubernetes API answer (client-go
// *StatusError) by its status: 401/403 are a ServiceAccount problem, 429, 5xx
// and the server/gateway timeouts are an API server outage. ok is false when
// err carries no Kubernetes status.
func kubernetesStatusTransient(err error) (transient, ok bool) {
	var apiStatus apierrors.APIStatus
	if !errors.As(err, &apiStatus) {
		return false, false
	}
	// 401 and 403 (and every other 4xx) fall through to false.
	switch {
	case apierrors.IsServiceUnavailable(err), apierrors.IsInternalError(err),
		apierrors.IsTooManyRequests(err), apierrors.IsServerTimeout(err),
		apierrors.IsTimeout(err):
		return true, true
	}
	code := apiStatus.Status().Code
	return code == 429 || code >= 500 && code <= 599, true
}

func transientErrorText(err error) bool {
	// IMPROVEMENT: keep the string check as a fallback for more generic errors.
	// Match case-insensitively: gRPC/wrapped errors vary in casing (e.g. the
	// Unavailable code renders as "Unavailable"), and a missed transient error
	// here stops a bounded retrier one attempt early.
	errStr := strings.ToLower(err.Error())

	for _, pattern := range transientOverrides {
		if strings.Contains(errStr, pattern) {
			return true
		}
	}
	// Permanent first: the failure is usually at the end of a message whose
	// prefix (an operation, a URL) can contain any transient-looking word.
	for _, pattern := range nonRecoverablePatterns {
		if strings.Contains(errStr, pattern) {
			return false
		}
	}
	for _, pattern := range recoverablePatterns {
		if strings.Contains(errStr, pattern) {
			return true
		}
	}

	// By default, if the error type is unknown, assume it is non-recoverable to be safe.
	return false
}
