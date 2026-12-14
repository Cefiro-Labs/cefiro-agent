// Package agentwire defines transport-level agent session contracts.
package agentwire

import (
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const sessionDomain = "agent.cefiro.io"
const sessionExpired = "SESSION_AUTHORIZATION_EXPIRED"

// ReportHello is an empty non-final report used to elicit a legacy ACK when a
// peer does not announce capabilities. It never represents an inventory scan.
const ReportHello = "session:hello"

// RenewalRequired ends an authorized session without claiming its token was
// rejected. Reopening revalidates membership and may reuse an unexpired token.
func RenewalRequired() error {
	s, err := status.New(codes.Unauthenticated, "stream authorization expired; reconnect").WithDetails(
		&errdetails.ErrorInfo{Domain: sessionDomain, Reason: sessionExpired},
	)
	if err != nil {
		return status.Error(codes.Unauthenticated, "stream authorization expired; reconnect")
	}
	return s.Err()
}

// IsRenewalRequired identifies a planned authorization renewal from a peer.
func IsRenewalRequired(err error) bool {
	if status.Code(err) != codes.Unauthenticated {
		return false
	}
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Domain == sessionDomain && info.Reason == sessionExpired {
			return true
		}
	}
	return false
}
