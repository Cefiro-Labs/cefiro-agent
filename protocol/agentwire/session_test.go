package agentwire

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRenewalSignalSurvivesWrappingWithoutMatchingGenericRejections(t *testing.T) {
	require.True(t, IsRenewalRequired(fmt.Errorf("transport: %w", RenewalRequired())))
	require.False(t, IsRenewalRequired(nil))
	require.False(t, IsRenewalRequired(status.Error(codes.Unauthenticated, "invalid token")))
	signal := status.Convert(RenewalRequired()).Proto()
	signal.Code = int32(codes.PermissionDenied)
	require.False(t, IsRenewalRequired(status.FromProto(signal).Err()))
}
