package retry

import (
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"testing"
	"time"
)

func TestIdentityConflictDelay(t *testing.T) {
	require.Equal(t, 5*time.Minute, IdentityConflictDelay(status.Error(codes.AlreadyExists, "legacy")))
	for _, tc := range []struct{ hint, want time.Duration }{{90 * time.Second, 90 * time.Second}, {time.Millisecond, time.Second}, {time.Hour, 5 * time.Minute}, {-time.Second, 5 * time.Minute}} {
		st, err := status.New(codes.AlreadyExists, "leased").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(tc.hint)})
		require.NoError(t, err)
		require.Equal(t, tc.want, IdentityConflictDelay(st.Err()))
	}
}
