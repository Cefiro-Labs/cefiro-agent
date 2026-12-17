package streamutil

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Spec: agent-connection.md criterion 51. The ordinary disconnects whose
// first short-lived occurrence reconnects without a pause.
func TestIsExpectedDisconnect(t *testing.T) {
	assert.False(t, IsExpectedDisconnect(nil))
	assert.True(t, IsExpectedDisconnect(fmt.Errorf("recv: %w", agentwire.RenewalRequired())))
	assert.True(t, IsExpectedDisconnect(io.EOF))
	assert.True(t, IsExpectedDisconnect(status.Error(codes.Unavailable, "down")))
	assert.True(t, IsExpectedDisconnect(status.Error(codes.Canceled, "cancelled")))
	assert.True(t, IsExpectedDisconnect(context.Canceled))
	assert.True(t, IsExpectedDisconnect(ErrNoStream))
	assert.True(t, IsExpectedDisconnect(fmt.Errorf("wrapped: %w", ErrNoStream)))
	assert.False(t, IsExpectedDisconnect(status.Error(codes.Internal, "boom")))
	assert.False(t, IsExpectedDisconnect(context.DeadlineExceeded))
}

func TestIsStreamError_SupersetOfExpectedDisconnect(t *testing.T) {
	// Every ordinary disconnect of the installed stream is stream-level; a
	// retired generation's failure is an expected disconnect too, but not one
	// that may replace the stream.
	for _, err := range []error{io.EOF, context.Canceled, ErrNoStream, status.Error(codes.Unavailable, "x")} {
		assert.True(t, IsStreamError(err), "%v", err)
	}
	assert.True(t, IsExpectedDisconnect(ErrSuperseded))
	assert.False(t, IsStreamError(ErrSuperseded))
	assert.False(t, IsStreamError(fmt.Errorf("send: %w", ErrSuperseded)))
	// Plus the wedged-send timeout and auth/internal stream faults.
	assert.True(t, IsStreamError(context.DeadlineExceeded))
	assert.True(t, IsStreamError(fmt.Errorf("timeout sending message: %w", context.DeadlineExceeded)))
	assert.True(t, IsStreamError(status.Error(codes.Internal, "boom")))
	assert.True(t, IsStreamError(status.Error(codes.Unauthenticated, "expired")))
	// Payload-level errors are not stream errors.
	assert.False(t, IsStreamError(status.Error(codes.ResourceExhausted, "too large")))
	assert.False(t, IsStreamError(fmt.Errorf("marshal failure")))
	assert.False(t, IsStreamError(nil))
}
