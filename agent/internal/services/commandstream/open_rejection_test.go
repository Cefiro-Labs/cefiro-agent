package commandstream

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

func TestInitialSendEOFStopsReadingOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &bidirectionalCommandStream{sendErr: io.EOF, failsLeft: -1, recvCh: make(chan *v1.Command)}
		sm := testStreamManager(t, &mockAgentCommandClient{stream: stream})
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		sm.run.set(ctx)
		require.ErrorIs(t, sm.createStream(sm.run.get()), context.DeadlineExceeded)
		installed, _ := sm.mgr.Snapshot()
		require.Nil(t, installed)
	})
}

type earlyRejectServer struct {
	v1.UnimplementedAgentCommandServer
}

func (earlyRejectServer) CommandStream(v1.AgentCommand_CommandStreamServer) error {
	return status.Error(codes.Unauthenticated, "revoked credential")
}

// Spec: agent-connection.md criterion 46. The API refuses the opening's
// credential before the agent's first Send: the start reads the real gRPC
// status behind the send's EOF, and the connection rejects the stream's
// token once.
func TestInitialSendEOFReadsRealGRPCStatusAndRejectsToken(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, earlyRejectServer{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); listener.Close() })
	tokens := &testTokens{token: "revoked-token"}
	client := v1.NewAgentCommandClient(dialBufconn(t, listener, tokens))
	sm := testStreamManager(t, client)
	sm.mgr = streamutil.NewManager(func(ctx context.Context) (grpc.BidiStreamingClient[v1.CommandResult, v1.Command], error) {
		stream, err := client.CommandStream(ctx)
		if err != nil {
			return nil, err
		}
		// Force rejection before the first Send, without consuming Recv.
		_, _ = stream.Header()
		return stream, nil
	}, resultSendTimeout)
	require.Equal(t, codes.Unauthenticated, status.Code(sm.createStream(sm.run.get())))
	require.EqualValues(t, 1, tokens.rejected.Load())
	installed, _ := sm.mgr.Snapshot()
	require.Nil(t, installed)
}

func TestInitialSendEOFPreservesServerRejection(t *testing.T) {
	for _, code := range []codes.Code{codes.Unauthenticated, codes.AlreadyExists, codes.PermissionDenied} {
		stream := &bidirectionalCommandStream{sendErr: io.EOF, failsLeft: -1, recvErr: status.Error(code, "rejected")}
		sm := testStreamManager(t, &mockAgentCommandClient{stream: stream})
		require.Equal(t, code, status.Code(sm.createStream(sm.run.get())))
		require.True(t, stream.recvOnce)
		installed, _ := sm.mgr.Snapshot()
		require.Nil(t, installed)
	}
}
