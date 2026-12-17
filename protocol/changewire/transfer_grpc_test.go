package changewire

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
	"context"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

type transferTestServer struct {
	v1.UnimplementedAgentCommandServer
	persisted chan *v1.ChangeSet
}

func (s *transferTestServer) ReportChanges(stream v1.AgentCommand_ReportChangesServer) error {
	md, _ := metadata.FromIncomingContext(stream.Context())
	if len(md.Get("x-cefiro-report-protocol")) > 0 {
		if err := stream.Send(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{Capability}}); err != nil {
			return err
		}
	}
	a := &Assembler{}
	defer a.Close()
	for {
		frame, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		cs, err := a.Accept(frame)
		if err != nil {
			return err
		}
		if cs == nil {
			continue
		}
		s.persisted <- cs
		if err := stream.Send(&v1.ChangeResponse{Status: "ack", MessageId: cs.GetMetadata().GetMessageId()}); err != nil {
			return err
		}
	}
}
func TestGRPCFragmentReconnectAndLegacyInteroperability(t *testing.T) {
	listener := bufconn.Listen(2 << 20)
	server := grpc.NewServer(grpc.MaxRecvMsgSize(2 << 20))
	implementation := &transferTestServer{persisted: make(chan *v1.ChangeSet, 2)}
	v1.RegisterAgentCommandServer(server, implementation)
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client := v1.NewAgentCommandClient(conn)
	st, raw, err := resourcewire.Encode([]byte(`{"size":18446744073709551615,"padding":"` + strings.Repeat("x", 3<<20) + `"}`))
	require.NoError(t, err)
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "exact-large", IsFinalBatch: true}, Added: []*v1.ResourceChange{{Data: st, RawJson: raw}}}
	open := func() v1.AgentCommand_ReportChangesClient {
		stream, err := client.ReportChanges(metadata.AppendToOutgoingContext(ctx, "x-cefiro-report-protocol", "2"))
		require.NoError(t, err)
		hello, err := stream.Recv()
		require.NoError(t, err)
		require.Contains(t, hello.Capabilities, Capability)
		return stream
	}
	stream := open()
	var first *v1.ChangeSet
	err = Send(ctx, cs, 1<<20, func(_ context.Context, f *v1.ChangeSet) error { first = f; return io.ErrClosedPipe })
	require.Error(t, err)
	require.NoError(t, stream.Send(first))
	require.NoError(t, stream.CloseSend())
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
	require.Empty(t, implementation.persisted, "partial transfer must not commit")
	stream = open()
	require.NoError(t, Send(ctx, cs, 1<<20, func(_ context.Context, f *v1.ChangeSet) error { return stream.Send(f) }))
	ack, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, "exact-large", ack.MessageId)
	stored, err := resourcewire.JSON((<-implementation.persisted).Added[0])
	require.NoError(t, err)
	require.Contains(t, string(stored), "18446744073709551615")
	require.NoError(t, stream.CloseSend())
	legacy, err := client.ReportChanges(ctx)
	require.NoError(t, err)
	require.NoError(t, legacy.Send(&v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "legacy"}}))
	ack, err = legacy.Recv()
	require.NoError(t, err)
	require.Equal(t, "ack", ack.Status)
	require.Equal(t, "legacy", (<-implementation.persisted).Metadata.MessageId)
}
