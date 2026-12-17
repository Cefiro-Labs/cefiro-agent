package saas

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

// The connection takes the real token manager through the owner's contract:
// a method of TokenSource missing from it, or renamed in auth, fails the
// build.
var _ TokenSource = auth.TokenManagerInterface(nil)

// scriptedAPI records the bearer token of every call and answers each with
// the next error in answers (a reply once they run out). The held call
// blocks until release is closed and takes its answer then.
type scriptedAPI struct {
	mu      sync.Mutex
	seen    []string
	answers []error
	hold    int // 1-based call number to hold; 0 holds none
	held    chan struct{}
	release chan struct{}
}

func (a *scriptedAPI) handle(_ any, stream grpc.ServerStream) error {
	method, _ := grpc.MethodFromServerStream(stream)
	md, _ := metadata.FromIncomingContext(stream.Context())
	a.mu.Lock()
	a.seen = append(a.seen, strings.TrimPrefix(strings.Join(md.Get("authorization"), ","), "Bearer "))
	call := len(a.seen)
	a.mu.Unlock()
	if call == a.hold {
		close(a.held)
		<-a.release
	}
	a.mu.Lock()
	var answer error
	if len(a.answers) > 0 {
		answer, a.answers = a.answers[0], a.answers[1:]
	}
	a.mu.Unlock()
	if answer != nil {
		return answer
	}
	if isUnary(method) {
		if err := stream.RecvMsg(&emptypb.Empty{}); err != nil {
			return err
		}
	}
	return stream.SendMsg(&emptypb.Empty{})
}

func (a *scriptedAPI) answerNext(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.answers = []error{err}
}

func (a *scriptedAPI) lastToken() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.seen[len(a.seen)-1]
}

func isUnary(method string) bool {
	return slices.ContainsFunc(v1.AgentCommand_ServiceDesc.Methods, func(m grpc.MethodDesc) bool {
		return method == "/"+v1.AgentCommand_ServiceDesc.ServiceName+"/"+m.MethodName
	})
}

// call issues method on conn and returns the answer the agent reads: a unary
// call's error, or a stream's first receive.
func call(ctx context.Context, conn *grpc.ClientConn, method string) error {
	if isUnary(method) {
		return conn.Invoke(ctx, method, &emptypb.Empty{}, &emptypb.Empty{})
	}
	for _, s := range v1.AgentCommand_ServiceDesc.Streams {
		if method != "/"+v1.AgentCommand_ServiceDesc.ServiceName+"/"+s.StreamName {
			continue
		}
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{StreamName: s.StreamName, ServerStreams: s.ServerStreams, ClientStreams: s.ClientStreams}, method)
		if err != nil {
			return err
		}
		return stream.RecvMsg(&emptypb.Empty{})
	}
	panic("unknown method " + method)
}

// newIssuingTokenManager is the agent's token manager against a token
// endpoint that issues a new token at every request, counted in issued.
func newIssuingTokenManager(t *testing.T, issued *atomic.Int32) *auth.TokenManager {
	t.Helper()
	hydra := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := issued.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"ory_at_issued_token_%d","token_type":"bearer","expires_in":3600}`, n)
	}))
	t.Cleanup(hydra.Close)
	host, port, err := net.SplitHostPort(strings.TrimPrefix(hydra.URL, "http://"))
	require.NoError(t, err)
	portNumber, err := strconv.Atoi(port)
	require.NoError(t, err)
	tm := auth.NewTokenManager(slog.New(slog.NewTextHandler(io.Discard, nil)), config.APIConfig{
		ClientID: "agent", ClientSecret: "secret", Host: host,
		HTTP: config.HTTPConfig{Scheme: "http", Port: portNumber, TokenPath: "/oauth2/token"},
	})
	t.Cleanup(func() { _ = tm.StopContext(context.Background()) })
	return tm
}

// Spec: agent-connection.md criteria 46 and 64, for every RPC of the
// AgentCommand service (walked from its descriptor) and through the real
// token manager. Two calls carry the same token: one is answered late. The
// other is refused with Unauthenticated, which drops exactly that token, so
// the next call renews. The late call's Unauthenticated, for the token it
// carried, arrives after the replacement was issued and never evicts it; a
// success, another code or a renewal-required answer evicts nothing.
func TestUnauthenticatedRejectsTheTokenUsed(t *testing.T) {
	desc := v1.AgentCommand_ServiceDesc
	var methods []string
	for _, m := range desc.Methods {
		methods = append(methods, "/"+desc.ServiceName+"/"+m.MethodName)
	}
	for _, s := range desc.Streams {
		methods = append(methods, "/"+desc.ServiceName+"/"+s.StreamName)
	}
	for _, method := range methods {
		t.Run(method, func(t *testing.T) {
			var issued atomic.Int32
			tm := newIssuingTokenManager(t, &issued)
			first, err := tm.GetToken(t.Context())
			require.NoError(t, err)

			api := &scriptedAPI{hold: 1, held: make(chan struct{}), release: make(chan struct{})}
			listener := bufconn.Listen(bufSize)
			server := grpc.NewServer(grpc.UnknownServiceHandler(api.handle))
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)
			client, err := Dial("bufnet", false, nil, tm,
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(client.Close)
			conn := client.Conn()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			unauthenticated := status.Error(codes.Unauthenticated, "token revoked")

			// Call 1 carries the first token and is held: its answer comes late.
			late := make(chan error, 1)
			go func() { late <- call(ctx, conn, method) }()
			<-api.held
			// Call 2 carries the first token too and is refused: that token is dropped.
			api.answerNext(unauthenticated)
			require.Equal(t, codes.Unauthenticated, status.Code(call(ctx, conn, method)))
			require.Equal(t, first, api.lastToken())
			// Call 3 renews: the replacement goes out.
			api.answerNext(nil)
			require.NoError(t, call(ctx, conn, method))
			replacement := api.lastToken()
			require.NotEqual(t, first, replacement, "the rejected token was sent again")
			require.EqualValues(t, 2, issued.Load())

			// Call 1's answer arrives now: Unauthenticated, for the first token.
			api.answerNext(unauthenticated)
			close(api.release)
			require.Equal(t, codes.Unauthenticated, status.Code(<-late))
			for _, answer := range []error{
				nil,
				status.Error(codes.PermissionDenied, "forbidden"),
				status.Error(codes.Unavailable, "API restarting"),
				agentwire.RenewalRequired(),
			} {
				api.answerNext(answer)
				_ = call(ctx, conn, method)
				require.Equal(t, replacement, api.lastToken(), "the replacement was evicted after %v", answer)
			}
			require.NoError(t, call(ctx, conn, method))
			require.Equal(t, replacement, api.lastToken())
			require.EqualValues(t, 2, issued.Load(), "a late rejection or another code renewed the token")
		})
	}
}

// rejectionTokens hands out current and records the last token rejected.
type rejectionTokens struct {
	current, rejected string
}

func (s *rejectionTokens) GetToken(context.Context) (string, error) { return s.current, nil }
func (s *rejectionTokens) RejectToken(token string, err error) {
	if err != nil {
		s.rejected = token
	}
}

// refusingStream refuses every Header, SendMsg and RecvMsg.
type refusingStream struct {
	grpc.ClientStream
}

func (refusingStream) Header() (metadata.MD, error) {
	return nil, status.Error(codes.Unauthenticated, "invalid token")
}
func (refusingStream) SendMsg(any) error { return status.Error(codes.Unauthenticated, "invalid token") }
func (refusingStream) RecvMsg(any) error { return status.Error(codes.Unauthenticated, "invalid token") }

// Spec: agent-connection.md criteria 46 and 64. A stream's rejection, at its
// open or on any later Header, SendMsg or RecvMsg, names the token the stream
// opened with, even when the token source holds another one by then.
func TestStreamRejectionRefersToOpeningToken(t *testing.T) {
	for _, at := range []string{"open", "header", "send", "recv"} {
		t.Run(at, func(t *testing.T) {
			tokens := &rejectionTokens{current: "old-credential"}
			stream, err := bearer{tokens: tokens}.stream(t.Context(), &grpc.StreamDesc{}, nil, "/stream",
				func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
					if at == "open" {
						return nil, status.Error(codes.Unauthenticated, "invalid token")
					}
					return refusingStream{}, nil
				})
			if at != "open" {
				require.NoError(t, err)
				tokens.current = "new-credential"
				switch at {
				case "header":
					_, err = stream.Header()
				case "send":
					err = stream.SendMsg(&emptypb.Empty{})
				case "recv":
					err = stream.RecvMsg(&emptypb.Empty{})
				}
			}
			require.Equal(t, codes.Unauthenticated, status.Code(err))
			require.Equal(t, "old-credential", tokens.rejected)
		})
	}
}
