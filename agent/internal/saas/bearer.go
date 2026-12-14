package saas

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// TokenSource is the agent's OAuth2 token manager as its connection uses it:
// a valid token for each RPC, and RejectToken, which drops exactly the token
// an Unauthenticated answer refused and nothing else. cmd/server passes
// *auth.TokenManager as auth.TokenManagerInterface, so the compiler checks
// both methods.
type TokenSource interface {
	GetToken(ctx context.Context) (string, error)
	RejectToken(token string, err error)
}

// bearer authenticates every RPC of the connection it is installed on
// (agent-connection criteria 46 and 64), so no call site attaches a token or
// handles its rejection, and an RPC added later cannot go out without one.
//
// Each call takes its own token: a unary call at the call, a stream at its
// open. The token is the call's authorization, beside the caller's other
// metadata, which stays. Rejection is bound to that token: any error of the
// call (the unary answer, the stream's open, a Header, SendMsg or RecvMsg) is
// handed to RejectToken with the token this call carried, never the one the
// source holds when the answer arrives, so a late rejection of an older
// token cannot evict its replacement. RejectToken acts only on an
// Unauthenticated answer that does not ask for an ordinary renewal.
type bearer struct{ tokens TokenSource }

func (b bearer) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ctx, token, err := b.authorize(ctx)
	if err != nil {
		return err
	}
	err = invoker(ctx, method, req, reply, cc, opts...)
	b.tokens.RejectToken(token, err)
	return err
}

func (b bearer) stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	ctx, token, err := b.authorize(ctx)
	if err != nil {
		return nil, err
	}
	stream, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		b.tokens.RejectToken(token, err)
		return nil, err
	}
	return &authenticatedStream{ClientStream: stream, tokens: b.tokens, token: token}, nil
}

// authorize takes a token for one call and sets it as the call's
// authorization, replacing one the caller set and keeping the rest of its
// metadata. Without a token the call is not sent.
func (b bearer) authorize(ctx context.Context) (context.Context, string, error) {
	token, err := b.tokens.GetToken(ctx)
	if err != nil {
		return nil, "", fmt.Errorf("failed to get authentication token: %w", err)
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Set("authorization", "Bearer "+token)
	return metadata.NewOutgoingContext(ctx, md), token, nil
}

// authenticatedStream rejects the token the stream opened with: the API
// usually answers a refused credential on the first receive, after the open
// returned.
type authenticatedStream struct {
	grpc.ClientStream
	tokens TokenSource
	token  string
}

func (s *authenticatedStream) Header() (metadata.MD, error) {
	header, err := s.ClientStream.Header()
	s.tokens.RejectToken(s.token, err)
	return header, err
}

func (s *authenticatedStream) SendMsg(m any) error {
	err := s.ClientStream.SendMsg(m)
	s.tokens.RejectToken(s.token, err)
	return err
}

func (s *authenticatedStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	s.tokens.RejectToken(s.token, err)
	return err
}
