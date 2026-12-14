package grpcutil

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestDialTarget(t *testing.T) {
	cases := map[string]string{
		"localhost:9090":     "passthrough:///localhost:9090",
		"bufnet":             "passthrough:///bufnet",
		"10.0.0.1:44333":     "passthrough:///10.0.0.1:44333",
		"dns:///host:1234":   "dns:///host:1234", // already schemed: unchanged
		"unix:///tmp/x.sock": "unix:///tmp/x.sock",
	}
	for in, want := range cases {
		if got := DialTarget(in); got != want {
			t.Errorf("DialTarget(%q) = %q, want %q", in, got, want)
		}
	}
}

// WaitForReady must return nil once the channel reaches Ready against a live
// server — the success path of the old grpc.WithBlock behaviour.
func TestWaitForReady_ConnectsToLiveServer(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := WaitForReady(ctx, conn); err != nil {
		t.Fatalf("WaitForReady against live server returned error: %v", err)
	}
}

// WaitForReady must block until the ctx deadline (not hang, not return early)
// when the server is unreachable — the fail-fast-at-timeout behaviour the agent
// reconnection logic relies on.
func TestWaitForReady_TimesOutWhenUnreachable(t *testing.T) {
	// Reserve a port then close the listener so nothing is accepting there.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()

	start := time.Now()
	err = WaitForReady(ctx, conn)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("WaitForReady returned nil for an unreachable server; expected a timeout error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	// It must actually wait for (roughly) the deadline, not return instantly.
	if elapsed < 400*time.Millisecond {
		t.Fatalf("WaitForReady returned too early (%v); blocking semantics not preserved", elapsed)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("WaitForReady blocked far past the deadline (%v)", elapsed)
	}
}

func TestWaitForReady_ShutdownState(t *testing.T) {
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:1",
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// A closed connection is refused at once, not after the deadline.
	err = WaitForReady(ctx, conn)
	if err == nil || err.Error() != "grpc connection is shutting down" {
		t.Fatalf("want the shutdown error, got %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("WaitForReady waited for the deadline on a closed connection")
	}
}
