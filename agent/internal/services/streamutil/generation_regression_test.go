package streamutil

import (
	"context"
	"errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestReconnector_RejectionDuringOpenCannotPublishUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		rejected := status.Error(codes.AlreadyExists, "lease held")
		// The loop runs on its own goroutine; fake time orders it, not memory.
		var opens, ups atomic.Int32
		r.Reestablish = func(context.Context) error { opens.Add(1); r.NoteDown(rejected); r.Trigger(ctx, nil); return nil }
		r.OnUp = func() { ups.Add(1) }
		done := make(chan struct{})
		go func() { r.Trigger(ctx, nil); close(done) }()
		synctest.Wait() // the loop is parked in the cooldown after the rejected opening
		if opens.Load() != 1 || ups.Load() != 0 || r.LastDownErr() != rejected {
			t.Fatalf("opens=%d up=%d last down=%v", opens.Load(), ups.Load(), r.LastDownErr())
		}
		// The rejection keeps the identity-conflict pacing: the next opening
		// comes exactly five minutes later, not before.
		time.Sleep(5*time.Minute - time.Nanosecond)
		synctest.Wait()
		if opens.Load() != 1 {
			t.Fatalf("retry hint lost: opened again after %s", 5*time.Minute-time.Nanosecond)
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if opens.Load() != 2 || ups.Load() != 0 {
			t.Fatalf("opens=%d up=%d after the cooldown", opens.Load(), ups.Load())
		}
		cancel()
		<-done
		if r.IsReconnecting() {
			t.Fatal("the cancelled loop kept its guard")
		}
	})
}

func TestReconnector_SendFailureDuringActivationIsNotLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		opens, ups := 0, 0
		r.Reestablish = func(context.Context) error { opens++; return nil }
		r.OnUp = func() {
			ups++
			if ups == 1 && r.Trigger(context.Background(), nil) {
				t.Error("competing loop started")
			}
		}
		paused := waited(func() { r.Trigger(t.Context(), nil) })
		if opens != 2 || ups != 2 || paused <= 0 || paused > r.Cooldown {
			t.Fatalf("opens=%d ups=%d paused=%s", opens, ups, paused)
		}
	})
}

type generationStream struct {
	grpc.BidiStreamingClient[int, int]
	entered chan struct{}
	release <-chan struct{}
	ctx     context.Context
}

func (s *generationStream) Send(*int) error {
	if s.entered != nil {
		close(s.entered)
	}
	if s.release != nil {
		<-s.release
	}
	return io.EOF
}
func (s *generationStream) Context() context.Context { return s.ctx }

func TestManager_CloseFencesDelayedOpen(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var opened *generationStream
	m := NewManager(func(ctx context.Context) (grpc.BidiStreamingClient[int, int], error) {
		opened = &generationStream{ctx: ctx}
		close(entered)
		<-release
		return opened, nil
	}, time.Second)
	done := make(chan error, 1)
	go func() { _, err := m.Open(context.Background()); done <- err }()
	<-entered
	m.Close()
	close(release)
	if err := <-done; !errors.Is(err, ErrSuperseded) {
		t.Fatalf("late open: %v", err)
	}
	if m.Connected() || opened.Context().Err() == nil {
		t.Fatal("closed manager installed an uncanceled late stream")
	}
}

// openingManager builds a Manager whose successive Opens install streams in
// order, the way production installs every stream.
func openingManager(t *testing.T, streams ...*generationStream) *Manager[int, int] {
	t.Helper()
	next := 0
	return NewManager(func(context.Context) (grpc.BidiStreamingClient[int, int], error) {
		if next == len(streams) {
			t.Error("unexpected stream open")
			return nil, io.EOF
		}
		next++
		return streams[next-1], nil
	}, time.Second)
}

func TestManager_SupersededSendCannotInvalidateReplacement(t *testing.T) {
	release := make(chan struct{})
	old := &generationStream{entered: make(chan struct{}), release: release}
	m := openingManager(t, old, &generationStream{})
	if _, err := m.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { n := 1; done <- m.Send(context.Background(), &n) }()
	<-old.entered
	replacement, err := m.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; !errors.Is(err, ErrSuperseded) {
		t.Fatalf("retired send error not classified: %v", err)
	}
	if installed, _ := m.Snapshot(); installed != replacement {
		t.Fatal("retired send replaced current stream")
	}
}

func TestManager_CancelledSendCannotTakeAvailableTurn(t *testing.T) {
	sent := make(chan struct{})
	m := openingManager(t, &generationStream{entered: sent})
	if _, err := m.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n := 1
	if err := m.Send(ctx, &n); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	select {
	case <-sent:
		t.Fatal("cancelled caller sent a message")
	default:
	}
}
