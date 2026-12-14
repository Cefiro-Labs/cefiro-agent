// Package chanutil holds the agent's bounded channel send: deliver a value to
// a consumer or give up when the producer's context ends, the consumer stops,
// or a timeout elapses, without leaking a timer.
package chanutil

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrTimeout reports that the send did not complete within its timeout.
	ErrTimeout = errors.New("send timed out")
)

// SendWithin sends v on ch. It returns nil once ch accepted v, ctx.Err() when
// ctx ends first, and ErrTimeout when d elapses with ch still not accepting v (d <= 0 sets no
// timeout). When ctx, stop and a send are ready at once the choice is random,
// as in any select; a send is never lost to the timeout alone: a channel with
// room takes v however short d is.
func SendWithin[T any](ctx context.Context, ch chan<- T, v T, d time.Duration) error {
	var timeout <-chan time.Time
	if d > 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case ch <- v:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timeout:
		// A sender descheduled between starting the timer and reaching the
		// select (a loaded runner, a CPU-throttled container) finds the timer
		// fired and ch with room, and the select may pick either. Only a
		// channel that is still full once d elapsed is a timeout, so give the
		// send one last non-blocking try.
		select {
		case ch <- v:
			return nil
		default:
			return ErrTimeout
		}
	}
}
