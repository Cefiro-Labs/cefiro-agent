package background

import "context"

// WaitDone waits within ctx for done to close: the bounded wait of every stop
// that joins an owner. It returns nil once done is closed, or ctx's error
// when ctx ends first. A done that is already closed wins over a ctx that has
// already ended, so a caller with a spent budget still sees a finished owner
// as finished; a timeout is never proof that the owner has returned.
func WaitDone(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
