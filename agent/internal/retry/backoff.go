package retry

import (
	"math"
	"time"
)

// DefaultMaxBackoff caps a Backoff whose Max is unset. Configuration rejects
// max_reconnect_delay <= 0, so this is only a guard for callers that build a
// Backoff by hand: no reconnect wait is ever unbounded.
const DefaultMaxBackoff = 5 * time.Minute

// Backoff is the agent's single reconnect policy, shared by the startup retry
// and the API redial loop: exponential growth by Multiplier from Initial,
// never above Max, never overflowing a Duration.
type Backoff struct {
	Initial    time.Duration
	Max        time.Duration
	Multiplier float64
}

// normalized returns a policy with a finite positive cap, a positive start no
// larger than the cap, and a finite multiplier >= 1.
func (b Backoff) normalized() Backoff {
	if b.Max <= 0 {
		b.Max = DefaultMaxBackoff
	}
	if b.Initial <= 0 {
		b.Initial = min(time.Second, b.Max)
	}
	b.Initial = min(b.Initial, b.Max)
	if math.IsNaN(b.Multiplier) || math.IsInf(b.Multiplier, 0) || b.Multiplier < 1 {
		b.Multiplier = 1
	}
	return b
}

// First is the delay before the first retry.
func (b Backoff) First() time.Duration {
	return b.normalized().Initial
}

// Bound returns delay limited to (0, Max]; a non-positive delay becomes First.
func (b Backoff) Bound(delay time.Duration) time.Duration {
	b = b.normalized()
	if delay <= 0 {
		return b.Initial
	}
	return min(delay, b.Max)
}

// Next is the delay after one that just elapsed. For every input it returns a
// value in (0, Max], and it never returns less than min(delay, Max): the
// sequence grows until it reaches the cap and then stays there.
func (b Backoff) Next(delay time.Duration) time.Duration {
	b = b.normalized()
	if delay <= 0 {
		delay = b.Initial
	}
	if delay >= b.Max {
		return b.Max
	}
	// Compare in float64 before converting: delay*multiplier can exceed
	// math.MaxInt64, and the conversion of an out-of-range float is undefined.
	next := float64(delay) * b.Multiplier
	if !(next < float64(b.Max)) {
		return b.Max
	}
	return max(time.Duration(next), delay)
}

// Step is the delay before retry n (n >= 1): First, then Next n-1 times. It is
// in (0, Max] for every n.
func (b Backoff) Step(n int) time.Duration {
	b = b.normalized()
	d := b.Initial
	for i := 1; i < n && d < b.Max; i++ {
		d = b.Next(d)
	}
	return d
}
