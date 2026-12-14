package retry

import (
	"math/rand/v2"
	"time"
)

// JitterDelay spreads a retry across the final quarter of its backoff window.
// It preserves the configured ceiling, including at saturation, and never
// overflows a Duration. Server-provided minimum retry delays must be applied
// separately; shortening those delays would violate the server's lease fence.
func JitterDelay(delay time.Duration) time.Duration {
	quarter := delay / 4
	if quarter <= 0 {
		return delay
	}
	return delay - time.Duration(rand.Int64N(int64(quarter)))
}

// FullJitter spreads a delay d uniformly over (0, d]. It never lengthens a
// wait and never returns zero for a positive d. Use it where a fleet that
// failed together must not retry together and the wait does not carry a
// server-provided minimum; JitterDelay keeps a wait near its backoff step.
func FullJitter(delay time.Duration) time.Duration {
	if delay <= 1 {
		return delay
	}
	return time.Duration(rand.Int64N(int64(delay))) + 1
}
