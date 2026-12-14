package retry

import (
	"github.com/stretchr/testify/require"
	"math"
	"testing"
	"time"
)

func TestJitterDelaySpreadsRetriesWithoutExceedingCeiling(t *testing.T) {
	for _, ceiling := range []time.Duration{time.Second, time.Minute, time.Duration(math.MaxInt64)} {
		seen := map[time.Duration]bool{}
		for i := 0; i < 32; i++ {
			delay := JitterDelay(ceiling)
			require.GreaterOrEqual(t, delay, ceiling-ceiling/4)
			require.LessOrEqual(t, delay, ceiling)
			seen[delay] = true
		}
		require.Greater(t, len(seen), 1, "backoff at its ceiling must still decorrelate agents")
	}
	for _, delay := range []time.Duration{-1, 0, 1, 2, 3} {
		require.Equal(t, delay, JitterDelay(delay))
	}
}
