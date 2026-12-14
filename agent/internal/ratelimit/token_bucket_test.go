package ratelimit

import (
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// A key spends its burst at once, then is denied until a token refills.
func TestMultiKeyRateLimiter_BurstThenDeny(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mk := NewMultiKeyRateLimiter(&RateLimitConfig{RequestsPerSecond: 5, BurstSize: 10}, discardLogger())
		for i := range 10 {
			assert.True(t, mk.Allow("k"), "burst token %d", i)
		}
		assert.False(t, mk.Allow("k"), "the burst is spent, so the next call is denied")
		time.Sleep(200 * time.Millisecond) // one token at 5 per second
		assert.True(t, mk.Allow("k"))
		assert.False(t, mk.Allow("k"))
	})
}

// A missing or non-positive config is a broken bucket, not a stricter one:
// the limiter runs with the defaults (burst 20) and reports them.
func TestNewMultiKeyRateLimiter_InvalidConfigUsesDefaults(t *testing.T) {
	for name, config := range map[string]*RateLimitConfig{
		"nil":        nil,
		"zero rate":  {RequestsPerSecond: 0, BurstSize: 5},
		"zero burst": {RequestsPerSecond: 5, BurstSize: 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mk := NewMultiKeyRateLimiter(config, nil)
				for i := range 20 {
					require.True(t, mk.Allow("k"), "default burst token %d", i)
				}
				assert.False(t, mk.Allow("k"))
				assert.Equal(t, map[string]interface{}{"requests_per_second": 10, "burst_size": 20}, mk.GetStats()["config"])
			})
		})
	}
}

// Spec: agent-diagnostics.md criterion 4. Different keys get independent
// buckets; the same key shares one.
func TestMultiKeyRateLimiter_Allow(t *testing.T) {
	mk := NewMultiKeyRateLimiter(&RateLimitConfig{RequestsPerSecond: 10, BurstSize: 3}, discardLogger())

	assert.True(t, mk.Allow("user1"))
	assert.True(t, mk.Allow("user2"))

	// Exhaust user1 (burst 3, one already used).
	assert.True(t, mk.Allow("user1"))
	assert.True(t, mk.Allow("user1"))
	assert.False(t, mk.Allow("user1"))

	// user2 must still have tokens.
	assert.True(t, mk.Allow("user2"))
}

func TestMultiKeyRateLimiter_GetStats(t *testing.T) {
	config := &RateLimitConfig{RequestsPerSecond: 10, BurstSize: 5}
	mk := NewMultiKeyRateLimiter(config, discardLogger())

	mk.Allow("user1")
	mk.Allow("user2")
	mk.Allow("user3")

	assert.Equal(t, map[string]interface{}{
		"active_limiters": 3,
		"config":          map[string]interface{}{"requests_per_second": 10, "burst_size": 5},
	}, mk.GetStats())
}

// Spec: agent-diagnostics.md criterion 8. A client idle for more than 10
// minutes is forgotten by the next request after the sweep interval, without
// a goroutine of the limiter's own: synctest.Test fails on a goroutine left
// blocked when the test returns, and nothing here stops the limiter.
func TestAllowSweepsIdleKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mk := NewMultiKeyRateLimiter(&RateLimitConfig{RequestsPerSecond: 10, BurstSize: 5}, discardLogger())
		active := func() int { return mk.GetStats()["active_limiters"].(int) }

		require.True(t, mk.Allow("a"))
		time.Sleep(6 * time.Minute)
		require.True(t, mk.Allow("b")) // sweeps: "a" is idle for 6 minutes only
		require.Equal(t, 2, active())

		time.Sleep(4*time.Minute + time.Second)
		require.True(t, mk.Allow("c")) // "a" is idle past 10 minutes, but the last sweep was 4 minutes ago
		require.Equal(t, 3, active(), "no sweep runs within 5 minutes of the previous one")

		time.Sleep(time.Minute)
		require.True(t, mk.Allow("c")) // sweeps: "a" idle 11 minutes, "b" 5
		require.Equal(t, 2, active(), "the client idle for more than 10 minutes is forgotten")

		// A forgotten client starts again with a full burst.
		time.Sleep(11 * time.Minute)
		for i := range 5 {
			require.True(t, mk.Allow("b"), "burst token %d after eviction", i)
		}
		require.False(t, mk.Allow("b"))
		require.Equal(t, 1, active(), "only the client that just called is kept")
	})
}

// Concurrent callers of one key share its burst exactly: the fake clock does
// not move, so no token refills while they run.
func TestMultiKeyRateLimiter_ConcurrentSameKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mk := NewMultiKeyRateLimiter(&RateLimitConfig{RequestsPerSecond: 100, BurstSize: 50}, discardLogger())
		var wg sync.WaitGroup
		var allowed, denied atomic.Int32
		for range 20 {
			wg.Go(func() {
				for range 10 {
					if mk.Allow("k") {
						allowed.Add(1)
					} else {
						denied.Add(1)
					}
				}
			})
		}
		wg.Wait()
		assert.Equal(t, int32(50), allowed.Load())
		assert.Equal(t, int32(150), denied.Load())
	})
}
