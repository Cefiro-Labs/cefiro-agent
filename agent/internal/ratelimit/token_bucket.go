package ratelimit

import (
	"log/slog"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"

	"golang.org/x/time/rate"
)

const (
	// idleAfter is how long a key may go unused before a sweep forgets it.
	idleAfter = 10 * time.Minute
	// sweepEvery is the least time between two sweeps of the idle keys.
	sweepEvery = 5 * time.Minute
)

// RateLimitConfig holds rate limiting configuration. The token-bucket algorithm
// is fully described by the refill rate and burst size; there is no sliding
// window or enforced max-wait, so no other knobs exist.
type RateLimitConfig struct {
	RequestsPerSecond int
	BurstSize         int
}

// DefaultRateLimitConfig returns a default configuration
func DefaultRateLimitConfig() *RateLimitConfig {
	return &RateLimitConfig{
		RequestsPerSecond: 10,
		BurstSize:         20,
	}
}

// entry is one key's token bucket and when the key last asked for a token.
// The algorithm is golang.org/x/time/rate, which has no "last used" notion of
// its own.
type entry struct {
	lim      *rate.Limiter
	lastSeen time.Time
}

// MultiKeyRateLimiter gives every key (the diagnostic server's client IPs) a
// token bucket of its own. It runs no goroutine: Allow forgets the keys idle
// for more than idleAfter, at most once every sweepEvery, so there is nothing
// to start or stop.
type MultiKeyRateLimiter struct {
	config *RateLimitConfig
	logger *slog.Logger

	mu        sync.Mutex
	entries   map[string]*entry
	lastSweep time.Time
}

// NewMultiKeyRateLimiter creates a new multi-key rate limiter.
//
// A non-positive rate/burst is not a stricter limit, it is a broken bucket
// (nothing ever refills), so it falls back to the defaults, which GetStats
// then reports.
func NewMultiKeyRateLimiter(config *RateLimitConfig, logger *slog.Logger) *MultiKeyRateLimiter {
	if config == nil || config.RequestsPerSecond <= 0 || config.BurstSize <= 0 {
		config = DefaultRateLimitConfig()
	}

	// The caller's logger already carries its component (the agent passes
	// logging.Component(..., "diagnostic_rl")); tagging it again emitted a
	// duplicate "component" JSON key. Only the default logger is tagged here.
	if logger == nil {
		logger = logging.Component(slog.Default(), "multi_key_rate_limiter")
	}

	return &MultiKeyRateLimiter{
		config:    config,
		logger:    logger,
		entries:   make(map[string]*entry),
		lastSweep: time.Now(),
	}
}

// Allow reports whether a request is allowed for key, consuming one of its
// tokens when it is.
func (mkrl *MultiKeyRateLimiter) Allow(key string) bool {
	now := time.Now()
	mkrl.mu.Lock()
	defer mkrl.mu.Unlock()

	if now.Sub(mkrl.lastSweep) >= sweepEvery {
		mkrl.sweepLocked(now)
	}
	e, ok := mkrl.entries[key]
	if !ok {
		e = &entry{lim: rate.NewLimiter(rate.Limit(mkrl.config.RequestsPerSecond), mkrl.config.BurstSize)}
		mkrl.entries[key] = e
		mkrl.logger.Debug("Created new rate limiter", "key", key)
	}
	e.lastSeen = now
	return e.lim.AllowN(now, 1)
}

// sweepLocked forgets the keys idle for more than idleAfter.
func (mkrl *MultiKeyRateLimiter) sweepLocked(now time.Time) {
	mkrl.lastSweep = now
	removed := 0
	for key, e := range mkrl.entries {
		if now.Sub(e.lastSeen) > idleAfter {
			delete(mkrl.entries, key)
			removed++
		}
	}
	if removed > 0 {
		mkrl.logger.Debug("Cleaned up inactive rate limiters",
			"removed_count", removed,
			"remaining_count", len(mkrl.entries))
	}
}

// GetStats returns multi-key rate limiter statistics
func (mkrl *MultiKeyRateLimiter) GetStats() map[string]interface{} {
	mkrl.mu.Lock()
	defer mkrl.mu.Unlock()

	return map[string]interface{}{
		"active_limiters": len(mkrl.entries),
		"config": map[string]interface{}{
			"requests_per_second": mkrl.config.RequestsPerSecond,
			"burst_size":          mkrl.config.BurstSize,
		},
	}
}
