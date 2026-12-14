package agentwire

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// RetryAfter parses an untrusted HTTP hint and bounds it to the agent's retry
// budget. Rounding up avoids retrying before an HTTP-date supplied by a peer.
func RetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds > 0 {
			return time.Duration(min(seconds, 300)) * time.Second
		}
		return 0
	}
	if date, err := http.ParseTime(value); err == nil && date.After(now) {
		delay := min(date.Sub(now), 5*time.Minute)
		return ((delay + time.Second - 1) / time.Second) * time.Second
	}
	return 0
}
