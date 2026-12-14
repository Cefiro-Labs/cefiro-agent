package agentwire

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetryAfterBoundsUntrustedHints(t *testing.T) {
	now := time.Date(2026, 9, 24, 12, 0, 0, 500000000, time.UTC)
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"120", 120 * time.Second}, {"9223372036854775807", 5 * time.Minute},
		{"-1", 0}, {"0", 0}, {"invalid", 0}, {"", 0},
		{now.Add(120 * time.Second).Format(http.TimeFormat), 120 * time.Second},
		{now.Add(time.Hour).Format(http.TimeFormat), 5 * time.Minute},
		{now.Add(-time.Second).Format(http.TimeFormat), 0},
	} {
		require.Equal(t, tc.want, RetryAfter(tc.value, now), tc.value)
	}
}
