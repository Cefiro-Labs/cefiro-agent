package retry

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDefaultReconnectPolicySequence(t *testing.T) {
	b := Backoff{Initial: 5 * time.Second, Max: 5 * time.Minute, Multiplier: 2}
	var got []time.Duration
	for d := b.First(); len(got) < 9; d = b.Next(d) {
		got = append(got, d)
	}
	require.Equal(t, []time.Duration{
		5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second,
		160 * time.Second, 5 * time.Minute, 5 * time.Minute, 5 * time.Minute,
	}, got)
}

func TestUnsetMaximumIsNeverUnbounded(t *testing.T) {
	b := Backoff{Initial: 5 * time.Second, Multiplier: 2}
	d := b.First()
	for range 100 {
		d = b.Next(d)
	}
	require.Equal(t, DefaultMaxBackoff, d)
	require.Equal(t, DefaultMaxBackoff, b.Bound(time.Hour))
}
