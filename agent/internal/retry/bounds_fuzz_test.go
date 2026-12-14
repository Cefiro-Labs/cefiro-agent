package retry

import (
	"math"
	"math/big"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Spec: docs/specs/agent-connection.md, invariant "every reconnect wait is
// bounded". For any policy (including the invalid ones configuration rejects)
// and any previous delay, the next delay is in (0, Max'] where Max' is Max or
// DefaultMaxBackoff when Max is unset, and the sequence never shrinks before
// reaching the cap.
func FuzzBackoffIsBoundedAndMonotonic(f *testing.F) {
	f.Add(int64(5*time.Second), int64(5*time.Minute), 2.0, int64(5*time.Second))
	f.Add(int64(5*time.Second), int64(0), 2.0, int64(4*time.Minute))               // former "unbounded"
	f.Add(int64(time.Second), int64(math.MaxInt64), 1e300, int64(math.MaxInt64/2)) // overflow
	f.Add(int64(0), int64(-1), math.NaN(), int64(-5))
	f.Add(int64(time.Hour), int64(time.Second), math.Inf(1), int64(1))
	f.Add(int64(1), int64(2), 0.5, int64(1))
	f.Fuzz(func(t *testing.T, initial, maximum int64, multiplier float64, previous int64) {
		b := Backoff{Initial: time.Duration(initial), Max: time.Duration(maximum), Multiplier: multiplier}
		limit := b.Max
		if limit <= 0 {
			limit = DefaultMaxBackoff
		}
		first := b.First()
		if first <= 0 || first > limit {
			t.Fatalf("First()=%v outside (0, %v]", first, limit)
		}
		if bound := b.Bound(time.Duration(previous)); bound <= 0 || bound > limit {
			t.Fatalf("Bound(%v)=%v outside (0, %v]", time.Duration(previous), bound, limit)
		}
		delay := time.Duration(previous)
		for range 64 {
			next := b.Next(delay)
			if next <= 0 || next > limit {
				t.Fatalf("Next(%v)=%v outside (0, %v]", delay, next, limit)
			}
			if delay > 0 && next < min(delay, limit) {
				t.Fatalf("Next(%v)=%v shrank before the cap %v", delay, next, limit)
			}
			delay = next
		}
	})
}

// JitterDelay spreads a positive delay d over (3d/4, d]; it never lengthens a
// wait and never collapses it.
func FuzzJitterDelayStaysInFinalQuarter(f *testing.F) {
	for _, seed := range []int64{1, 3, 4, 5, 8, int64(time.Second), int64(5 * time.Minute), math.MaxInt64} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw int64) {
		if raw <= 0 {
			return
		}
		d := time.Duration(raw)
		out := JitterDelay(d)
		lower := new(big.Int).Mul(big.NewInt(3), big.NewInt(raw))
		got := new(big.Int).Mul(big.NewInt(4), big.NewInt(int64(out)))
		if out > d || got.Cmp(lower) <= 0 {
			t.Fatalf("JitterDelay(%v)=%v outside (3d/4, d]", d, out)
		}
	})
}

// FullJitter spreads a positive delay d over (0, d]: it never lengthens a wait
// and never returns zero, so a cooldown stays bounded and never becomes a hot
// loop of its own.
func FuzzFullJitterStaysWithinWindow(f *testing.F) {
	for _, seed := range []int64{-1, 0, 1, 2, 3, int64(time.Second), int64(5 * time.Minute), math.MaxInt64} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw int64) {
		d := time.Duration(raw)
		out := FullJitter(d)
		if raw <= 0 {
			if out != d {
				t.Fatalf("FullJitter(%v)=%v, want the input unchanged", d, out)
			}
			return
		}
		if out <= 0 || out > d {
			t.Fatalf("FullJitter(%v)=%v outside (0, d]", d, out)
		}
	})
}

// An identity conflict waits between 1s and 5m whatever RetryInfo the server
// sends: missing, invalid, negative, tiny or huge.
func FuzzIdentityConflictDelayIsBounded(f *testing.F) {
	f.Add(int64(90), int32(0), true)
	f.Add(int64(0), int32(1), true)
	f.Add(int64(-1), int32(0), true)
	f.Add(int64(math.MaxInt64), int32(999999999), true)
	f.Add(int64(1), int32(-1), true) // invalid sign mix
	f.Add(int64(0), int32(0), false)
	f.Fuzz(func(t *testing.T, seconds int64, nanos int32, withHint bool) {
		st := status.New(codes.AlreadyExists, "identity in use")
		if withHint {
			detailed, err := st.WithDetails(&errdetails.RetryInfo{RetryDelay: &durationpb.Duration{Seconds: seconds, Nanos: nanos}})
			if err != nil {
				t.Skip()
			}
			st = detailed
		}
		got := IdentityConflictDelay(st.Err())
		if got < time.Second || got > 5*time.Minute {
			t.Fatalf("IdentityConflictDelay(%ds %dns)=%v outside [1s, 5m]", seconds, nanos, got)
		}
	})
}
