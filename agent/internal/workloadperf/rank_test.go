package workloadperf

import (
	"fmt"
	"testing"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"

	"github.com/stretchr/testify/require"
)

func names(cs []Consumer) []string {
	out := make([]string, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.Image)
	}
	return out
}

// docs/specs/workload-performance.md, criterion 2: the ten highest of each
// dimension are kept and their union shipped; latency counts a side only at
// one operation per second or more; ties are broken by identity.
func TestRankKeepsTheTopTenOfEachDimension(t *testing.T) {
	var candidates []Consumer
	// 15 images ranked by IOPS: ops-00 is the busiest.
	for i := range 15 {
		candidates = append(candidates, Consumer{Source: wire.SourceRBD, Pool: "p", Image: fmt.Sprintf("ops-%02d", i),
			ReadOps: float64(1000 - i), WriteOps: 0, ReadBytes: 1, ReadLatency: 0.0001})
	}
	// 12 images with large sequential I/O: few operations, many bytes.
	for i := range 12 {
		candidates = append(candidates, Consumer{Source: wire.SourceRBD, Pool: "p", Image: fmt.Sprintf("bytes-%02d", i),
			WriteOps: 2, WriteBytes: float64(1e9 - i), WriteLatency: 0.0002})
	}
	// Slow images, with enough operations for their latency to count.
	for i := range 11 {
		candidates = append(candidates, Consumer{Source: wire.SourceRBD, Pool: "p", Image: fmt.Sprintf("slow-%02d", i),
			ReadOps: 1, ReadLatency: float64(10 - i)})
	}
	// An idle image whose one slow operation is not an average.
	candidates = append(candidates, Consumer{Source: wire.SourceRBD, Pool: "p", Image: "idle", ReadOps: 0.5, ReadLatency: 100})
	// A duplicate of ops-00 with less I/O is not kept.
	candidates = append(candidates, Consumer{Source: wire.SourceRBD, Pool: "p", Image: "ops-00", ReadOps: 1})

	got := Rank(candidates)
	kept := map[string]bool{}
	for _, n := range names(got) {
		kept[n] = true
	}
	for i := range 10 {
		require.True(t, kept[fmt.Sprintf("ops-%02d", i)], "ops-%02d is among the ten busiest by IOPS", i)
		require.True(t, kept[fmt.Sprintf("bytes-%02d", i)], "bytes-%02d is among the ten busiest by throughput", i)
		require.True(t, kept[fmt.Sprintf("slow-%02d", i)], "slow-%02d is among the ten slowest", i)
	}
	for _, out := range []string{"ops-10", "ops-14", "bytes-10", "bytes-11", "slow-10", "idle"} {
		require.False(t, kept[out], "%s ranks in no dimension", out)
	}
	require.Len(t, got, 30)
	for _, c := range got {
		if c.Image == "ops-00" {
			require.Equal(t, 1000.0, c.ReadOps, "a duplicate keeps the reading with the higher IOPS")
		}
	}

	// The same candidates in another order give the same set, in identity order.
	reversed := make([]Consumer, len(candidates))
	for i, c := range candidates {
		reversed[len(candidates)-1-i] = c
	}
	require.Equal(t, names(got), names(Rank(reversed)))

	// Ties at the cut: the identity decides.
	var tied []Consumer
	for i := range 12 {
		tied = append(tied, Consumer{Source: wire.SourceRBD, Pool: "p", Image: fmt.Sprintf("t-%02d", 11-i), ReadOps: 5})
	}
	require.Equal(t, []string{"t-00", "t-01", "t-02", "t-03", "t-04", "t-05", "t-06", "t-07", "t-08", "t-09"}, names(Rank(tied)))

	// A consumer with no I/O ranks nowhere.
	require.Empty(t, Rank([]Consumer{{Source: wire.SourceRBD, Pool: "p", Image: "zero"}}))
}

// The latency of a consumer is the larger side that counts.
func TestConsumerLatencyIsTheSlowerCountingSide(t *testing.T) {
	v, ok := Consumer{ReadOps: 5, WriteOps: 5, ReadLatency: 0.01, WriteLatency: 0.02}.Latency()
	require.True(t, ok)
	require.Equal(t, 0.02, v)
	v, ok = Consumer{ReadOps: 5, WriteOps: 0.2, ReadLatency: 0.01, WriteLatency: 9}.Latency()
	require.True(t, ok)
	require.Equal(t, 0.01, v, "a side under one operation per second does not count")
	_, ok = Consumer{ReadOps: 0.9, WriteOps: 0.9, ReadLatency: 1, WriteLatency: 1}.Latency()
	require.False(t, ok)
}
