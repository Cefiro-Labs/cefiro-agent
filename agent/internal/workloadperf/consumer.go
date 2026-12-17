// Package workloadperf is the agent's workload performance sampler
// (docs/specs/workload-performance.md): every 30 seconds it reads the
// managers' RBD and CephFS perf reports of each Ceph cluster through the
// connection the collector holds, keeps the ten busiest consumers of each
// source by IOPS, throughput and latency, and ships only those on the command
// stream's telemetry lane. It reads; it never enables a module or changes a
// setting.
package workloadperf

import (
	"math"
	"strings"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"
)

// Consumer is one RBD image or CephFS subvolume of one sample, with its rates.
type Consumer struct {
	Source string
	// RBD identity.
	Pool, RadosNamespace, Image string
	// CephFS identity; Filesystem is empty unless the cluster has exactly one.
	Filesystem, Group, Subvolume string
	// Operations and bytes per second.
	ReadOps, WriteOps, ReadBytes, WriteBytes float64
	// Average latency per operation, in seconds.
	ReadLatency, WriteLatency float64
}

// IOPS is the consumer's read plus write operations per second.
func (c Consumer) IOPS() float64 { return c.ReadOps + c.WriteOps }

// Throughput is the consumer's read plus write bytes per second.
func (c Consumer) Throughput() float64 { return c.ReadBytes + c.WriteBytes }

// readCounts and writeCounts say whether a side's latency is an average:
// rbd_support never divides by less than one operation (D7).
func (c Consumer) readCounts() bool  { return c.ReadOps >= wire.MinOpsForLatency }
func (c Consumer) writeCounts() bool { return c.WriteOps >= wire.MinOpsForLatency }

// Latency is the larger of the sides that count, and false when none does.
func (c Consumer) Latency() (float64, bool) {
	switch {
	case c.readCounts() && c.writeCounts():
		return math.Max(c.ReadLatency, c.WriteLatency), true
	case c.readCounts():
		return c.ReadLatency, true
	case c.writeCounts():
		return c.WriteLatency, true
	}
	return 0, false
}

// key is the consumer's identity, which also breaks ties in the ranking.
func (c Consumer) key() string {
	return strings.Join([]string{c.Source, c.Pool, c.RadosNamespace, c.Image, c.Filesystem, c.Group, c.Subvolume}, "\x00")
}

// validValues reports whether every rate is a finite, non-negative number.
func (c Consumer) validValues() bool {
	for _, v := range []float64{c.ReadOps, c.WriteOps, c.ReadBytes, c.WriteBytes, c.ReadLatency, c.WriteLatency} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return false
		}
	}
	return true
}

// validLabel reports whether an identity value may be a label: at most
// MaxLabelBytes, valid UTF-8 and no control character.
func validLabel(s string) bool {
	if len(s) > wire.MaxLabelBytes {
		return false
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || r == '�' {
			return false
		}
	}
	return true
}
