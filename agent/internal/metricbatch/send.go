// Package metricbatch bounds metrics by both series count and protobuf wire size.
package metricbatch

import (
	"fmt"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// MaxMessageBytes leaves room below the API's 16 MiB receive ceiling. Queue
// memory accounting cannot substitute for encoded list and envelope sizes.
const MaxMessageBytes = 15 << 20

// MaxSeries is the series limit of one metrics message, for the scraper and
// node-fs alike (docs/specs/kubelet-and-node-telemetry.md, Limits).
const MaxSeries = 500

// Send preserves series order and stops on the first oversized series or send
// failure. Already sent batches cannot be recalled; callers must not retry the
// whole input automatically. Nonpositive maxSeries applies only the byte limit.
func Send(series []*pb.TimeSeries, maxSeries int, send func(*pb.CommandResult) error) error {
	if maxSeries <= 0 {
		maxSeries = len(series)
	}
	for len(series) > 0 {
		n, size := 0, 0
		for n < min(maxSeries, len(series)) {
			encoded := protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(series[n]))
			// Sixteen bytes conservatively cover both enclosing message fields.
			if size+encoded+16 > MaxMessageBytes {
				break
			}
			size += encoded
			n++
		}
		if n == 0 {
			return fmt.Errorf("metric series exceeds %d-byte wire budget", MaxMessageBytes)
		}
		result := &pb.CommandResult{Payload: &pb.CommandResult_ScrapedMetrics{ScrapedMetrics: &pb.ScrapedMetrics{Timeseries: series[:n]}}}
		if err := send(result); err != nil {
			return fmt.Errorf("send metric batch (%d series): %w", n, err)
		}
		series = series[n:]
	}
	return nil
}
