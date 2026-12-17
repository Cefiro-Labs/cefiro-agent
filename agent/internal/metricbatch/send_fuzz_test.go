package metricbatch

import (
	"errors"
	"strings"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"google.golang.org/protobuf/proto"
)

// big backs every fuzzed label value, so a dozen near-limit series share one
// allocation.
var big = strings.Repeat("x", MaxMessageBytes)

func wrap(series []*pb.TimeSeries) *pb.CommandResult {
	return &pb.CommandResult{Payload: &pb.CommandResult_ScrapedMetrics{ScrapedMetrics: &pb.ScrapedMetrics{Timeseries: series}}}
}

// For every list of series, series limit and failing send: each message sent
// fits the wire budget and the series limit; the series sent are an in-order
// prefix of the input with nothing duplicated or skipped; the whole input is
// sent exactly when Send returns nil; and Send stops at the first failed send
// or at the first series too large to fit a message on its own.
func FuzzSendBatchesAreBoundedOrderedPrefixes(f *testing.F) {
	f.Add([]byte{1, 2, 3}, 0, uint8(0))
	f.Add([]byte{0, 0, 0, 0, 0}, 2, uint8(0))
	f.Add([]byte{128, 128, 128}, 500, uint8(0))
	f.Add([]byte{254, 1, 254}, 500, uint8(0))
	f.Add([]byte{10, 255, 10}, 1, uint8(0))
	f.Add([]byte{10, 20, 30, 40}, 1, uint8(3))
	f.Add([]byte{200, 200, 200, 200}, -1, uint8(2))
	f.Fuzz(func(t *testing.T, sizes []byte, maxSeries int, failAt uint8) {
		if len(sizes) > 12 {
			sizes = sizes[:12]
		}
		series := make([]*pb.TimeSeries, len(sizes))
		for i, s := range sizes {
			n := int(s) * 60 << 10 // up to ~14.9 MiB: near the budget, but fits
			if s == 255 {
				n = MaxMessageBytes // never fits
			}
			series[i] = &pb.TimeSeries{Labels: []*pb.Label{{Name: "i", Value: big[:n]}}}
		}
		sendFailure := errors.New("stream detached")
		var sent []*pb.TimeSeries
		calls := 0
		err := Send(series, maxSeries, func(r *pb.CommandResult) error {
			calls++
			if size := proto.Size(r); size > MaxMessageBytes {
				t.Fatalf("message of %d bytes exceeds %d", size, MaxMessageBytes)
			}
			batch := r.GetScrapedMetrics().GetTimeseries()
			if len(batch) == 0 || (maxSeries > 0 && len(batch) > maxSeries) {
				t.Fatalf("batch of %d series with limit %d", len(batch), maxSeries)
			}
			if failAt > 0 && calls == int(failAt) {
				return sendFailure
			}
			sent = append(sent, batch...)
			return nil
		})
		for i, s := range sent {
			if s != series[i] {
				t.Fatalf("series %d sent out of order", i)
			}
		}
		switch {
		case err == nil:
			if len(sent) != len(series) {
				t.Fatalf("nil error after sending %d of %d series", len(sent), len(series))
			}
		case errors.Is(err, sendFailure):
			if calls != int(failAt) {
				t.Fatalf("kept sending after a failure: %d calls, failed at %d", calls, failAt)
			}
		default:
			// Stopped on a series that cannot fit a message by itself.
			next := series[len(sent)]
			if proto.Size(wrap([]*pb.TimeSeries{next})) <= MaxMessageBytes-64 {
				t.Fatalf("stopped at series %d (%d bytes) that fits: %v", len(sent), proto.Size(next), err)
			}
		}
	})
}
