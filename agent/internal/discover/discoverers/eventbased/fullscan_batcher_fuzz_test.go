package eventbased

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
)

// FuzzFullScanBatcher: for any sequence of change sizes and any cap, every
// emitted batch is under the cap of encoded bytes except for the change that
// crossed it (so a single oversized change travels alone), every batch but the
// last is full, the batches concatenate to the input in order, and emitted
// counts exactly the batches the transport accepted: it is what the trailer
// declares as TotalBatches-1. Every change travels as its exact JSON, except
// one that does not encode, which stays decoded and counts its estimate.
// After a transport failure nothing more is emitted and the failure is sticky.
func FuzzFullScanBatcher(f *testing.F) {
	f.Add([]byte{1, 2, 3, 200, 4}, uint16(64), uint8(255))
	f.Add([]byte{255, 255, 1}, uint16(40), uint8(255))
	f.Add([]byte{}, uint16(10), uint8(255))
	f.Add([]byte{10, 10, 10, 10, 10, 10}, uint16(30), uint8(1))
	f.Add([]byte{50, 0, 50, 0}, uint16(1), uint8(0))
	f.Add([]byte{3, 13, 3, 3}, uint16(200), uint8(255))
	f.Fuzz(func(t *testing.T, sizes []byte, capHint uint16, failAt uint8) {
		limit := 1 + int(capHint)%4096
		scanTime := time.Unix(1700000000, 0)
		var batches []*core.ChangeSet
		accepted := 0
		errTransport := errors.New("stream broken")
		b := &fullScanBatcher{scanTime: scanTime, maxBytes: limit, emit: func(cs *core.ChangeSet) error {
			if len(batches) == int(failAt) {
				batches = append(batches, nil) // attempted, refused
				return errTransport
			}
			batches = append(batches, cs)
			accepted++
			return nil
		}}

		var input []string
		var addErr error
		for i, size := range sizes {
			change := core.ResourceChange{
				Identifier: core.ResourceIdentifier{Kind: "Pod", Name: fmt.Sprintf("p%d", i)},
				Data:       map[string]interface{}{"x": strings.Repeat("y", int(size)*8)},
				ChangeType: core.ChangeTypeUpdated,
			}
			if size == 13 {
				// Does not encode: the converter skips it (and breaks the cycle).
				change.Data = map[string]interface{}{"ch": make(chan int)}
			}
			input = append(input, change.Identifier.Name)
			// The full scan keeps calling add from later sources after one
			// source's add failed (per-source errors only mark the scan
			// partial), so keep adding here too: nothing may reach the
			// transport after it failed.
			if err := b.add(change); err != nil && addErr == nil {
				addErr = err
			}
		}
		if err := b.flush(); addErr == nil {
			addErr = err
		} else if !errors.Is(err, errTransport) {
			t.Fatalf("flush after a transport failure returned %v, want the sticky failure", err)
		}

		if b.emitted != accepted {
			t.Fatalf("emitted=%d, transport accepted %d batches", b.emitted, accepted)
		}
		if addErr != nil {
			if !errors.Is(addErr, errTransport) || !errors.Is(b.emitErr, errTransport) {
				t.Fatalf("transport failure not surfaced: add=%v sticky=%v", addErr, b.emitErr)
			}
			if batches[len(batches)-1] != nil {
				t.Fatal("a batch was emitted after the transport failed")
			}
			return
		}

		var output []string
		for k, cs := range batches {
			if len(cs.Updated) == 0 {
				t.Fatal("an empty data batch was emitted")
			}
			if cs.Metadata.IsFinalBatch || cs.Metadata.ScanType != "full" || !cs.Metadata.ScanTime.Equal(scanTime) || cs.Metadata.TotalChanges != len(cs.Updated) {
				t.Fatalf("batch %d metadata %+v", k, cs.Metadata)
			}
			total := 0
			for _, change := range cs.Updated {
				data, _ := change.Data.(map[string]interface{})
				_, unencodable := data["ch"]
				switch {
				case unencodable && change.RawJSON == nil:
					total += estimateChangeBytes(change)
				case !unencodable && change.Data == nil && change.RawJSON != nil:
					total += len(change.RawJSON)
				default:
					t.Fatalf("batch %d: change %s kept data %T and %d encoded bytes", k, change.Identifier.Name, change.Data, len(change.RawJSON))
				}
				output = append(output, change.Identifier.Name)
			}
			last := changeBytes(cs.Updated[len(cs.Updated)-1])
			if total-last >= limit {
				t.Fatalf("batch %d holds %d bytes before its last change, cap %d", k, total-last, limit)
			}
			if k < len(batches)-1 && total < limit {
				t.Fatalf("batch %d was emitted with %d bytes, under the cap %d", k, total, limit)
			}
		}
		if strings.Join(output, ",") != strings.Join(input, ",") {
			t.Fatalf("batches %v differ from the input %v", output, input)
		}
	})
}
