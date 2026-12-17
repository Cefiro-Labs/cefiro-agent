package reporting

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// failingOnceSender fails the next Send when failNext is set, with a plain
// (non-stream) error, so the worker carries on.
type failingOnceSender struct {
	sent     []*v1.ChangeSet
	failNext bool
}

func (s *failingOnceSender) Send(_ context.Context, cs *v1.ChangeSet) error {
	if s.failNext {
		s.failNext = false
		return errors.New("transient send failure")
	}
	s.sent = append(s.sent, cs)
	return nil
}

// partialConverter converts like production and then reports that some
// resources were skipped.
type partialConverter struct{ c *Converters }

func (p partialConverter) ConvertToProtoChangeSet(cs *core.ChangeSet) (*v1.ChangeSet, error) {
	out, err := p.c.ConvertToProtoChangeSet(cs)
	if err != nil {
		return out, err
	}
	return out, ErrPartialConversion
}

// Spec: scan-cycle-stale-cleanup criterion 15.
//
// FuzzCyclePoisonModel drives the real queue processor (enqueue, listener
// conversion, send worker) with scans whose ScanTimes step back and forth,
// a queue that fills up, partial conversions, failed sends and data batches
// without ScanTime. An independent model decides, for every trailer the
// worker handles, whether it must ship:
//
//   - Safety: the trailer of a scan that lost a batch (dropped at enqueue,
//     partly converted, failed at send) never reaches the sender, and neither
//     does the first trailer handled after an unattributed batch was lost.
//   - Liveness: every other trailer that was enqueued and sent on a healthy
//     send reaches the sender.
//
// It is deterministic: a full queue is a drop through a cancelled context,
// never a timeout.
func FuzzCyclePoisonModel(f *testing.F) {
	f.Add([]byte{1, 3, 0, 1, 3, 4, 4, 4})
	f.Add([]byte{1, 1, 3, 0, 1, 3, 0, 1, 3, 4, 4, 4, 4, 4, 4})
	f.Add([]byte{2, 3, 8, 1, 3, 4, 4, 4, 4})
	f.Add([]byte{1, 5, 3, 0x80, 1, 3, 4, 4, 4})
	f.Add([]byte{6, 1, 3, 0, 1, 3, 4, 4, 4, 4})
	f.Add([]byte{1, 1, 1, 3, 0x48, 1, 3, 4, 4, 4, 4})
	f.Add([]byte("\x002C01C")) // found against the k <= key settle at enqueue drop
	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 512 {
			ops = ops[:512]
		}
		qp := testQueueProcessor(3)
		lst := NewListeners(qp.logger, nil)
		conv := partialConverter{NewConverters(qp.logger)}
		sender := &failingOnceSender{}
		base := time.Unix(1_800_000_000, 0)

		// Model state. Scans are numbered in emission order; their ScanTimes
		// are distinct but in any order (clock steps).
		scanAt := []time.Time{base}
		scanOf := map[int64]int{base.UnixNano(): 0}
		cur, trailerEmitted := 0, false
		lost := map[int]bool{}
		unattributedLost := false
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		ctxFor := func() (context.Context, bool) {
			if len(qp.changesQueue) == cap(qp.changesQueue) {
				return cancelled, true // a full queue drops at once
			}
			return context.Background(), false
		}
		loseBatch := func(cs *v1.ChangeSet) {
			if cs.GetMetadata().GetScanTime() == nil {
				unattributedLost = true
				return
			}
			lost[scanOf[cs.Metadata.ScanTime.AsTime().UnixNano()]] = true
		}
		step := func(fail bool) {
			if len(qp.changesQueue) == 0 {
				return
			}
			cs := <-qp.changesQueue
			sentBefore := len(sender.sent)
			sender.failNext = fail
			if !qp.processQueuedChangeSet(context.Background(), cs, acked(qp, sender)) {
				t.Fatalf("worker stopped on a non-stream error")
			}
			sender.failNext = false
			if !isScanCompletionSignal(cs) {
				if fail {
					loseBatch(cs)
				}
				return
			}
			scan := scanOf[cs.Metadata.ScanTime.AsTime().UnixNano()]
			discard := lost[scan] || unattributedLost
			unattributedLost = false
			shipped := len(sender.sent) > sentBefore
			switch {
			case discard && shipped:
				t.Fatalf("safety: trailer of scan %d shipped although the scan lost a batch (lost=%v)", scan, lost[scan])
			case !discard && !fail && !shipped:
				t.Fatalf("liveness: trailer of complete scan %d was swallowed", scan)
			}
		}

		for _, op := range ops {
			switch op % 8 {
			case 0: // the next scan starts; the clock may have stepped
				if len(scanAt) >= 32 {
					continue
				}
				offset := time.Duration(int(op>>3)-16) * time.Minute
				at := base.Add(offset + time.Duration(len(scanAt))*time.Nanosecond)
				cur, trailerEmitted = len(scanAt), false
				scanAt = append(scanAt, at)
				scanOf[at.UnixNano()] = cur
			case 1, 2: // a data batch of the current scan
				if trailerEmitted {
					continue
				}
				ctx, dropped := ctxFor()
				if op%8 == 2 {
					lst.reportChange(ctx, &core.ChangeSet{
						Metadata: core.ChangeMetadata{ScanTime: scanAt[cur], ScanType: "full", TotalChanges: 1},
						Updated:  []core.ResourceChange{{Identifier: core.ResourceIdentifier{Kind: "Pod", Namespace: "ns", Name: "p"}, Data: map[string]interface{}{"a": "b"}}},
					}, conv, qp, nil)
					lost[cur] = true
				} else {
					_ = qp.EnqueueChangeSet(ctx, scanBatchAt(scanAt[cur]), 0)
				}
				if dropped {
					lost[cur] = true
				}
			case 3: // the current scan's trailer
				if trailerEmitted {
					continue
				}
				trailerEmitted = true
				ctx, _ := ctxFor()
				_ = qp.EnqueueChangeSet(ctx, scanTrailerAt(scanAt[cur]), 0)
			case 4, 7:
				step(false)
			case 5:
				step(true)
			case 6: // a full-scan batch without ScanTime
				ctx, dropped := ctxFor()
				_ = qp.EnqueueChangeSet(ctx, dataBatch(), 0)
				if dropped {
					unattributedLost = true
				}
			}
		}
		for len(qp.changesQueue) > 0 {
			step(false)
		}
	})
}
