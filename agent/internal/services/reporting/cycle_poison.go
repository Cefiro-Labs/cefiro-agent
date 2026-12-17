package reporting

import (
	"slices"
	"sync"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// maxPoisonedScans bounds the broken scans remembered at once. Scans run one
// after another, so more than a handful can only be scans whose trailers
// never reached the worker (dropped at enqueue). Past the bound the
// earliest-inserted scan is forgotten: insertion order, not ScanTime order,
// because the clock can step back between scans.
const maxPoisonedScans = 64

// cyclePoison remembers which K8s full scans lost a data batch, keyed by
// ScanTime (the scan start every batch and the trailer carry). Only the send
// worker discarding a broken scan's own trailer clears its poison: a trailer
// of another scan, a trailer dropped at enqueue and the relative order of
// ScanTimes never do. A broken batch without ScanTime cannot be attributed
// and poisons the next trailer the worker handles, of any scan.
type cyclePoison struct {
	mu      sync.Mutex
	scans   map[int64]struct{}
	order   []int64 // poisoned keys in insertion order, for eviction
	unknown bool
}

func scanKey(md *v1.ChangeMetadata) (int64, bool) {
	if md.GetScanTime() == nil {
		return 0, false
	}
	return md.GetScanTime().AsTime().UnixNano(), true
}

// mark poisons md's scan and reports whether it was not poisoned yet.
func (p *cyclePoison) mark(md *v1.ChangeMetadata) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	key, ok := scanKey(md)
	if !ok {
		fresh := !p.unknown
		p.unknown = true
		return fresh
	}
	if _, seen := p.scans[key]; seen {
		return false
	}
	if p.scans == nil {
		p.scans = make(map[int64]struct{})
	}
	for len(p.order) >= maxPoisonedScans {
		delete(p.scans, p.order[0])
		p.order = p.order[1:]
	}
	p.scans[key] = struct{}{}
	p.order = append(p.order, key)
	return true
}

// settle is called by the send worker for a trailer of md's scan. It reports
// whether the trailer must be discarded (its scan, or an unattributed batch,
// was lost) and clears exactly what that discard consumes: the unattributed
// poison and md's own scan. Every other scan stays poisoned.
func (p *cyclePoison) settle(md *v1.ChangeMetadata) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	poisoned := p.unknown
	p.unknown = false
	key, ok := scanKey(md)
	if !ok {
		return poisoned
	}
	if _, hit := p.scans[key]; hit {
		delete(p.scans, key)
		if i := slices.Index(p.order, key); i >= 0 {
			p.order = slices.Delete(p.order, i, i+1)
		}
		poisoned = true
	}
	return poisoned
}
