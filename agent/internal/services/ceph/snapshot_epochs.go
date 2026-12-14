package ceph

import "sync"

// SnapshotEpochs counts, per namespace, the snapshot removals run through the
// agent. The admin executor writes it (Changed) and the state collector reads
// it (Epoch): a change makes the namespace's snapshot walk due, and Requests
// wakes the walk loop for it. One instance is shared by both, which the
// composition root makes explicit.
type SnapshotEpochs struct {
	mu     sync.Mutex
	epochs map[string]uint64
	wake   chan struct{}
}

// NewSnapshotEpochs returns an empty counter set.
func NewSnapshotEpochs() *SnapshotEpochs {
	return &SnapshotEpochs{epochs: make(map[string]uint64), wake: make(chan struct{}, 1)}
}

// Epoch returns the namespace's snapshot-removal count.
func (e *SnapshotEpochs) Epoch(namespace string) uint64 {
	if e == nil {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.epochs[namespace]
}

// Changed records a snapshot removal that may have reached Ceph, so the
// snapshot walk starts again now instead of reporting the cached inventory
// until the next interval, and wakes the walk loop.
func (e *SnapshotEpochs) Changed(namespace string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.epochs[namespace]++
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Requests signals the snapshot walk loop after a removal. One pending signal
// covers any number of removals: a round reads every epoch.
func (e *SnapshotEpochs) Requests() <-chan struct{} { return e.wake }
