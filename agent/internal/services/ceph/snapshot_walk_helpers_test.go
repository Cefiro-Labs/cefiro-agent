package ceph

import (
	"context"
	"encoding/json"
	"time"
)

// collectSnapshotInventory runs a whole snapshot walk in one round, as a
// round that finishes within its budget does, and returns its blob (without
// collected_at), or nil when the walk did not complete.
func (c *CephStateCollector) collectSnapshotInventory(ctx context.Context, client CephReader, poolsRaw json.RawMessage) json.RawMessage {
	w := c.startSnapshotWalk(ctx, client, poolsRaw, 0, time.Now())
	if w == nil {
		return nil
	}
	if complete, _ := c.advanceSnapshotWalk(ctx, client, w); !complete {
		return nil
	}
	var doc map[string]json.RawMessage
	if json.Unmarshal(w.payload(), &doc) != nil {
		return nil
	}
	delete(doc, "collected_at")
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil
	}
	return raw
}

// collectCephFSSnapshots walks the CephFS side alone in one round, appends
// its rows to out and reports whether it completed.
func (c *CephStateCollector) collectCephFSSnapshots(ctx context.Context, client CephReader, out *[]snapshotInventoryEntry) bool {
	w := c.startSnapshotWalk(ctx, client, json.RawMessage(`[]`), 0, time.Now())
	if w == nil {
		return false
	}
	complete, _ := c.advanceSnapshotWalk(ctx, client, w)
	for _, f := range w.filesystems {
		*out = append(*out, f.rows...)
	}
	return complete
}
