package ceph

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/pginventory"
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"time"
)

// Split accepts the two supported pg dump pgs_brief shapes. Invalid/partial
// documents never authorize an empty generation. Each part fits well below the
// report transport limit, including its legacy protobuf projection.
func splitPGInventory(raw []byte, fsid string, at time.Time) ([]pginventory.Part, error) {
	var rows []pginventory.PG
	raw = bytes.TrimSpace(raw)
	if len(raw) > 256<<20 {
		return nil, fmt.Errorf("PG dump exceeds collection bound")
	}
	if len(raw) > 0 && raw[0] == '[' {
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, err
		}
	} else {
		var doc struct {
			PGs *[]pginventory.PG `json:"pg_stats"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, err
		}
		if doc.PGs == nil {
			return nil, fmt.Errorf("missing pg_stats")
		}
		rows = *doc.PGs
	}
	if rows == nil || len(rows) > pginventory.MaxPGs {
		return nil, fmt.Errorf("invalid PG inventory")
	}
	n := max(1, (len(rows)+pginventory.PartSize-1)/pginventory.PartSize)
	parts := make([]pginventory.Part, 0, n)
	generation := uuid.NewString()
	seen := map[string]bool{}
	for _, pg := range rows {
		if seen[pg.ID] {
			return nil, fmt.Errorf("duplicate PG across parts")
		}
		seen[pg.ID] = true
	}
	for i := 0; i < n; i++ {
		p := pginventory.Part{Generation: generation, FSID: fsid, CollectedAt: at, Index: i, Parts: n, Total: len(rows), PGs: rows[min(i*pginventory.PartSize, len(rows)):min((i+1)*pginventory.PartSize, len(rows))]}
		if err := p.Validate(); err != nil {
			return nil, err
		}
		parts = append(parts, p)
	}
	return parts, nil
}
