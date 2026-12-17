package eventbased

import (
	"context"
	"encoding/json"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/capacity"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"
)

// reportCapacityClusters sends the cluster census, the first set of every
// full scan (docs/specs/capacity-census.md, criteria 1 and 2). A census that
// cannot be built is not sent, and is logged and counted; it does not make the
// scan partial (criterion 4). Only a failed send ends the scan.
func (d *EventBasedCephDiscoverer) reportCapacityClusters(ctx context.Context, emit func(*core.ChangeSet) error) error {
	c, e := capacity.Clusters(ctx, d.resourceManager)
	if e != nil {
		core.IncDropped("census_unavailable")
		d.logger.Warn("Capacity census unavailable", "error", e)
		return nil
	}
	raw, e := json.Marshal(c)
	if e != nil {
		return e
	}
	var data map[string]interface{}
	if e = json.Unmarshal(raw, &data); e != nil {
		return e
	}
	return emit(&core.ChangeSet{Updated: []core.ResourceChange{{Identifier: core.ResourceIdentifier{Kind: capacitywire.ClusterKind, Name: "capacity"}, Data: data}}, Metadata: core.ChangeMetadata{ScanType: agentwire.ScanCapacity, ScanTime: c.CollectedAt, TotalChanges: 1}})
}
