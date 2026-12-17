// Package reporting provides the per-pool RADOS resource builder.
package reporting

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
	"encoding/json"
	"fmt"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// buildRadosPoolChanges builds one ResourceChange per pool, named by its
// pool_name. It takes only the shape the collector ships (validPoolDetail):
// an array of objects, each with a non-empty pool_name. Anything else is an
// error, never a pool under a name made up from another field.
func (c *Converters) buildRadosPoolChanges(kind, namespace string, payload json.RawMessage) ([]*v1.ResourceChange, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	var pools []map[string]interface{}
	if err := resourcewire.Unmarshal(payload, &pools); err != nil {
		return nil, err
	}
	changes := make([]*v1.ResourceChange, 0, len(pools))
	for i, m := range pools {
		name, _ := m["pool_name"].(string)
		if name == "" {
			return nil, fmt.Errorf("pool %d has no pool_name", i)
		}
		b, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		rc, err := c.change(kind, namespace, name, digestJSON(b), b)
		if err != nil {
			return nil, err
		}
		changes = append(changes, rc)
	}
	return changes, nil
}
