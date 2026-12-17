package cephcontract

import (
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
)

// PGInventoryResource is the placement-group inventory resource. The collector
// emits it apart from SnapshotResources, split into bounded parts.
const PGInventoryResource = agentwire.RadosPGInventory

// snapshotFields maps each resource of agentwire's RADOS table to the index
// of its `rados`-tagged snapshot field. A table resource without a field, or
// a tagged field outside the table, is a programming error caught at start.
var snapshotFields = func() map[string]int {
	fields := map[string]int{}
	snapType := reflect.TypeFor[CephStateSnapshot]()
	for i := range snapType.NumField() {
		name, ok := snapType.Field(i).Tag.Lookup("rados")
		if !ok {
			continue
		}
		if _, known := agentwire.LookupRadosResource(name); !known {
			panic(fmt.Sprintf("cephcontract: snapshot field %s is tagged with %q, which is not a RADOS resource", snapType.Field(i).Name, name))
		}
		fields[name] = i
	}
	for _, r := range agentwire.RadosResources() {
		if _, ok := fields[r.Name]; !ok {
			panic(fmt.Sprintf("cephcontract: RADOS resource %q has no snapshot field", r.Name))
		}
	}
	return fields
}()

// Field returns the snapshot field holding a RADOS resource, or nil for a
// name outside agentwire's resource table.
func (s *CephStateSnapshot) Field(resource string) *json.RawMessage {
	i, ok := snapshotFields[resource]
	if !ok {
		return nil
	}
	return reflect.ValueOf(s).Elem().Field(i).Addr().Interface().(*json.RawMessage)
}

// SnapshotResource is one resource of a snapshot with its payload.
type SnapshotResource struct {
	Name    string
	Payload json.RawMessage
}

// emitOrder is the order the collector emits the snapshot resources in:
// parents first. The daemon dumps and the pool listing create the API rows
// the other resources merge into (pool telemetry and RBD QoS into
// CephRadosPool, device health and `osd df` into CephOsd). A merge that
// arrives before its row is a no-op, and its digest, once recorded, keeps a
// stable payload from being re-sent until the next full scan. The rest
// follow the table's order.
var emitOrder = func() []string {
	var parents, rest []string
	for _, r := range agentwire.RadosResources() {
		switch {
		case r.Separate:
		case r.Shape == agentwire.RadosDaemonDump || r.Shape == agentwire.RadosPerPool:
			parents = append(parents, r.Name)
		default:
			rest = append(rest, r.Name)
		}
	}
	return append(parents, rest...)
}()

// SnapshotResources is the collector's resource table: each resource the
// RADOS collector reports with the snapshot, with its payload from one
// snapshot, in emission order (parents first, see emitOrder). The reporting
// converter maps each name to its wire kinds through the same table
// (agentwire.RadosResources).
func SnapshotResources(snap CephStateSnapshot) []SnapshotResource {
	out := make([]SnapshotResource, 0, len(emitOrder))
	for _, name := range emitOrder {
		out = append(out, SnapshotResource{Name: name, Payload: *snap.Field(name)})
	}
	return out
}
