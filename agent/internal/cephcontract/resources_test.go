package cephcontract

import (
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
)

// Every resource of the table has its own snapshot field, and the snapshot
// table carries every resource but the separately emitted ones.
func TestEveryRadosResourceHasASnapshotField(t *testing.T) {
	var snap CephStateSnapshot
	seen := map[*json.RawMessage]string{}
	want := map[string]json.RawMessage{}
	for _, r := range agentwire.RadosResources() {
		field := snap.Field(r.Name)
		require.NotNil(t, field, r.Name)
		require.NotContains(t, seen, field, "%s shares a field with %s", r.Name, seen[field])
		seen[field] = r.Name
		*field = json.RawMessage(`"` + r.Name + `"`)
		if !r.Separate {
			want[r.Name] = *field
		}
	}
	got := map[string]json.RawMessage{}
	for _, r := range SnapshotResources(snap) {
		require.NotContains(t, got, r.Name, "%s is listed twice", r.Name)
		got[r.Name] = r.Payload
	}
	require.Equal(t, want, got)
	require.Equal(t, json.RawMessage(`"osd_dump"`), snap.OSDs)
	require.Equal(t, json.RawMessage(`"pg_inventory"`), snap.PGInventory)
	require.NotContains(t, got, PGInventoryResource)
	require.Nil(t, snap.Field("not_a_resource"))
}
