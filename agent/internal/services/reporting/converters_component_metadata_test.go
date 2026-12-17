package reporting

import (
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildComponentMetadataChanges_PerKind(t *testing.T) {
	c := testConverters()

	monChanges, err := c.buildComponentMetadataChanges("mon_metadata", "rook-ceph", json.RawMessage(`[
		{"name":"mon-a","hostname":"h1"},
		{"hostname":"missing-name"}
	]`))
	require.NoError(t, err)
	require.Len(t, monChanges, 1)
	assert.Equal(t, "CephMonMetadata", monChanges[0].Identifier.Kind)
	assert.Equal(t, "mon-a", monChanges[0].Identifier.Name)

	osdChanges, err := c.buildComponentMetadataChanges("osd_metadata", "rook-ceph", json.RawMessage(`[
		{"id":0,"hostname":"h2"}
	]`))
	require.NoError(t, err)
	require.Len(t, osdChanges, 1)
	assert.Equal(t, "CephOsdMetadata", osdChanges[0].Identifier.Kind)
	assert.Equal(t, "0", osdChanges[0].Identifier.Name)

	mgrChanges, err := c.buildComponentMetadataChanges("mgr_metadata", "rook-ceph", json.RawMessage(`[
		{"name":"mgr-a"}
	]`))
	require.NoError(t, err)
	require.Len(t, mgrChanges, 1)
	assert.Equal(t, core.ChangeTypeUpdated, mgrChanges[0].ChangeType, "a RADOS change is an upsert")

	mdsChanges, err := c.buildComponentMetadataChanges("mds_metadata", "rook-ceph", json.RawMessage(`[
		{"name":"mds.a"}
	]`))
	require.NoError(t, err)
	require.Len(t, mdsChanges, 1)
	assert.Equal(t, "CephMdsMetadata", mdsChanges[0].Identifier.Kind)
}

func TestBuildComponentMetadataChanges_InvalidInput(t *testing.T) {
	c := testConverters()

	_, err := c.buildComponentMetadataChanges("mon_metadata", "rook-ceph", json.RawMessage(`{"not":"array"}`))
	require.Error(t, err)

	_, err = c.buildComponentMetadataChanges("unknown_metadata", "rook-ceph", json.RawMessage(`[]`))
	require.Error(t, err)
}

func TestBuildChangeSetFromRadosChange_ComponentMetadata(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "mon_metadata",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`[{"name":"mon-a"}]`),
		Digest:     "meta1",
		ChangeType: core.ChangeTypeUpdated,
	})
	require.NoError(t, err)
	require.Len(t, cs.Updated, 1)
	assert.Equal(t, "CephMonMetadata", cs.Updated[0].Identifier.Kind)
}

func TestBuildChangeSetFromRadosChange_OsdPoolsSplit(t *testing.T) {
	c := testConverters()
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Resource:   "osd_pools",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`[{"pool_name":"rbd"},{"pool_name":"cephfs-data"}]`),
		Digest:     "pools1",
		ChangeType: core.ChangeTypeUpdated,
	})
	require.NoError(t, err)
	require.Len(t, cs.Updated, 2)
	assert.Equal(t, "rbd", cs.Updated[0].Identifier.Name)
}

// Criterion 23 (agent-kinds-and-outbox): an OSD metadata entry whose id is
// null, absent, negative, fractional or text is dropped, and the valid entries
// of the same batch still go out: a bogus name would make the API refuse the
// whole send.
func TestOsdMetadataSkipsNullIdAndKeepsTheRest(t *testing.T) {
	c := testConverters()
	changes, err := c.buildComponentMetadataChanges("osd_metadata", "rook-ceph", json.RawMessage(`[
		{"id":null,"hostname":"a"},
		{"hostname":"b"},
		{"id":-1},
		{"id":1.5},
		{"id":"7"},
		{"id":0,"hostname":"h"}
	]`))
	require.NoError(t, err)
	require.Len(t, changes, 1)
	assert.Equal(t, "0", changes[0].Identifier.Name)
}

func TestDaemonMetadataRequiresStringNames(t *testing.T) {
	for _, resource := range []string{"mon_metadata", "mgr_metadata", "mds_metadata"} {
		t.Run(resource, func(t *testing.T) {
			changes, err := testConverters().buildComponentMetadataChanges(resource, "rook-ceph",
				[]byte(`[{"name":2},{"name":true},{"name":[]},{"name":null},{"name":""},{"name":"a"}]`))
			require.NoError(t, err)
			require.Len(t, changes, 1)
			require.Equal(t, "a", changes[0].Identifier.Name)
		})
	}
}
