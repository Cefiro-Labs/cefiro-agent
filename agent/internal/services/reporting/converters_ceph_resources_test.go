package reporting

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The collector ships osd_pools only once validPoolDetail accepted it: an
// array of objects, each with a pool_name. That is the only shape the
// converter takes; anything else is an error, never a pool under a name made
// up from another field ("pool" is the numeric id in `osd pool ls detail`).
func TestBuildRadosPoolChanges_OnlyNamedPoolArrays(t *testing.T) {
	c := testConverters()

	changes, err := c.buildRadosPoolChanges("ceph_pool_dump", "rook-ceph", json.RawMessage(`[
		{"pool_name":"rbd","pool_id":1},
		{"pool_name":"replicapool","pool":2}
	]`))
	require.NoError(t, err)
	require.Len(t, changes, 2)
	assert.Equal(t, "rbd", changes[0].Identifier.Name)
	assert.Equal(t, "replicapool", changes[1].Identifier.Name)

	for name, payload := range map[string]string{
		"single object":      `{"pool_name":"solo"}`,
		"name under pool":    `[{"pool":"replicapool","pool_id":2}]`,
		"id only":            `[{"pool_id":3}]`,
		"empty name":         `[{"pool_name":""}]`,
		"non-object element": `[{"pool_name":"rbd"},"skip-me"]`,
		"null element":       `[null]`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := c.buildRadosPoolChanges("ceph_pool_dump", "rook-ceph", json.RawMessage(payload))
			require.Error(t, err)
		})
	}
}

func TestBuildRadosPoolChanges_EmptyAndInvalid(t *testing.T) {
	c := testConverters()

	changes, err := c.buildRadosPoolChanges("ceph_pool_dump", "rook-ceph", nil)
	require.NoError(t, err)
	assert.Nil(t, changes)

	_, err = c.buildRadosPoolChanges("ceph_pool_dump", "rook-ceph", json.RawMessage(`not-json`))
	require.Error(t, err)
}
