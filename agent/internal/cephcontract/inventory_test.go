package cephcontract

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// rbd_qos_set accepts exactly these six limits; any other key, the empty one
// included, is refused.
func TestIsQoSKey(t *testing.T) {
	want := []string{"qos_iops_limit", "qos_bps_limit", "qos_read_iops_limit", "qos_write_iops_limit", "qos_read_bps_limit", "qos_write_bps_limit"}
	assert.ElementsMatch(t, want, RBDQoSKeys)
	for _, key := range want {
		assert.True(t, IsRBDQoSKey(key), key)
	}
	for _, key := range []string{"", "unknown", "QOS_IOPS_LIMIT", "conf_rbd_qos_iops_limit", "qos_iops_limit "} {
		assert.False(t, IsRBDQoSKey(key), "%q", key)
	}
}
