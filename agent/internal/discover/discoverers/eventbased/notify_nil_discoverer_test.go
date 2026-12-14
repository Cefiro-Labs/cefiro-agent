package eventbased

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// A patch notification with no discoverer (the command stream's notifier
// before reporting has one) is refused, not a panic.
func TestNotifyResourcePatched_RejectedWithoutDiscoverer(t *testing.T) {
	var d *EventBasedCephDiscoverer
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "CephMon"}
	u := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "a", "namespace": "rook-ceph"},
	}}
	assert.False(t, d.NotifyResourcePatched(gvk, u))
}
