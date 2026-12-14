package eventbased

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// TestEventsOfATopicShipWithoutTheUserinfoOfAnEchoedURI proves criterion 136's
// credential rule: the text of a CephBucketTopic Event is the controller's, so a
// URI it echoes loses its userinfo as the topic's own endpoint does (criterion
// 135), while the Events of other kinds and the listed object stay as they are.
func TestEventsOfATopicShipWithoutTheUserinfoOfAnEchoedURI(t *testing.T) {
	event := func(kind, message string) unstructured.Unstructured {
		return unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1", "kind": "Event",
			"metadata":       map[string]interface{}{"name": "e", "namespace": "apps"},
			"involvedObject": map[string]interface{}{"kind": kind, "name": "t", "apiVersion": "ceph.rook.io/v1"},
			"message":        message,
			"note":           message,
		}}
	}
	shipped := func(obj unstructured.Unstructured) map[string]interface{} {
		return EventResourceChange(obj).Data.(map[string]interface{})
	}
	echoed := `failed to create topic "t": Post "https://user:p%40ss@hooks.example.com:8443/path?x=1": dial tcp: lookup failed; also amqp://alice@mq:5672 and kafka://u:p@k:9092`
	listed := event("CephBucketTopic", echoed)
	data := shipped(listed)
	want := `failed to create topic "t": Post "https://hooks.example.com:8443/path?x=1": dial tcp: lookup failed; also amqp://mq:5672 and kafka://k:9092`
	require.Equal(t, want, data["message"])
	require.Equal(t, want, data["note"])
	require.Equal(t, echoed, listed.Object["message"], "the listed object is not changed")

	// A realm's pull endpoint is a URI that may carry userinfo; its Events are rewritten the same way.
	realm := shipped(event("CephObjectRealm", echoed))
	require.Equal(t, want, realm["message"])
	zone := shipped(event("CephObjectZone", echoed))
	require.Equal(t, echoed, zone["message"], "the other multisite kinds carry no pull endpoint")

	other := shipped(event("CephObjectStoreUser", echoed))
	require.Equal(t, echoed, other["message"], "only a topic's Events are rewritten")
	plain := shipped(event("CephBucketTopic", "mailto me@example.com"))
	require.Equal(t, "mailto me@example.com", plain["message"], "text without a URI userinfo is untouched")
}
