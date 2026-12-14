package resourcepolicy

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: object-storage criterion 138. The on-demand read policy admits the
// eight Rook kinds and the five COSI kinds wave 2a scans, and still no Secret.
func TestCanReadAdmitsTheObjectStorageKindsAndNoSecret(t *testing.T) {
	for _, kind := range []string{"CephObjectStoreUser", "CephBucketTopic", "CephBucketNotification", "CephObjectRealm",
		"CephObjectZoneGroup", "CephObjectZone", "CephObjectStoreAccount", "CephCOSIDriver"} {
		assert.True(t, CanRead("ceph.rook.io", "v1", kind), kind)
	}
	for _, kind := range []string{"BucketClaim", "Bucket", "BucketAccess", "BucketClass", "BucketAccessClass"} {
		assert.True(t, CanRead("objectstorage.k8s.io", "v1alpha1", kind), kind)
	}
	assert.False(t, CanRead("", "v1", "Secret"))
	assert.False(t, CanRead("objectstorage.k8s.io", "v1alpha1", "Secret"))
	assert.False(t, CanRead("objectstorage.k8s.io", "v1alpha1", "Unknown"))
}

func topic(http, amqp, kafka string) map[string]interface{} {
	endpoint := map[string]interface{}{}
	for name, uri := range map[string]string{"http": http, "amqp": amqp, "kafka": kafka} {
		if uri != "" {
			endpoint[name] = map[string]interface{}{"uri": uri, "other": "kept"}
		}
	}
	return map[string]interface{}{
		"apiVersion": "ceph.rook.io/v1", "kind": "CephBucketTopic",
		"metadata": map[string]interface{}{"name": "t"},
		"spec":     map[string]interface{}{"objectStoreName": "s", "endpoint": endpoint},
	}
}

func topicURI(obj map[string]interface{}, proto string) string {
	endpoint := obj["spec"].(map[string]interface{})["endpoint"].(map[string]interface{})
	cfg, ok := endpoint[proto].(map[string]interface{})
	if !ok {
		return "<absent>"
	}
	return cfg["uri"].(string)
}

// Spec: object-storage criterion 135.
func TestWithoutBucketTopicUserinfo(t *testing.T) {
	in := topic("http://user:password@webhook.default.svc:8080/events?x=1", "amqp://guest@broker:5672/vhost", "kafka://u:p@kafka:9092")
	out, changed := WithoutBucketTopicUserinfo(in)
	require.True(t, changed)
	assert.Equal(t, "http://webhook.default.svc:8080/events?x=1", topicURI(out, "http"))
	assert.Equal(t, "amqp://broker:5672/vhost", topicURI(out, "amqp"))
	assert.Equal(t, "kafka://kafka:9092", topicURI(out, "kafka"))
	// The input is not mutated, and every other field ships as written.
	assert.Equal(t, "http://user:password@webhook.default.svc:8080/events?x=1", topicURI(in, "http"))
	cfg := out["spec"].(map[string]interface{})["endpoint"].(map[string]interface{})["http"].(map[string]interface{})
	assert.Equal(t, "kept", cfg["other"])
	assert.Equal(t, "s", out["spec"].(map[string]interface{})["objectStoreName"])
}

func TestWithoutBucketTopicUserinfoLeavesWhatCarriesNone(t *testing.T) {
	in := topic("http://webhook:8080/events", "", "")
	out, changed := WithoutBucketTopicUserinfo(in)
	assert.False(t, changed)
	assert.Equal(t, in, out)

	other := map[string]interface{}{"kind": "CephObjectStore", "spec": map[string]interface{}{}}
	_, changed = WithoutBucketTopicUserinfo(other)
	assert.False(t, changed)

	foreign := topic("http://u:p@h/", "", "")
	foreign["apiVersion"] = "example.com/v1"
	_, changed = WithoutBucketTopicUserinfo(foreign)
	assert.False(t, changed)

	noSpec := map[string]interface{}{"kind": "CephBucketTopic"}
	_, changed = WithoutBucketTopicUserinfo(noSpec)
	assert.False(t, changed)
}

func TestWithoutBucketTopicUserinfoBlanksWhatDoesNotParse(t *testing.T) {
	for _, bad := range []string{"http://user:pa ss@host/%zz", "user:secret@host:8080", "://u:p@h", "mailto:u:p@h"} {
		out, changed := WithoutBucketTopicUserinfo(topic(bad, "", ""))
		require.True(t, changed, bad)
		assert.Equal(t, "", topicURI(out, "http"), bad)
	}
}

func realm(endpoint string) map[string]interface{} {
	return map[string]interface{}{"apiVersion": "ceph.rook.io/v1", "kind": "CephObjectRealm", "metadata": map[string]interface{}{"name": "prod"},
		"spec": map[string]interface{}{"defaultRealm": true, "pull": map[string]interface{}{"endpoint": endpoint}}}
}

func realmEndpoint(obj map[string]interface{}) string {
	return obj["spec"].(map[string]interface{})["pull"].(map[string]interface{})["endpoint"].(string)
}

// Spec: agent-data-scope, the multisite read and the realm's endpoint.
func TestWithoutRealmPullUserinfo(t *testing.T) {
	in := realm("https://system:CANARY@rgw.example:443/path?x=1")
	out, changed := WithoutRealmPullUserinfo(in)
	require.True(t, changed)
	assert.Equal(t, "https://rgw.example:443/path?x=1", realmEndpoint(out))
	assert.Equal(t, "https://system:CANARY@rgw.example:443/path?x=1", realmEndpoint(in), "the input is not mutated")
	assert.Equal(t, true, out["spec"].(map[string]interface{})["defaultRealm"], "every other field ships as written")

	for name, obj := range map[string]map[string]interface{}{
		"no userinfo":   realm("https://rgw.example"),
		"no pull":       {"kind": "CephObjectRealm", "spec": map[string]interface{}{}},
		"no spec":       {"kind": "CephObjectRealm"},
		"another kind":  {"kind": "CephObjectZone", "spec": map[string]interface{}{"pull": map[string]interface{}{"endpoint": "https://u:p@h"}}},
		"foreign group": {"apiVersion": "example.com/v1", "kind": "CephObjectRealm", "spec": map[string]interface{}{"pull": map[string]interface{}{"endpoint": "https://u:p@h"}}},
	} {
		_, changed := WithoutRealmPullUserinfo(obj)
		assert.False(t, changed, name)
	}
	for _, bad := range []string{"https://user:pa ss@host/%zz", "user:secret@host:8080"} {
		out, changed := WithoutRealmPullUserinfo(realm(bad))
		require.True(t, changed, bad)
		assert.Equal(t, "", realmEndpoint(out), bad)
	}
}

func TestZoneEndpointReadRemovesUserinfoWithoutChangingTheCache(t *testing.T) {
	endpoints := []any{"https://dev:sample@rgw.example/a", "https://clean.example", "invalid URL"}
	in := map[string]any{"kind": "CephObjectZone", "apiVersion": "ceph.rook.io/v1", "spec": map[string]any{"customEndpoints": endpoints}}
	out, changed := WithoutMultisiteUserinfo(in)
	require.True(t, changed)
	require.Equal(t, []any{"https://rgw.example/a", "https://clean.example"}, out["spec"].(map[string]any)["customEndpoints"])
	require.Equal(t, "https://dev:sample@rgw.example/a", endpoints[0])
	_, changed = WithoutMultisiteUserinfo(out)
	require.False(t, changed)
}
