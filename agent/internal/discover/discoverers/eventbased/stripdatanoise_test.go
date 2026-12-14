package eventbased

import (
	"encoding/json"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// stripDataNoise underpins a contract fullscan.go states explicitly: the
// persisted document must be byte-identical whichever path shipped it (full
// scan, watch event, or command patch reflection). An asymmetric strip makes two
// paths ping-pong rewrites of the same row forever, each one a spurious
// WebSocket broadcast. It had no direct test.
func TestStripDataNoise(t *testing.T) {
	t.Run("drops managedFields and last-applied", func(t *testing.T) {
		data := map[string]interface{}{
			"metadata": map[string]interface{}{
				"name":          "p1",
				"managedFields": []interface{}{map[string]interface{}{"manager": "kubectl"}},
				"annotations": map[string]interface{}{
					"kubectl.kubernetes.io/last-applied-configuration": "{}",
					"keep": "me",
				},
			},
		}
		stripDataNoise(data)

		meta := data["metadata"].(map[string]interface{})
		if _, ok := meta["managedFields"]; ok {
			t.Error("managedFields must be dropped")
		}
		ann := meta["annotations"].(map[string]interface{})
		if _, ok := ann["kubectl.kubernetes.io/last-applied-configuration"]; ok {
			t.Error("last-applied annotation must be dropped")
		}
		if ann["keep"] != "me" {
			t.Error("unrelated annotations must survive")
		}
	})

	t.Run("removes the annotations map when it empties", func(t *testing.T) {
		data := map[string]interface{}{"metadata": map[string]interface{}{
			"name": "p1",
			"annotations": map[string]interface{}{
				"kubectl.kubernetes.io/last-applied-configuration": "{}",
			},
		}}
		stripDataNoise(data)
		if _, ok := data["metadata"].(map[string]interface{})["annotations"]; ok {
			t.Error("an annotations map left empty must be removed, not left as {}")
		}
	})

	// enrichData only shallow-copies, and watch events hand out objects from a
	// shared cache — so the strip must never mutate the source object.
	t.Run("does not mutate the source object", func(t *testing.T) {
		source := map[string]interface{}{"metadata": map[string]interface{}{
			"name":          "p1",
			"managedFields": []interface{}{"x"},
		}}
		shallow := map[string]interface{}{"metadata": source["metadata"]}

		stripDataNoise(shallow)

		srcMeta := source["metadata"].(map[string]interface{})
		if _, ok := srcMeta["managedFields"]; !ok {
			t.Error("the source object was mutated; the copy-before-delete is broken")
		}
	})

	t.Run("no-ops when there is nothing to strip", func(t *testing.T) {
		data := map[string]interface{}{"metadata": map[string]interface{}{"name": "p1"}}
		before, _ := json.Marshal(data)
		stripDataNoise(data)
		after, _ := json.Marshal(data)
		if string(before) != string(after) {
			t.Errorf("clean object was altered: %s -> %s", before, after)
		}
	})

	// agent-data-scope criterion 24 (object storage D11): an ObjectBucket
	// ships without spec.authentication, on a copy, and every other field and
	// every other kind keep theirs.
	t.Run("an ObjectBucket loses spec.authentication", func(t *testing.T) {
		spec := map[string]interface{}{
			"storageClassName": "c",
			"authentication":   map[string]interface{}{"accessKeys": map[string]interface{}{"secretAccessKey": "x"}},
		}
		data := map[string]interface{}{"apiVersion": "objectbucket.io/v1alpha1", "kind": "ObjectBucket", "metadata": map[string]interface{}{"name": "b"}, "spec": spec}
		stripDataNoise(data)
		got := data["spec"].(map[string]interface{})
		if _, ok := got["authentication"]; ok {
			t.Error("spec.authentication must be dropped")
		}
		if got["storageClassName"] != "c" {
			t.Error("the other spec fields must survive")
		}
		if _, ok := spec["authentication"]; !ok {
			t.Error("the shared spec map was mutated")
		}
	})

	t.Run("another kind keeps a spec.authentication field", func(t *testing.T) {
		data := map[string]interface{}{"kind": "CephObjectStore", "spec": map[string]interface{}{"authentication": "kept"}}
		stripDataNoise(data)
		if data["spec"].(map[string]interface{})["authentication"] != "kept" {
			t.Error("only an ObjectBucket loses the field")
		}
	})

	// object-storage criterion 135: a CephBucketTopic ships without the
	// userinfo of its three endpoint URIs, on a copy; the rest of it and every
	// other kind keep theirs.
	t.Run("a CephBucketTopic loses the userinfo of every endpoint URI", func(t *testing.T) {
		endpoint := map[string]interface{}{
			"http":  map[string]interface{}{"uri": "http://user:pass@webhook.app.svc:8080/events", "sendCloudEvents": true},
			"amqp":  map[string]interface{}{"uri": "amqp://guest:guest@broker.app.svc:5672/vhost"},
			"kafka": map[string]interface{}{"uri": "kafka://kafka-user@kafka.app.svc:9092", "useSSL": true},
		}
		spec := map[string]interface{}{"objectStoreName": "s", "endpoint": endpoint}
		data := map[string]interface{}{"apiVersion": "ceph.rook.io/v1", "kind": "CephBucketTopic", "metadata": map[string]interface{}{"name": "t"}, "spec": spec}
		stripDataNoise(data)
		got := data["spec"].(map[string]interface{})["endpoint"].(map[string]interface{})
		want := map[string]string{"http": "http://webhook.app.svc:8080/events", "amqp": "amqp://broker.app.svc:5672/vhost", "kafka": "kafka://kafka.app.svc:9092"}
		for proto, uri := range want {
			if gotURI := got[proto].(map[string]interface{})["uri"]; gotURI != uri {
				t.Errorf("%s uri = %v, want %s", proto, gotURI, uri)
			}
		}
		if got["http"].(map[string]interface{})["sendCloudEvents"] != true || got["kafka"].(map[string]interface{})["useSSL"] != true {
			t.Error("the other endpoint fields must survive")
		}
		if data["spec"].(map[string]interface{})["objectStoreName"] != "s" {
			t.Error("the other spec fields must survive")
		}
		if endpoint["http"].(map[string]interface{})["uri"] != "http://user:pass@webhook.app.svc:8080/events" {
			t.Error("the shared endpoint map was mutated")
		}
	})

	// agent-data-scope, the realm's endpoint: a CephObjectRealm ships without the userinfo of spec.pull.endpoint.
	t.Run("a CephObjectRealm loses the userinfo of its pull endpoint", func(t *testing.T) {
		pull := map[string]interface{}{"endpoint": "https://sys:CANARY@rgw.example:443"}
		data := map[string]interface{}{"apiVersion": "ceph.rook.io/v1", "kind": "CephObjectRealm", "metadata": map[string]interface{}{"name": "r"},
			"spec": map[string]interface{}{"pull": pull, "defaultRealm": true}}
		stripDataNoise(data)
		spec := data["spec"].(map[string]interface{})
		if got := spec["pull"].(map[string]interface{})["endpoint"]; got != "https://rgw.example:443" {
			t.Errorf("endpoint = %v", got)
		}
		if spec["defaultRealm"] != true {
			t.Error("the other spec fields must survive")
		}
		if pull["endpoint"] != "https://sys:CANARY@rgw.example:443" {
			t.Error("the shared pull map was mutated")
		}
	})

	t.Run("a URI that does not parse ships empty, never as written", func(t *testing.T) {
		data := map[string]interface{}{"kind": "CephBucketTopic", "spec": map[string]interface{}{"endpoint": map[string]interface{}{
			"http": map[string]interface{}{"uri": "user:secret@webhook:8080"},
		}}}
		stripDataNoise(data)
		if got := data["spec"].(map[string]interface{})["endpoint"].(map[string]interface{})["http"].(map[string]interface{})["uri"]; got != "" {
			t.Errorf("uri = %q, want empty", got)
		}
	})

	t.Run("another kind keeps a spec.endpoint.http.uri with userinfo", func(t *testing.T) {
		data := map[string]interface{}{"kind": "CephObjectStore", "spec": map[string]interface{}{"endpoint": map[string]interface{}{
			"http": map[string]interface{}{"uri": "http://a:b@h/"},
		}}}
		stripDataNoise(data)
		if data["spec"].(map[string]interface{})["endpoint"].(map[string]interface{})["http"].(map[string]interface{})["uri"] != "http://a:b@h/" {
			t.Error("only a CephBucketTopic loses the userinfo")
		}
	})

	t.Run("tolerates a missing or malformed metadata", func(t *testing.T) {
		stripDataNoise(map[string]interface{}{})
		stripDataNoise(map[string]interface{}{"metadata": "not-a-map"})
	})
}

// Kubernetes Events carry managedFields like any object (half their bytes),
// and the event scan re-ships them every cycle. Their wire form drops the
// same noise as every other shipped object, without touching the listed one.
func TestEventResourceChangeStripsManagedFields(t *testing.T) {
	meta := map[string]interface{}{
		"name": "ev1", "namespace": "rook-ceph", "resourceVersion": "9",
		"managedFields": []interface{}{map[string]interface{}{"manager": "kubelet"}},
	}
	obj := unstructured.Unstructured{Object: map[string]interface{}{"kind": "Event", "metadata": meta, "reason": "Failed"}}

	change := EventResourceChange(obj)
	data, _ := change.Data.(map[string]interface{})
	gotMeta, _ := data["metadata"].(map[string]interface{})
	if _, ok := gotMeta["managedFields"]; ok {
		t.Fatal("the shipped Event must not carry managedFields")
	}
	if gotMeta["name"] != "ev1" || data["reason"] != "Failed" || change.ResourceVersion != "9" {
		t.Fatalf("the Event's content must survive: %+v", change)
	}
	if _, ok := meta["managedFields"]; !ok {
		t.Fatal("the listed object must not be mutated")
	}
}
