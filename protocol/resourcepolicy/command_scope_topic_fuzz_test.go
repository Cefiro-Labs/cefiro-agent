package resourcepolicy

import (
	"encoding/json"
	"net/url"
	"testing"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
)

const storedTopic = `{"apiVersion":"ceph.rook.io/v1","kind":"CephBucketTopic","metadata":{"name":"x","namespace":"rook-ceph","annotations":{"a":"b"}},"spec":{"objectStoreName":"s3","endpoint":{"http":{"uri":"http://h:8080/x"}}}}`

// topicURIsCarryNoUserinfo reports whether every spec.endpoint.*.uri of the
// stored JSON object parses with no userinfo.
func topicURIsCarryNoUserinfo(t *testing.T, object []byte) bool {
	t.Helper()
	var decoded map[string]any
	if err := json.Unmarshal(object, &decoded); err != nil {
		return true
	}
	spec, _ := decoded["spec"].(map[string]any)
	endpoint, _ := spec["endpoint"].(map[string]any)
	for _, child := range endpoint {
		protocol, _ := child.(map[string]any)
		raw, set := protocol["uri"]
		if !set {
			continue
		}
		s, _ := raw.(string)
		if u, err := url.Parse(s); err != nil || u.User != nil {
			return false
		}
	}
	return true
}

// docs/specs/object-storage.md criterion 202: for any manifest or patch bytes,
// an admitted CephBucketTopic manifest, and the object an admitted patch leaves
// when applied to a stored topic without userinfo, hold no credential in an
// endpoint URI.
func FuzzCommandBucketTopicWritesNeverCarryUserinfo(f *testing.F) {
	for _, seed := range []struct {
		patchType uint8
		data      string
	}{
		{1, `{"spec":{"endpoint":{"kafka":{"uri":"kafka://u:p@b:9092"}}}}`},
		{1, `{"spec":{"endpoint":{"amqp":{"uri":"amqp://u:p@h/"}}}}`},
		{0, `[{"op":"replace","path":"/spec/endpoint/http/uri","value":"http://u:p@h/"}]`},
		{0, `[{"op":"replace","path":"/spec/endpoint","value":{"http":{"uri":"http://u:p@h/"}}}]`},
		{0, `[{"op":"replace","path":"","value":{"spec":{"endpoint":{"http":{"uri":"http://u:p@h/"}}}}}]`},
		{0, `[{"op":"copy","from":"/metadata/name","path":"/spec/endpoint/amqp/uri"}]`},
		{0, `[{"op":"move","from":"/metadata/annotations","path":"/spec/endpoint/amqp"}]`},
		{0, `[{"op":"add","path":"/spec/endpoint/amqp","value":{"uri":"amqp://h:5672"}}]`},
	} {
		f.Add(seed.patchType, seed.data, "spec:\n  endpoint:\n    http:\n      uri: http://u:p@h/\n")
	}
	f.Fuzz(func(t *testing.T, patchType uint8, data, manifestSpec string) {
		pt := []string{"json", "merge"}[patchType%2]
		if ValidateCommandPatch(rookGroup, "CephBucketTopic", "rook-ceph", "x", pt, data, testScope) == nil {
			var out []byte
			var err error
			if pt == "merge" {
				out, err = jsonpatch.MergePatch([]byte(storedTopic), []byte(data))
			} else if p, derr := jsonpatch.DecodePatch([]byte(data)); derr == nil {
				out, err = p.Apply([]byte(storedTopic))
			} else {
				err = derr
			}
			if err == nil && !topicURIsCarryNoUserinfo(t, out) {
				t.Fatalf("%s patch %s admitted and leaves %s", pt, data, out)
			}
		}
		manifest := doc("ceph.rook.io/v1", "CephBucketTopic", "rook-ceph", manifestSpec)
		if ValidateCommandManifest(manifest, testScope) == nil {
			docs, err := manifestDocuments(manifest)
			if err != nil {
				return
			}
			for _, obj := range docs {
				raw, _ := json.Marshal(obj)
				if !topicURIsCarryNoUserinfo(t, raw) {
					t.Fatalf("manifest admitted with credentials: %s", manifest)
				}
			}
		}
	})
}
