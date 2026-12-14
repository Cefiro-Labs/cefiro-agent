package resourcepolicy

import (
	"net/url"
	"testing"
)

// Spec: object-storage criterion 135. For any URI in the three endpoint fields,
// what leaves the cluster parses with no userinfo (or is empty).
func FuzzBucketTopicURINeverCarriesUserinfo(f *testing.F) {
	for _, seed := range []string{"http://u:p@h:80/x", "amqp://u@h", "kafka://h", "u:p@h", "", "http://a@b@c/", "http://%zz@h/", "//u:p@h"} {
		f.Add(seed, seed, seed)
	}
	f.Fuzz(func(t *testing.T, httpURI, amqpURI, kafkaURI string) {
		out, _ := WithoutBucketTopicUserinfo(topic(httpURI, amqpURI, kafkaURI))
		for _, proto := range []string{"http", "amqp", "kafka"} {
			raw := topicURI(out, proto)
			if raw == "<absent>" || raw == "" {
				continue
			}
			u, err := url.Parse(raw)
			if err != nil {
				t.Fatalf("%s: %q does not parse: %v", proto, raw, err)
			}
			if u.User != nil {
				t.Fatalf("%s: %q still carries userinfo", proto, raw)
			}
		}
	})
}
