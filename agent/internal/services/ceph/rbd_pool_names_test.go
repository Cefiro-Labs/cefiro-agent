package ceph

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestRbdPoolNames(t *testing.T) {
	t.Run("empty or malformed input yields nil", func(t *testing.T) {
		if got := rbdPoolNames(nil); got != nil {
			t.Fatalf("nil input: got %v, want nil", got)
		}
		if got := rbdPoolNames(json.RawMessage(`{not json`)); got != nil {
			t.Fatalf("malformed input: got %v, want nil", got)
		}
	})

	t.Run("returns only pools tagged with the rbd application", func(t *testing.T) {
		raw := json.RawMessage(`[
			{"pool_name":"replicapool","application_metadata":{"rbd":{}}},
			{"pool_name":"myfs-data0","application_metadata":{"cephfs":{}}},
			{"pool_name":"no-metadata"},
			{"pool_name":"","application_metadata":{"rbd":{}}},
			{"pool_name":"rbd-mirror","application_metadata":{"rbd":{"mirroring":"enabled"}}}
		]`)
		got := rbdPoolNames(raw)
		want := []string{"replicapool", "rbd-mirror"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}
