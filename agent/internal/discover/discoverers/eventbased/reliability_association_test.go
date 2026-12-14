package eventbased

import (
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"testing"
)

func TestCSIProfilesDoNotGuessAmbiguousCluster(t *testing.T) {
	for _, sharedHost := range []bool{true, false} {
		t.Run(map[bool]string{true: "shared monitor host", false: "mixed cluster monitors"}[sharedHost], func(t *testing.T) {
			hostB := "10.0.0.2"
			if sharedHost {
				hostB = "10.0.0.1"
			}
			cm := func(ns, host string) unstructured.Unstructured {
				return unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "rook-ceph-mon-endpoints", "namespace": ns}, "data": map[string]any{"data": "a=" + host + ":6789"}}}
			}
			rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
				"CephConnection": {csiContractObject("conn", map[string]any{"monitors": []any{"10.0.0.1:3300", "10.0.0.2:3300"}}, nil)},
				"ClientProfile":  {csiContractObject("profile", map[string]any{"cephConnectionRef": map[string]any{"name": "conn"}}, nil)},
				"ConfigMap":      {cm("rook-a", "10.0.0.1"), cm("rook-b", hostB)},
			}}
			changes := runCSIScan(t, rm)
			require.Len(t, changes, 2)
			for _, change := range changes {
				data := changeData(t, change)
				require.Equal(t, "", data["_cefiro"].(map[string]interface{})["cluster_namespace"], "%s must explicitly retract ambiguous ownership", change.Identifier.Kind)
			}
		})
	}
}
