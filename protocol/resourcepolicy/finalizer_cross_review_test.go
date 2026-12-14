package resourcepolicy

import (
	"encoding/json"
	"github.com/stretchr/testify/require"
	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	"testing"
)

// Independent review exercises JSON Patch semantics locally, not a Kubernetes
// server. Escaped paths accepted by the guard must preserve protected finalizers.
func TestCrossReviewFinalizerPatchIndirectPaths(t *testing.T) {
	for _, tc := range []struct{ typ, patch string }{
		{"json", `[{"op":"copy","from":"/spec","path":""}]`},
		{"json", `[{"op":"copy","from":"/spec","path":"/metadata"}]`},
		{"json", `[{"op":"move","from":"/metadata/finalizers","path":"/spec/saved"}]`},
		{"json", `[{"op":"move","from":"/metadata","path":"/spec/saved"}]`},
		{"json", `[{"op":"move","from":"","path":"/spec/saved"}]`},
		{"json", `[{"op":"add","path":"/metadata/finalizers/-","value":"other"}]`},
		{"json", `[{"op":"replace","path":"/metadata/\u0066inalizers","value":[]}]`},
		{"strategic", `{"$patch":"replace","metadata":{"name":"x"}}`},
		{"strategic", `{"metadata":{"$retainKeys":["name"]}}`},
		{"strategic", `{"metadata":{"$deleteFromPrimitiveList/finalizers":["protect"]}}`},
		{"merge", `{"metadata":{"\u0066inalizers":null}}`},
	} {
		t.Run(tc.patch, func(t *testing.T) { require.ErrorIs(t, ValidateFinalizerPatch(tc.typ, tc.patch), ErrManagedMutation) })
	}
	original := []byte(`{"metadata":{"name":"x","finalizers":["protect"],"labels":{}},"spec":{}}`)
	for _, patch := range []string{
		`[{"op":"test","path":"/metadata/finalizers/0","value":"protect"}]`,
		`[{"op":"copy","from":"/metadata/finalizers","path":"/spec/copied"}]`,
		`[{"op":"add","path":"/metadata/labels/example.com~1flag","value":"yes"}]`,
		`[{"op":"add","path":"/metadata/labels/~0finalizers","value":"ordinary label"}]`,
		`[{"op":"add","path":"/metadata~1finalizers","value":[]}]`,
	} {
		t.Run(patch, func(t *testing.T) {
			require.NoError(t, ValidateFinalizerPatch("json", patch))
			parsed, err := jsonpatch.DecodePatch([]byte(patch))
			require.NoError(t, err)
			after, err := parsed.Apply(original)
			require.NoError(t, err)
			var obj struct {
				Metadata struct {
					Finalizers []string `json:"finalizers"`
				} `json:"metadata"`
			}
			require.NoError(t, json.Unmarshal(after, &obj))
			require.Equal(t, []string{"protect"}, obj.Metadata.Finalizers)
		})
	}
}
