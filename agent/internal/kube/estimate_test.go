package kube

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// For any JSON value, decoded as a listed object is, MinJSONBytes never
// exceeds the length of its encoding, so a listing it takes past a cap is
// certain to pass the cap once marshalled (agent-commands criterion 24).
func FuzzMinJSONBytesIsALowerBound(f *testing.F) {
	for _, seed := range []string{
		`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p","labels":{"a":"b"}},"spec":{"containers":[{"ports":[{"containerPort":80}]}]}}`,
		`{"a":[0,1,2,3,-1,1e3,0.5,true,false,null,"<&>","é😀"],"b":{},"c":[]}`,
		`[1,[2,[3,{}]],"x"]`,
		`"\u0000\t\n"`,
		`12345678901234567890`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, doc string) {
		var value interface{}
		if json.Unmarshal([]byte(doc), &value) != nil {
			t.Skip("not JSON")
		}
		encoded, err := json.Marshal(value)
		require.NoError(t, err)
		require.LessOrEqual(t, MinJSONBytes(value), len(encoded))
		if object, ok := value.(map[string]interface{}); ok {
			item := unstructured.Unstructured{Object: object}
			encoded, err := json.Marshal([]unstructured.Unstructured{item})
			require.NoError(t, err)
			require.Less(t, MinJSONBytes(object)+1, len(encoded), "an item and its comma in a list answer")
		}
	})
}

// EstimateJSONBytes gates full-scan batching against the batch cap and the
// paged-list byte budget; an under-count builds a ChangeSet the API rejects
// outright, and the resources in it are silently lost for that cycle. It must
// never under-count, including for strings the encoder escapes and for long
// integers and floats.
func TestEstimateJSONBytes_NeverUnderCountsJSON(t *testing.T) {
	cases := map[string]interface{}{
		"null":    nil,
		"bool":    true,
		"string":  "a string with some length",
		"float":   float64(12345),
		"list":    []interface{}{"a", "b", float64(1)},
		"quotes":  `{"a":"b","c":["d"]}`,
		"slashes": `C:\\path\\to\\file`,
		"control": "\x00\x01\x1f\t\n\r",
		"html":    "<script>&amp;</script>",
		"invalid": "\xff\xfe\xc3",
		"lineSep": "\u2028\u2029",
		"keyEscapes": map[string]interface{}{
			"a\"b": "x", "c\\d": "y", "e\nf": "z",
		},
		"int64 max":         int64(math.MaxInt64),
		"int64 min":         int64(math.MinInt64),
		"int negative 10":   -10,
		"int64 power of 10": int64(1000000000000000000),
		"float extreme":     -1.2345678901234567e-308,
		"float large":       1.7976931348623157e308,
		"float tiny":        5e-324,
		"object": map[string]interface{}{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]interface{}{
				"name": "pod-1", "namespace": "rook-ceph",
				"annotations": map[string]interface{}{"cfg": `{"a":"b","c":"\"d\""}`},
			},
			"spec": map[string]interface{}{"containers": []interface{}{map[string]interface{}{"image": "quay.io/ceph:v18"}}},
		},
	}
	for name, v := range cases {
		t.Run(name, func(t *testing.T) {
			actual, err := json.Marshal(v)
			require.NoError(t, err)
			require.GreaterOrEqual(t, EstimateJSONBytes(v), len(actual), "under-counted %T (%s)", v, actual)
		})
	}
}

// Whatever string or integer the encoder is given, the estimate covers its
// encoding. The string and the integer are estimated apart, so the slack of
// one cannot hide an under-count of the other.
func FuzzEstimateJSONBytesIsAnUpperBound(f *testing.F) {
	for _, seed := range []string{"", "plain", `"`, `\`, "\x00", "<&>", "\xff", "\u2028", "é😀"} {
		f.Add(seed, int64(0))
	}
	for _, run := range []string{`"`, `\`, "\x00", "\n", "<", "&", "\xff", "\u2028"} {
		f.Add(strings.Repeat(run, 16), int64(1)) // escapes dominate, so slack cannot hide an under-count
	}
	f.Add("n", int64(math.MinInt64))
	f.Add("n", int64(-10))
	f.Add("n", int64(math.MaxInt64))
	f.Fuzz(func(t *testing.T, s string, n int64) {
		for _, v := range []interface{}{
			map[string]interface{}{s: []interface{}{s}},
			n,
			int(n),
		} {
			encoded, err := json.Marshal(v)
			require.NoError(t, err)
			require.GreaterOrEqual(t, EstimateJSONBytes(v), len(encoded), "%s", encoded)
		}
	})
}

// An unexpected type must fall back to a pessimistic size, so odd data can
// only close a batch early, never overshoot the gRPC frame limit.
func TestEstimateJSONBytes_UnknownTypeIsPessimistic(t *testing.T) {
	require.GreaterOrEqual(t, EstimateJSONBytes(struct{ X int }{1}), 64*1024, "unknown types must be over-counted")
}
