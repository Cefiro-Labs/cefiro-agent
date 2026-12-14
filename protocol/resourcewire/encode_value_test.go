package resourcewire

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// EncodeValue marshals a decoded document once and gives it the raw_json and
// the Struct that Encode, or EncodeExact, gives its JSON
// (docs/specs/agent-kinds-and-outbox.md, criterion 33).

// requireEncodeValueMatches checks EncodeValue(v) against Encode and
// EncodeExact of json.Marshal(v): the same bytes, the same Struct, and an
// error exactly when they fail.
func requireEncodeValueMatches(t *testing.T, v interface{}) {
	t.Helper()
	raw, marshalErr := json.Marshal(v)

	_, exact, err := EncodeValue(v, false)
	if marshalErr != nil {
		require.Error(t, err, "a document json.Marshal refuses is refused")
		_, _, err = EncodeValue(v, true)
		require.Error(t, err)
		return
	}
	wantExact, wantErr := EncodeExact(raw)
	require.Equal(t, wantErr != nil, err != nil, "EncodeExact error %v, EncodeValue error %v", wantErr, err)
	require.Equal(t, string(wantExact), string(exact), "raw_json-only bytes of %s", raw)

	st, both, err := EncodeValue(v, true)
	wantStruct, wantBoth, wantErr := Encode(raw)
	require.Equal(t, wantErr != nil, err != nil, "Encode error %v, EncodeValue error %v", wantErr, err)
	require.Equal(t, string(wantBoth), string(both), "raw_json bytes beside the Struct of %s", raw)
	require.True(t, proto.Equal(wantStruct, st), "Struct of %s", raw)
}

// documentGen builds a document from fuzz bytes: mostly the types an
// unstructured object holds, with the values that test json.Marshal's
// formatting (negative zero, the 2^53 boundary, exponents, HTML and control
// characters, U+2028), and now and then what EncodeValue must not take as it
// marshals: U+0000, invalid UTF-8, json.Number, float32, typed maps and
// slices, NaN.
type documentGen struct {
	data []byte
	i    int
}

func (g *documentGen) byte() byte {
	if g.i >= len(g.data) {
		return 0
	}
	b := g.data[g.i]
	g.i++
	return b
}

func (g *documentGen) u64() uint64 {
	var b [8]byte
	for k := range b {
		b[k] = g.byte()
	}
	return binary.BigEndian.Uint64(b[:])
}

var (
	paletteStrings = []string{"", "rook-ceph", "<a href=\"x\">&amp;</a>", "line\nbreak\ttab\"quote\\", "  ", "é�😀", "\x01\x1f", "a\x00b", "\xff\xfe", "500m"}
	paletteNumbers = []string{"1.0", "1e2", "-0", "0.1", "12345678901234567890", "9007199254740993", "1E-7"}
	paletteFloats  = []float64{0, math.Copysign(0, -1), 0.1, 1e-7, 1e-6, 1e20, 1e21, 123456789012345680, 1 << 53, 1<<53 + 2, -3.5, math.MaxFloat64, math.SmallestNonzeroFloat64}
)

func (g *documentGen) str() string {
	if g.byte()%4 == 0 {
		return paletteStrings[int(g.byte())%len(paletteStrings)]
	}
	b := make([]byte, g.byte()%10)
	for k := range b {
		b[k] = 'a' + g.byte()%26
		if g.byte()%16 == 0 {
			b[k] = g.byte() // any byte: NUL and invalid UTF-8 now and then
		}
	}
	return string(b)
}

func (g *documentGen) object(depth int) map[string]interface{} {
	m := map[string]interface{}{}
	for n := int(g.byte() % 6); n > 0; n-- {
		m[g.str()] = g.value(depth + 1)
	}
	return m
}

func (g *documentGen) value(depth int) interface{} {
	switch k := g.byte() % 20; {
	case k == 0:
		return nil
	case k == 1:
		return g.byte()%2 == 0
	case k <= 3:
		return paletteFloats[int(g.byte())%len(paletteFloats)]
	case k == 4:
		return math.Float64frombits(g.u64()) // NaN and Inf included
	case k == 5:
		return int64(g.u64())
	case k == 6:
		return g.u64()
	case k == 7:
		return int64(1<<53) + int64(int8(g.byte()))
	case k <= 10:
		return g.str()
	case k <= 13 && depth < 6:
		return g.object(depth)
	case k <= 15 && depth < 6:
		list := []interface{}{}
		for n := int(g.byte() % 4); n > 0; n-- {
			list = append(list, g.value(depth+1))
		}
		return list
	case k == 16:
		return json.Number(paletteNumbers[int(g.byte())%len(paletteNumbers)])
	case k == 17:
		return float32(math.Float64frombits(g.u64()))
	case k == 18:
		return []string{g.str()}
	default:
		return map[string]string{g.str(): g.str()}
	}
}

func FuzzEncodeValueMatchesEncodeExact(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("apiVersion: v1, kind: Pod, metadata, spec, status"))
	f.Add([]byte{5, 0, 11, 3, 2, 0, 12, 1, 7, 4, 3, 9, 6, 2, 16, 3, 8, 11, 0, 9})
	f.Add([]byte{3, 1, 7, 0, 4, 255, 240, 0, 0, 0, 0, 0, 0, 2, 0, 16, 2})
	f.Fuzz(func(t *testing.T, data []byte) {
		g := &documentGen{data: data}
		requireEncodeValueMatches(t, g.object(0))
	})
}

// The cases the fuzz reaches only by chance: the document as a whole is not
// an object, a cycle, nesting past the decoder's limit, and the fixed points
// at the edge of json.Marshal's number formatting.
func TestEncodeValueEdgesMatchEncodeExact(t *testing.T) {
	deep := func(levels int) map[string]interface{} {
		doc := map[string]interface{}{}
		for range levels {
			doc = map[string]interface{}{"n": doc}
		}
		return doc
	}
	cycle := map[string]interface{}{}
	cycle["self"] = cycle
	for name, v := range map[string]interface{}{
		"nil map":               map[string]interface{}(nil),
		"array":                 []interface{}{float64(1), "a"},
		"string":                "a",
		"cycle":                 cycle,
		"under the depth bound": deep(exactDepth - 2),
		"past the depth bound":  deep(exactDepth + 2),
		"past the decoder":      deep(10001),
		"numbers": map[string]interface{}{
			"negative zero": math.Copysign(0, -1), "2^53": float64(1 << 53), "2^53-1": int64(1<<53 - 1), "2^53+1": int64(1<<53 + 1),
			"1e21": 1e21, "1e20": 1e20, "1e-7": 1e-7, "max uint64": uint64(math.MaxUint64), "min int64": int64(math.MinInt64),
		},
		"nested nils": map[string]interface{}{"m": map[string]interface{}(nil), "l": []interface{}(nil), "e": []interface{}{}},
		"NaN":         map[string]interface{}{"x": math.NaN()},
	} {
		t.Run(name, func(t *testing.T) { requireEncodeValueMatches(t, v) })
	}
}
