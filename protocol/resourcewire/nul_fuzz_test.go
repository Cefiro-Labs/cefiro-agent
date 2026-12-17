package resourcewire

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"
)

// A U+0000 anywhere in a reported document is replaced with U+FFFD before
// raw_json is built (agent) and before it is stored (API, older agents
// included); the rest of the document, exact integers included, is unchanged
// (docs/specs/agent-kinds-and-outbox.md, criterion 39).

func nulReplaced(s string) string { return strings.ReplaceAll(s, "\x00", "\uFFFD") }

// nulDocument puts key and value at several depths: a top-level key, an
// annotation, an array element, and an object where key sits beside its own
// replacement, which must keep its value. size is the exact integer, or the
// decimal string the legacy Struct carries instead.
func nulDocument(key, value string, size interface{}) map[string]interface{} {
	collision := map[string]interface{}{key: value}
	collision[nulReplaced(key)] = "kept"
	doc := map[string]interface{}{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata":   map[string]interface{}{"name": "data", "annotations": map[string]interface{}{key: value}},
		"spec":       map[string]interface{}{"size": size, "ratio": 0.25, "list": []interface{}{value, float64(3)}},
		"collision":  collision,
	}
	doc[key] = []interface{}{map[string]interface{}{key: value}}
	return doc
}

func marshalJSON(t *testing.T, v interface{}) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

// plainJSON decodes without resourcewire, so a U+0000 left in the bytes shows.
func plainJSON(t *testing.T, raw []byte) interface{} {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v interface{}
	require.NoError(t, d.Decode(&v))
	return v
}

func FuzzResourcewireNeverEmitsNUL(f *testing.F) {
	for _, seed := range [][2]string{
		{"note", "a\x00b"},
		{"x\x00y", "v"},
		{"\x00", "\x00\x00"},
		{"k", `\u0000`}, // the six characters, not a U+0000: kept as they are
		{`k\`, "\\\x00"},
		{"\uFFFD\x00", "\x00\uFFFD"},
		{"metadata", "\x00"},
		{"note", "plain"},
		{"", ""},
	} {
		f.Add(seed[0], seed[1])
	}
	f.Fuzz(func(t *testing.T, key, value string) {
		// JSON carries valid UTF-8 only; the encoder would substitute invalid
		// bytes on its own.
		key, value = strings.ToValidUTF8(key, "\uFFFD"), strings.ToValidUTF8(value, "\uFFFD")
		const big = "9007199254740993"
		// Indented, so bytes that were re-encoded would show.
		var indented bytes.Buffer
		require.NoError(t, json.Indent(&indented, marshalJSON(t, nulDocument(key, value, json.Number(big))), "", "  "))
		raw := indented.Bytes()
		exactWant := nulDocument(nulReplaced(key), nulReplaced(value), json.Number(big))
		legacyWant := nulDocument(nulReplaced(key), nulReplaced(value), big)

		// Agent: raw_json and the Struct are free of U+0000, nothing else moved.
		st, exact, err := Encode(raw)
		require.NoError(t, err)
		require.Equal(t, plainJSON(t, marshalJSON(t, exactWant)), plainJSON(t, exact))
		require.Equal(t, legacyWant, st.AsMap())
		only, err := EncodeExact(raw)
		require.NoError(t, err)
		require.Equal(t, exact, only)

		// API: an older agent's raw_json and Struct, as they arrive.
		oldStruct, err := structpb.NewStruct(nulDocument(key, value, big))
		require.NoError(t, err)
		rawChange := &v1.ResourceChange{RawJson: raw}
		structChange := &v1.ResourceChange{Data: oldStruct}

		require.Equal(t, exactWant, Data(rawChange))
		require.Equal(t, legacyWant, Data(structChange))
		stored, err := JSON(rawChange)
		require.NoError(t, err)
		require.Equal(t, plainJSON(t, marshalJSON(t, exactWant)), plainJSON(t, stored))
		if !strings.Contains(key+value, "\x00") {
			require.True(t, bytes.Equal(raw, stored), "a document without U+0000 is stored as it arrived")
		}
		stored, err = JSON(structChange)
		require.NoError(t, err)
		require.Equal(t, plainJSON(t, marshalJSON(t, legacyWant)), plainJSON(t, stored))
		require.Equal(t, raw, rawChange.RawJson, "the change itself is not rewritten")
	})
}
