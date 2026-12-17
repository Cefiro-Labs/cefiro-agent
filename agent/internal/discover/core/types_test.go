package core

import (
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: agent-kinds-and-outbox criteria 14 and 39. An encoded change carries
// the very raw_json the converter would build from its decoded document
// (U+0000 replaced, exact integers kept), and those bytes are a fixed point of
// EncodeExact, so they can be sent as they are.
func TestEncodedIsTheExactWireDocument(t *testing.T) {
	data := map[string]interface{}{
		"metadata": map[string]interface{}{"name": "osd-0", "resourceVersion": "42", "labels": map[string]interface{}{"a\x00b": "x\x00y"}},
		"spec":     map[string]interface{}{"html": "<a&b>", "sep": " ", "big": int64(9007199254740993), "ratio": 0.1, "list": []interface{}{int64(1), "two", nil, true}},
	}
	change := ResourceChange{Identifier: ResourceIdentifier{Kind: "Pod", Name: "osd-0"}, ResourceVersion: "42", Data: data, ChangeType: ChangeTypeUpdated}

	encoded := change.Encoded()
	raw, err := json.Marshal(data)
	require.NoError(t, err)
	want, err := resourcewire.EncodeExact(raw)
	require.NoError(t, err)
	assert.Equal(t, string(want), string(encoded.RawJSON))
	assert.Nil(t, encoded.Data, "the decoded document is not kept")
	assert.Equal(t, change.Identifier, encoded.Identifier)
	assert.Equal(t, "42", encoded.ResourceVersion)
	assert.Equal(t, ChangeTypeUpdated, encoded.ChangeType)
	assert.Contains(t, string(encoded.RawJSON), "9007199254740993")
	assert.NotContains(t, string(encoded.RawJSON), `\u0000`)

	again, err := resourcewire.EncodeExact(encoded.RawJSON)
	require.NoError(t, err)
	assert.Equal(t, string(encoded.RawJSON), string(again), "EncodeExact leaves an encoded document as it is")
	assert.NotNil(t, change.Data, "the original change is not modified")
}

// A change that is not a JSON object, or does not encode, stays decoded: the
// converter skips it as before, and the full scan breaks its cycle.
func TestEncodedKeepsWhatDoesNotEncode(t *testing.T) {
	for name, data := range map[string]interface{}{
		"nil":        nil,
		"nil map":    map[string]interface{}(nil),
		"not a map":  "text",
		"unmarshals": map[string]interface{}{"ch": make(chan int)},
	} {
		change := ResourceChange{Identifier: ResourceIdentifier{Kind: "Pod", Name: name}, Data: data}
		encoded := change.Encoded()
		assert.Nil(t, encoded.RawJSON, name)
		assert.Equal(t, change.Data, encoded.Data, name)
	}
}
