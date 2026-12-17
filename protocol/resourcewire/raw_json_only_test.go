package resourcewire

import (
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// Raw-json-only resources (docs/specs/agent-kinds-and-outbox.md, criteria
// 32-35).

func kindFixture(kind string) []byte {
	return []byte(`{"apiVersion":"v1","kind":"` + kind + `","metadata":{"name":"n","namespace":"rook-ceph","uid":"0b1c","labels":{"a":"b"}},` +
		`"spec":{"size":9007199254740993,"ratio":0.25,"small":3,"list":[1,"two",null,true]},"status":{"phase":"Ready"}}`)
}

// For every catalog kind, a resource carrying only raw_json reads exactly as
// one carrying both forms: the same map (exact integers included) and the
// same stored JSON.
func TestRawJSONOnlyReadsLikeBothFormsForEveryKind(t *testing.T) {
	for _, spec := range agentwire.Kinds() {
		st, exact, err := Encode(kindFixture(spec.Kind))
		require.NoError(t, err)
		both := &v1.ResourceChange{Identifier: &v1.ResourceIdentifier{Kind: spec.Kind}, Data: st, RawJson: exact}
		raw := &v1.ResourceChange{Identifier: &v1.ResourceIdentifier{Kind: spec.Kind}, RawJson: exact}
		require.Equal(t, Data(both), Data(raw), spec.Kind)
		require.Equal(t, json.Number("9007199254740993"), Data(raw)["spec"].(map[string]interface{})["size"], spec.Kind)
		bothJSON, err := JSON(both)
		require.NoError(t, err)
		rawJSON, err := JSON(raw)
		require.NoError(t, err)
		require.Equal(t, bothJSON, rawJSON, spec.Kind)
	}
}

// EncodeExact is Encode's exact document without building the Struct, and
// RestoreStruct rebuilds the very Struct Encode would have sent.
func TestExactEncodingAndStructRestoration(t *testing.T) {
	for _, raw := range [][]byte{kindFixture("Pod"), []byte(`[{"pool_name":"rbd"}]`), nil, []byte(`{"big":-9223372036854775808}`)} {
		st, exact, err := Encode(raw)
		require.NoError(t, err)
		only, err := EncodeExact(raw)
		require.NoError(t, err)
		require.Equal(t, exact, only)
		change := &v1.ResourceChange{RawJson: only}
		require.NoError(t, RestoreStruct(change))
		require.True(t, proto.Equal(st, change.Data))
	}
	_, err := EncodeExact([]byte(`{} {}`))
	require.Error(t, err)

	kept := &v1.ResourceChange{RawJson: []byte(`{"a":1}`), Data: nil}
	st, _, _ := Encode([]byte(`{"b":2}`))
	kept.Data = st
	require.NoError(t, RestoreStruct(kept))
	require.True(t, proto.Equal(st, kept.Data), "an existing Struct is never replaced")
	empty := &v1.ResourceChange{}
	require.NoError(t, RestoreStruct(empty))
	require.Nil(t, empty.Data, "a deletion without data stays without data")
}
