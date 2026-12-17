package resourcewire

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestExactIntegerSurvivesBothWireAndPersistence(t *testing.T) {
	for _, number := range []string{"9007199254740993", "18446744073709551615", "-9223372036854775808"} {
		t.Run(number, func(t *testing.T) {
			st, raw, err := Encode([]byte(`{"size":` + number + `,"ratio":1.25,"small":42}`))
			require.NoError(t, err)
			require.Equal(t, number, st.AsMap()["size"])
			source := &v1.ResourceChange{Data: st, RawJson: raw}
			wire, err := proto.Marshal(source)
			require.NoError(t, err)
			received := &v1.ResourceChange{}
			require.NoError(t, proto.Unmarshal(wire, received))
			require.Equal(t, json.Number(number), Data(received)["size"])
			require.Equal(t, float64(42), Data(received)["small"])
			stored, err := JSON(received)
			require.NoError(t, err)
			require.Contains(t, string(stored), `"size":`+number)
		})
	}
}
func TestLegacyAndMalformedExactPayload(t *testing.T) {
	st, _, err := Encode([]byte(`{"small":4}`))
	require.NoError(t, err)
	require.Equal(t, float64(4), Data(&v1.ResourceChange{Data: st})["small"])
	_, err = JSON(&v1.ResourceChange{Data: st, RawJson: []byte(`{} {}`)})
	require.Error(t, err)
	require.Nil(t, Data(&v1.ResourceChange{Data: st, RawJson: []byte(`bad`)}))
}

func TestUnmarshalDiscoveryShapesPreservesExactIntegersAndNormalizesSmallNumbers(t *testing.T) {
	raw := []byte(`{"size":9007199254740993,"ratio":1.25,"items":[{"small":42,"max":18446744073709551615}]}`)
	var object map[string]interface{}
	require.NoError(t, Unmarshal(raw, &object))
	require.Equal(t, json.Number("9007199254740993"), object["size"])
	require.Equal(t, float64(1.25), object["ratio"])
	nested := object["items"].([]interface{})[0].(map[string]interface{})
	require.Equal(t, float64(42), nested["small"])
	require.Equal(t, json.Number("18446744073709551615"), nested["max"])
	var array []interface{}
	require.NoError(t, Unmarshal(append(append([]byte("["), raw...), ']'), &array))
	require.Equal(t, object, array[0])
	var objects []map[string]interface{}
	require.NoError(t, Unmarshal(append(append([]byte("["), raw...), ']'), &objects))
	require.Equal(t, []map[string]interface{}{object}, objects)
	for _, malformed := range []string{`{`, `{} {}`, `{} trailing`} {
		require.Error(t, Unmarshal([]byte(malformed), &object))
	}
}
