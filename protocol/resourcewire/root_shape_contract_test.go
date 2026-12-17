package resourcewire

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestWireRootShapesKeepExactNumbersAlongsideLegacyProjection(t *testing.T) {
	for _, tc := range []struct{ raw, exact string }{{`[9007199254740993,1]`, `{"items":[9007199254740993,1]}`}, {`9007199254740993`, `{"value":9007199254740993}`}, {`null`, `{"value":null}`}, {``, `{}`}} {
		t.Run(tc.raw, func(t *testing.T) {
			legacy, raw, err := Encode([]byte(tc.raw))
			require.NoError(t, err)
			require.JSONEq(t, tc.exact, string(raw))
			require.NotNil(t, legacy)
			restored, err := JSON(&v1.ResourceChange{Data: legacy, RawJson: raw})
			require.NoError(t, err)
			require.Equal(t, raw, restored)
			if tc.raw == `9007199254740993` {
				require.Equal(t, "9007199254740993", legacy.AsMap()["value"])
				require.Equal(t, json.Number("9007199254740993"), Data(&v1.ResourceChange{RawJson: raw})["value"])
			}
		})
	}
	for _, invalid := range []string{`[`, `{} {}`} {
		legacy, raw, err := Encode([]byte(invalid))
		require.Error(t, err)
		require.Nil(t, legacy)
		require.Nil(t, raw)
	}
	raw, err := JSON(&v1.ResourceChange{})
	require.NoError(t, err)
	require.Equal(t, `{}`, string(raw))
}
