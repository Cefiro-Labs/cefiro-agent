package reporting

import (
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// Exercise the production converter, transport and API persistence projection.
func TestResourceConversionPreservesExactIntegers(t *testing.T) {
	converter := NewConverters(slog.New(slog.NewTextHandler(io.Discard, nil)))
	for _, number := range []string{"9007199254740993", "18446744073709551615", "-9223372036854775808"} {
		t.Run(number, func(t *testing.T) {
			converted, err := converter.ConvertToProtoResourceChange(core.ResourceChange{
				Data: map[string]interface{}{"size": json.Number(number)},
			})
			require.NoError(t, err)
			wire, err := proto.Marshal(converted)
			require.NoError(t, err)
			received := new(v1.ResourceChange)
			require.NoError(t, proto.Unmarshal(wire, received))
			stored, err := resourcewire.JSON(received)
			require.NoError(t, err)
			require.JSONEq(t, `{"size":`+number+`}`, string(stored))
			require.Contains(t, string(stored), `"size":`+number)
		})
	}
}
