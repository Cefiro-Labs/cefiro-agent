package handlers

import (
	"context"
	"log/slog"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
)

// A nil inner message must return an error result, not panic (the per-command
// recover would swallow the panic and the API-side command would hang). One
// table covers every command handler.
func TestEveryHandlerAnswersANilRequestWithAnError(t *testing.T) {
	ctx := context.Background()
	rm := new(MockResourceManager)
	handlers := map[string]struct {
		call func() *pb.CommandResult
		want string
	}{
		"delete":                {func() *pb.CommandResult { return HandleDeleteResource(ctx, "c", rm, nil) }, "request cannot be nil"},
		"guarded delete":        {func() *pb.CommandResult { return HandleGuardedDeleteResource(ctx, "c", rm, nil) }, "expected UID is required"},
		"update":                {func() *pb.CommandResult { return HandleUpdateResource(ctx, "c", rm, nil, nil) }, "request cannot be nil"},
		"editor update":         {func() *pb.CommandResult { return HandleEditorUpdateResource(ctx, "c", rm, nil, nil) }, "request cannot be nil"},
		"list":                  {func() *pb.CommandResult { return HandleListResources(ctx, "c", rm, nil, readsIn()) }, "request cannot be nil"},
		"restart":               {func() *pb.CommandResult { return HandleRestartResource(ctx, "c", nil, rm, slog.Default()) }, "request cannot be nil"},
		"scrape config":         {func() *pb.CommandResult { return HandleSetScrapeConfig(ctx, "c", new(MockScraperManager), nil) }, "request cannot be nil"},
		"apply yaml":            {func() *pb.CommandResult { return HandleApplyYAML(ctx, "c", rm, nil) }, "empty manifest"},
		"create yaml":           {func() *pb.CommandResult { return HandleCreateYAML(ctx, "c", rm, nil) }, "empty manifest"},
		"editor apply yaml":     {func() *pb.CommandResult { return HandleEditorApplyYAML(ctx, "c", rm, nil) }, "empty manifest"},
		"volume reclaim policy": {func() *pb.CommandResult { return HandleVolumeReclaimPolicy(ctx, "c", rm, nil, readsIn()) }, "BAD_REQUEST"},
		"namespace options":     {func() *pb.CommandResult { return HandleNamespaceOptions(ctx, "c", rm, nil) }, "invalid namespace option query"},
	}
	for name, tc := range handlers {
		t.Run(name, func(t *testing.T) {
			var result *pb.CommandResult
			require.NotPanics(t, func() { result = tc.call() })
			require.NotNil(t, result)
			encoded, err := protojson.Marshal(result)
			require.NoError(t, err)
			assert.Contains(t, string(encoded), tc.want)
		})
	}
}
