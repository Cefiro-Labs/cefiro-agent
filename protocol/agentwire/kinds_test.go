package agentwire

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The catalog's own rules: one entry per kind, and only history (Events) and
// RADOS telemetry may outlive the agent process. Kubernetes and capacity state
// is rebuilt by the next scan, so persisting it could resurrect deleted rows.
func TestKindCatalogDurabilityRules(t *testing.T) {
	seen := map[string]bool{}
	for _, spec := range kindCatalog {
		require.NotEmpty(t, spec.Kind)
		require.False(t, seen[spec.Kind], "duplicate kind %q", spec.Kind)
		seen[spec.Kind] = true

		durable := spec.Durability == DurableUntilACK
		require.Equal(t, durable, IsDurableKind(spec.Kind), spec.Kind)
		if spec.Sources&(SourceFullScan|SourceWatch|SourceCapacity) != 0 || spec.Legacy() {
			require.False(t, durable, "%s is rebuildable state and must never be durable", spec.Kind)
		}
		if spec.Sources&(SourceEvents|SourceRADOS) != 0 {
			require.True(t, durable, "%s has no rebuild path and must be durable until ACK", spec.Kind)
			require.Equal(t, spec.Sources&(SourceEvents|SourceRADOS), spec.Sources,
				"%s mixes a durable source with a rebuildable one", spec.Kind)
		}
		got, ok := LookupKind(spec.Kind)
		require.True(t, ok)
		require.Equal(t, spec, got)
	}
	require.Len(t, Kinds(), len(kindCatalog))
	require.False(t, IsDurableKind("NotAKind"))
	_, ok := LookupKind("NotAKind")
	require.False(t, ok)
}
