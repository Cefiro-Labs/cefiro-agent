package agentwire

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The resource table's own rules: one entry per name, a command for every
// table read, a wire kind for every resource, shape fields only where the
// shape uses them, and legacy names that never shadow a current kind.
func TestRadosResourceTableRules(t *testing.T) {
	names := map[string]bool{}
	current := map[string]bool{}
	for _, r := range RadosResources() {
		require.NotEmpty(t, r.Name)
		require.False(t, names[r.Name], "duplicate resource %q", r.Name)
		names[r.Name] = true
		got, ok := LookupRadosResource(r.Name)
		require.True(t, ok)
		require.Equal(t, r.Name, got.Name)

		if r.Read == RadosCommand {
			require.NotEmpty(t, r.Prefix, r.Name)
			require.NotEmpty(t, r.Command, r.Name)
			require.NotContains(t, r.Args, "prefix", r.Name)
			require.NotContains(t, r.Args, "format", r.Name)
		}
		require.Equal(t, r.Shape == RadosWrapped, r.WrapKey != "", "%s: WrapKey is for wrapped shapes only", r.Name)
		require.Equal(t, r.Shape == RadosComponentMetadata, r.IDField != "", "%s: IDField is for component metadata only", r.Name)
		if r.Shape == RadosComponentMetadata {
			require.Empty(t, r.Kind, r.Name)
			require.Len(t, r.FanoutKinds, 1, r.Name)
		} else {
			require.NotEmpty(t, r.Kind, r.Name)
		}
		if r.Shape != RadosComponentMetadata {
			require.Empty(t, r.FanoutKinds, "%s: only component metadata fans out", r.Name)
		}
		require.NotEmpty(t, r.WireKinds(), r.Name)
		for _, kind := range r.WireKinds() {
			require.False(t, current[kind], "kind %q produced by two resources", kind)
			current[kind] = true
			require.True(t, IsDurableKind(kind), kind)
		}
	}
	for _, r := range RadosResources() {
		for _, legacy := range r.LegacyKinds {
			require.False(t, current[legacy], "legacy name %q shadows a current kind", legacy)
			kind, ok := RadosCurrentKind(legacy)
			require.True(t, ok, legacy)
			require.Equal(t, r.PrimaryKind(), kind)
			spec, ok := LookupKind(legacy)
			require.True(t, ok, legacy)
			require.True(t, spec.Legacy(), legacy)
		}
	}
	_, ok := RadosCurrentKind("ceph_osd_dump")
	require.False(t, ok, "a current kind is not a legacy name")
	require.True(t, names[RadosPGInventory])
}
