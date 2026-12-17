package ceph

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/pginventory"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestSplitRejectsPartialAndDuplicateMaps(t *testing.T) {
	for _, raw := range []string{`null`, `{}`, `{"pg_stats":null}`, `[{"pgid":"1.0","state":"active+clean"}]`, `[{"pgid":"bad","state":"active","acting":[],"up":[]}]`} {
		_, err := splitPGInventory([]byte(raw), uuid.NewString(), time.Now())
		require.Error(t, err, raw)
	}
	for _, raw := range []string{`[]`, `{"pg_stats":[]}`} {
		parts, err := splitPGInventory([]byte(raw), uuid.NewString(), time.Now())
		require.NoError(t, err)
		require.Len(t, parts, 1)
		require.Zero(t, parts[0].Total)
	}
	rows := make([]pginventory.PG, 100000)
	for i := range rows {
		rows[i] = pginventory.PG{ID: fmt.Sprintf("1.%x", i), State: "active+clean", Acting: []int{1, 2, 3}, Up: []int{1, 2, 3}}
	}
	blob, _ := json.Marshal(rows)
	parts, err := splitPGInventory(blob, uuid.NewString(), time.Now())
	require.NoError(t, err)
	require.Len(t, parts, 200)
	for _, p := range parts {
		b, _ := json.Marshal(p)
		require.Less(t, len(b), 1<<20)
	}
	rows[500] = rows[0]
	blob, _ = json.Marshal(rows)
	_, err = splitPGInventory(blob, uuid.NewString(), time.Now())
	require.Error(t, err)
}

func TestSplitAcceptsLeadingWhitespaceInBothShapes(t *testing.T) {
	row := `{"pgid":"1.0","state":"active+clean","acting":[1],"up":[1]}`
	for _, raw := range []string{"\n [" + row + "]", " \t{\"pg_stats\":[" + row + "]}\n"} {
		parts, err := splitPGInventory([]byte(raw), uuid.NewString(), time.Now())
		require.NoError(t, err, raw)
		require.Equal(t, 1, parts[0].Total)
	}
}

func TestSplitRejectsNullOSDsAndPreservesExplicitZero(t *testing.T) {
	for _, row := range []string{
		`{"pgid":"1.0","state":"active","acting":[0,null],"up":[0]}`,
		`{"pgid":"1.0","state":"active","acting":[0],"up":[null,0]}`,
	} {
		for _, doc := range []string{"[" + row + "]", `{"pg_stats":[` + row + `]}`} {
			parts, err := splitPGInventory([]byte(doc), uuid.NewString(), time.Now())
			require.Error(t, err)
			require.Empty(t, parts)
		}
	}
	parts, err := splitPGInventory([]byte(`[{"pgid":"1.0","state":"active","acting":[0],"up":[0]}]`), uuid.NewString(), time.Now())
	require.NoError(t, err)
	require.Equal(t, 0, parts[0].PGs[0].Acting[0])
	require.Equal(t, 0, parts[0].PGs[0].Up[0])
}
