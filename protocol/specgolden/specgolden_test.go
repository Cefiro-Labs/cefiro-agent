package specgolden

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A golden that differs from what the code derives fails, naming the lines
// and the entry they are in; -update rewrites it, after which it passes. A
// missing golden fails too.
func TestStaleGoldenFailsUntilUpdated(t *testing.T) {
	dir := t.TempDir()
	table := map[string][]string{"CephCluster": {"scan", "watch"}, "KubernetesEvent": {"events"}}

	require.ErrorContains(t, compare(dir, "catalog.json", table, false), "catalog.json")

	require.NoError(t, compare(dir, "catalog.json", table, true))
	raw, err := os.ReadFile(filepath.Join(dir, "catalog.json"))
	require.NoError(t, err)
	require.Equal(t, "{\n  \"CephCluster\": [\n    \"scan\",\n    \"watch\"\n  ],\n  \"KubernetesEvent\": [\n    \"events\"\n  ]\n}\n", string(raw))
	require.NoError(t, compare(dir, "catalog.json", table, false))

	table["KubernetesEvent"] = []string{"watch"}
	err = compare(dir, "catalog.json", table, false)
	require.ErrorContains(t, err, "is stale")
	require.ErrorContains(t, err, "    \"KubernetesEvent\": [\n+     \"watch\"\n-     \"events\"")

	require.NoError(t, compare(dir, "catalog.json", table, true))
	require.NoError(t, compare(dir, "catalog.json", table, false))
}

// The diff lists the removed and added lines in order, so a new entry reads
// as one block even among repeated lines such as "},".
func TestLineDiffKeepsTheOrder(t *testing.T) {
	want := "{\n  \"a\": {\n    \"x\": 1\n  },\n  \"c\": {\n    \"x\": 3\n  }\n}\n"
	got := "{\n  \"a\": {\n    \"x\": 1\n  },\n  \"b\": {\n    \"x\": 2\n  },\n  \"c\": {\n    \"x\": 3\n  }\n}\n"
	require.Equal(t, "+   \"b\": {\n+     \"x\": 2\n+   },", lineDiff(want, got))
	require.Equal(t, "-   \"b\": {\n-     \"x\": 2\n-   },", lineDiff(got, want))
	require.Empty(t, lineDiff(got, got))
}

// A golden of thousands of lines with one changed line (the route catalog is
// about 5,000) aligns only the lines that differ: the quadratic alignment of
// the whole files reserved hundreds of MiB.
func TestLineDiffOfALargeGoldenAlignsOnlyTheChange(t *testing.T) {
	var want, got strings.Builder
	for i := range 10000 {
		fmt.Fprintf(&want, "  \"k%d\": %d,\n", i, i)
		v := i
		if i == 5000 {
			v = -1
		}
		fmt.Fprintf(&got, "  \"k%d\": %d,\n", i, v)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	diff := lineDiff(want.String(), got.String())
	runtime.ReadMemStats(&after)
	require.Contains(t, diff, "-   \"k5000\": 5000,")
	require.Contains(t, diff, "+   \"k5000\": -1,")
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<20), "the diff allocated more than 64 MiB")
}

// A changed attribute reads the same on every entry ("permit": "edit"): the
// diff gives the values above it in its entry, and the key of each block
// around it, so it shows which route or kind changed.
func TestLineDiffNamesTheEntryOfAChangedLine(t *testing.T) {
	type route struct {
		Method  string `json:"method"`
		Pattern string `json:"pattern"`
		Permit  string `json:"permit"`
		Level   string `json:"level"`
	}
	encode := func(table any) string {
		raw, err := json.MarshalIndent(table, "", "  ")
		require.NoError(t, err)
		return string(raw) + "\n"
	}
	routes := []route{{"GET", "/api/v1/pools", "view", "organization"}, {"POST", "/api/v1/pools/cleanup", "configure", "agent"}}
	want := encode(routes)
	routes[1].Permit = "edit"
	require.Equal(t, "      \"method\": \"POST\",\n      \"pattern\": \"/api/v1/pools/cleanup\",\n"+
		"+     \"permit\": \"edit\",\n-     \"permit\": \"configure\",", lineDiff(want, encode(routes)))
	// The level alone: the permit beside it is context too.
	routes[1].Permit, routes[1].Level = "configure", "organization"
	require.Equal(t, "      \"method\": \"POST\",\n      \"pattern\": \"/api/v1/pools/cleanup\",\n"+
		"      \"permit\": \"configure\",\n+     \"level\": \"organization\"\n-     \"level\": \"agent\"",
		lineDiff(want, encode(routes)))

	// A value in a list of a keyed entry: the keys around it, and the values
	// before it, not the list and the values of the kind above.
	type kind struct {
		Processor  string   `json:"processor"`
		Sources    []string `json:"sources"`
		Durability string   `json:"durability"`
	}
	kinds := map[string]kind{"CephCluster": {"ceph", []string{"scan", "watch"}, "durable"},
		"Pod": {"generic", []string{"scan", "watch"}, "rebuildable"}}
	want = encode(kinds)
	kinds["Pod"] = kind{"generic", []string{"scan", "events"}, "rebuildable"}
	require.Equal(t, "    \"Pod\": {\n      \"sources\": [\n        \"scan\",\n+       \"events\"\n-       \"watch\"",
		lineDiff(want, encode(kinds)))
	// An attribute under a block of its entry: the key and the value above
	// that block, not the block.
	kinds["Pod"] = kind{"generic", []string{"scan", "watch"}, "durable"}
	require.Equal(t, "    \"Pod\": {\n      \"processor\": \"generic\",\n"+
		"+     \"durability\": \"durable\"\n-     \"durability\": \"rebuildable\"", lineDiff(want, encode(kinds)))

	// The values beside a line are bounded: the nearest ones.
	long := make([]string, 0, 30)
	for i := range 30 {
		long = append(long, fmt.Sprintf("v%02d", i))
	}
	want = encode(map[string][]string{"values": long})
	long[29] = "changed"
	context := strings.Split(lineDiff(want, encode(map[string][]string{"values": long})), "\n")
	require.Len(t, context, 1+contextValues+2)
	require.Equal(t, []string{"    \"values\": [", "      \"v21\","}, context[:2])
	require.Equal(t, []string{"      \"v28\",", "+     \"changed\"", "-     \"v29\""}, context[len(context)-3:])
}

// The hint gives a command that runs from the module directory, with the
// flag after the package: before it, go test reads the package as the flag's
// value and finds no Go files.
func TestHintRunsFromTheModuleDirectory(t *testing.T) {
	require.Equal(t, "regenerate it from protocol/ with: go test ./specgolden/ -run '^TestRouteCatalogGolden$' -update\n"+
		"then make the spec table that copies it match, if one does: "+
		"tests/unit/test_spec_tables_<spec>.py (or test_agent_spec_tables.py) compares them",
		hint("TestRouteCatalogGolden"))
}
