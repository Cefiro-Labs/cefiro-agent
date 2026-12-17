package ceph

import (
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"

	"github.com/stretchr/testify/require"
)

var updateAdminBuildersGolden = flag.Bool("update-admin-builders-golden", false, "rewrite testdata/admin_builders_golden.json")

// adminBuilderVariants are the representative values each argument key takes
// in the golden, on top of the operation's valid fixture: other accepted
// forms, boundaries and refusals.
var adminBuilderVariants = map[string][]string{
	"id":         {"osd.7", "007", "abc", "-1", "2024-01-02T03:04:05.678901Z_8e0a5c9d-dead-beef", "x;y"},
	"ids":        {"0, 1 ,osd.2,,", " , , ", "1,x", "osd.5", "-1"},
	"who":        {"*", "osd.2", "x", "myfs-a", "a;b", "-1"},
	"name":       {"b", "csi-snap-other", "plain", "a;b"},
	"flag":       {"full", "pause", "nodeep-scrub"},
	"module":     {"prometheus", "crash"},
	"pgid":       {"12.3af", "1.g", "1"},
	"weight":     {"0", "1", "1.5", "NaN", "Inf", "abc"},
	"keep":       {"0", "x", "-1"},
	"pool":       {"pool.with-dots_1", "../etc"},
	"var":        {"pg_autoscale_mode", "target_size_ratio", "hashpspool", "nosuch"},
	"val":        {"on", "0.5", "NaN", "+Inf", "bogus", "-1"},
	"key":        {"qos_bps_limit", "evil_key"},
	"kind":       {"clone", "other"},
	"source":     {"csi-snap-1", "image"},
	"filesystem": {"my.fs", "a b"},
	"subvolume":  {"csi-vol-x", "vol"},
	"request": {`{}`, `{"osds":[1,2]}`, `{"osds":[-1]}`, `{"mons":["a;b"]}`, `{"mds":["myfs-a","myfs-b"]}`,
		`{"pg_healthy_regex":"("}`, `{"pg_healthy_regex":"^active"}`, `{"unknown":1}`, `{} {}`, `[1]`},
}

// adminBuilderCases are the argument maps the golden builds an operation
// with: its valid fixture, no arguments, an extra key, and, for each key of
// the fixture, the key left out, blank, padded, with a space, and each of its
// variants.
func adminBuilderCases(op string) map[string]map[string]string {
	valid := validAdminArgs[op]
	with := func(key, value string) map[string]string {
		args := maps.Clone(valid)
		args[key] = value
		return args
	}
	cases := map[string]map[string]string{
		"valid":     valid,
		"empty":     {},
		"extra key": with("extra", "x"),
	}
	for key := range valid {
		without := maps.Clone(valid)
		delete(without, key)
		cases["without "+key] = without
		cases[key+" blank"] = with(key, "  ")
		cases[key+" padded"] = with(key, " "+valid[key]+" ")
		cases[key+" with a space"] = with(key, "a b")
		for _, value := range adminBuilderVariants[key] {
			cases[key+"="+value] = with(key, value)
		}
	}
	return cases
}

// renderAdminCommand writes a built command as sorted key=value pairs with
// each value's Go type, so an int that became a string, or a float that
// became an int, changes the golden.
func renderAdminCommand(cmd map[string]any) string {
	parts := make([]string, 0, len(cmd))
	for _, key := range slices.Sorted(maps.Keys(cmd)) {
		var value string
		switch v := cmd[key].(type) {
		case string:
			value = strconv.Quote(v)
		case []string:
			value = fmt.Sprintf("%#v", v)
		default:
			value = fmt.Sprintf("%T(%v)", v, v)
		}
		parts = append(parts, key+"="+value)
	}
	return strings.Join(parts, " ")
}

type adminBuilderGolden struct {
	ReadOnly bool `json:"read_only"`
	// Native is an operation that runs its own client calls (exec) instead
	// of sending the built command.
	Native bool              `json:"native"`
	Builds map[string]string `json:"builds"`
}

// Criteria 11 and 38: for every operation and representative arguments, the
// builder produces the same command (prefix, keys, values and their types) or
// the same error text, and the operation keeps its read-only class and its
// path. A change to a builder that is meant shows here; a refactor leaves the
// golden unchanged.
func TestAdminBuildersGolden(t *testing.T) {
	golden := map[string]adminBuilderGolden{}
	for _, op := range radosOps {
		spec, ok := adminOps[op]
		require.True(t, ok, op)
		require.Contains(t, validAdminArgs, op, "%s needs a valid fixture", op)
		entry := adminBuilderGolden{ReadOnly: cephadmin.IsReadOnly(op), Native: spec.exec != nil, Builds: map[string]string{}}
		for name, args := range adminBuilderCases(op) {
			cmd, err := spec.build(maps.Clone(args))
			if err != nil {
				entry.Builds[name] = "error: " + err.Error()
				continue
			}
			entry.Builds[name] = "command: " + renderAdminCommand(cmd)
		}
		golden[op] = entry
	}
	got, err := json.MarshalIndent(golden, "", "  ")
	require.NoError(t, err)
	got = append(got, '\n')
	path := filepath.Join("testdata", "admin_builders_golden.json")
	if *updateAdminBuildersGolden {
		require.NoError(t, os.WriteFile(path, got, 0o644))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "regenerate with go test -run '^TestAdminBuildersGolden$' -update-admin-builders-golden")
	require.Equal(t, string(want), string(got), "the admin builders changed; if that is meant, regenerate the golden with -update-admin-builders-golden")
}
