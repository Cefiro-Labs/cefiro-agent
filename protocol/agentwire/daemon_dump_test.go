package agentwire

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"

	"github.com/stretchr/testify/require"
)

// daemonDumpCase is one dump of testdata/daemon_dumps.json, the corpus the
// agent's converter test and the API's processor fuzz test share
// (docs/specs/agent-kinds-and-outbox.md, criterion 46). The "diverged" cases
// are dumps the agent used to send and the API refused.
type daemonDumpCase struct {
	Resource string `json:"resource"`
	Payload  string `json:"payload"`
	Accepted bool   `json:"accepted"`
	Why      string `json:"why"`
}

// daemonDump decodes a collector payload as the API reads it: the agent
// sends resourcewire's exact JSON of it (an empty payload as {}).
func daemonDump(t *testing.T, payload string) map[string]interface{} {
	t.Helper()
	exact, err := resourcewire.EncodeExact([]byte(payload))
	require.NoError(t, err)
	data, err := resourcewire.Decode(exact)
	require.NoError(t, err)
	return data
}

func TestDaemonDumpCorpus(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "daemon_dumps.json"))
	require.NoError(t, err)
	var cases []daemonDumpCase
	require.NoError(t, json.Unmarshal(raw, &cases))
	covered := map[string]map[bool]bool{}
	for _, tc := range cases {
		spec, ok := LookupRadosResource(tc.Resource)
		require.True(t, ok, tc.Resource)
		err := ValidateDaemonDump(spec.Kind, daemonDump(t, tc.Payload))
		require.Equal(t, tc.Accepted, err == nil, "%s %s: %s (%v)", tc.Resource, tc.Payload, tc.Why, err)
		if covered[tc.Resource] == nil {
			covered[tc.Resource] = map[bool]bool{}
		}
		covered[tc.Resource][tc.Accepted] = true
	}
	for _, resource := range []string{"osd_dump", "mon_dump", "mgr_dump", "fs_dump"} {
		require.Equal(t, map[bool]bool{true: true, false: true}, covered[resource], "%s needs accepted and refused cases", resource)
	}
	require.NoError(t, ValidateDaemonDump("ceph_mds_dump", map[string]interface{}{}), "other kinds have no rules here")
	require.Error(t, ValidateDaemonDump("ceph_fs_dump", map[string]interface{}{}), "the fs dump has rules")
}

func TestReadOSDDump(t *testing.T) {
	dump, err := ReadOSDDump(daemonDump(t, `{"osds":[{"osd":0,"up":1,"in":0},{"osd":7,"state":["down","OUT"]},{"osd":8,"up":0,"in":0,"state":["up","in"]},{"osd":9,"state":["UP","in","exists"]}],"pools":[{"pool":3}]}`))
	require.NoError(t, err)
	require.Equal(t, OSDDump{
		OSDs: []OSDState{
			{ID: 0, Up: true, In: false},
			{ID: 7, Up: false, In: false}, // explicit legacy tokens are known
			{ID: 8, Up: false, In: false}, // an explicit flag wins over tokens
			{ID: 9, Up: true, In: true},
		},
		OSDsListed: true, PoolIDs: []int{3}, PoolsListed: true,
	}, dump)

	dump, err = ReadOSDDump(daemonDump(t, `{"epoch":1}`))
	require.NoError(t, err)
	require.False(t, dump.OSDsListed, "no osds array proves nothing about absent OSDs")
	require.False(t, dump.PoolsListed)

	_, err = ReadOSDDump(daemonDump(t, `{"osds":[{"osd":1,"up":1,"in":1},{"osd":1,"up":1,"in":1}]}`))
	require.ErrorContains(t, err, "duplicate daemon")
}

func TestReadMonDump(t *testing.T) {
	dump, err := ReadMonDump(daemonDump(t, `{"mons":[{"name":"a","rank":0},{"name":"c","rank":2},{"name":"b","rank":1}],"quorum":[2,0]}`))
	require.NoError(t, err)
	require.Equal(t, MonDump{Monitors: []Monitor{{"a", 0, true}, {"c", 2, true}, {"b", 1, false}}}, dump)
}

func TestReadMgrDump(t *testing.T) {
	dump, err := ReadMgrDump(daemonDump(t, `{"active_name":"x","available":false,"standbys":[{"name":"y"},{"name":"z","available":false}]}`))
	require.NoError(t, err)
	require.Equal(t, MgrDump{Active: "x", Available: false, Standbys: []MgrStandby{{"y", true}, {"z", false}}}, dump,
		"a standby without its own flag is running; the active manager keeps the dump's flag")
}
