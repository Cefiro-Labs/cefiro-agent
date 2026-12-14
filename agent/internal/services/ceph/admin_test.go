package ceph

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAdminOps_BuildValidation(t *testing.T) {
	tests := []struct {
		name      string
		op        string
		args      map[string]string
		wantErr   bool
		wantKey   string // a key expected in the built command
		wantValue any    // expected value for wantKey (nil to skip)
	}{
		{name: "set flag valid", op: "osd_set_flag", args: map[string]string{"flag": "noout"}, wantKey: "key", wantValue: "noout"},
		{name: "set flag empty", op: "osd_set_flag", args: map[string]string{}, wantErr: true},
		{name: "set flag forbidden", op: "osd_set_flag", args: map[string]string{"flag": "full"}, wantErr: true},
		{name: "unset flag valid", op: "osd_unset_flag", args: map[string]string{"flag": "pause"}, wantKey: "key", wantValue: "pause"},

		{name: "reweight valid", op: "osd_reweight", args: map[string]string{"id": "3", "weight": "0.5"}, wantKey: "id", wantValue: 3},
		{name: "reweight osd-prefixed id", op: "osd_reweight", args: map[string]string{"id": "osd.7", "weight": "1"}, wantKey: "id", wantValue: 7},
		{name: "reweight out of range", op: "osd_reweight", args: map[string]string{"id": "3", "weight": "1.5"}, wantErr: true},
		{name: "reweight NaN", op: "osd_reweight", args: map[string]string{"id": "3", "weight": "NaN"}, wantErr: true},
		{name: "reweight Inf", op: "osd_reweight", args: map[string]string{"id": "3", "weight": "Inf"}, wantErr: true},
		{name: "reweight bad id", op: "osd_reweight", args: map[string]string{"id": "-1", "weight": "0.5"}, wantErr: true},
		{name: "reweight missing weight", op: "osd_reweight", args: map[string]string{"id": "3"}, wantErr: true},

		{name: "pool_set float valid", op: "pool_set", args: map[string]string{"pool": "replicapool", "var": "target_size_ratio", "val": "0.5"}, wantKey: "prefix", wantValue: "osd pool set"},
		{name: "pool_set float NaN", op: "pool_set", args: map[string]string{"pool": "replicapool", "var": "target_size_ratio", "val": "NaN"}, wantErr: true},
		{name: "pool_set float Inf", op: "pool_set", args: map[string]string{"pool": "replicapool", "var": "target_size_ratio", "val": "+Inf"}, wantErr: true},
		{name: "pool_set float negative", op: "pool_set", args: map[string]string{"pool": "replicapool", "var": "target_size_ratio", "val": "-1"}, wantErr: true},

		{name: "osd out single id", op: "osd_out", args: map[string]string{"id": "2"}, wantKey: "prefix", wantValue: "osd out"},
		{name: "osd in csv ids", op: "osd_in", args: map[string]string{"ids": "0, 1 ,osd.2"}, wantKey: "prefix", wantValue: "osd in"},
		{name: "osd out no ids", op: "osd_out", args: map[string]string{}, wantErr: true},

		{name: "pg repair valid", op: "pg_repair", args: map[string]string{"pgid": "1.0"}, wantKey: "pgid", wantValue: "1.0"},
		{name: "pg repair hex", op: "pg_repair", args: map[string]string{"pgid": "12.3af"}, wantKey: "pgid", wantValue: "12.3af"},
		{name: "pg repair bad", op: "pg_repair", args: map[string]string{"pgid": "not-a-pg"}, wantErr: true},
		{name: "pg scrub valid", op: "pg_scrub", args: map[string]string{"pgid": "5.1a"}, wantKey: "prefix", wantValue: "pg scrub"},
		{name: "pg deep-scrub valid", op: "pg_deep_scrub", args: map[string]string{"pgid": "5.1a"}, wantKey: "prefix", wantValue: "pg deep-scrub"},

		{name: "osd scrub wildcard", op: "osd_scrub", args: map[string]string{"who": "*"}, wantKey: "who", wantValue: "*"},
		{name: "osd scrub id", op: "osd_scrub", args: map[string]string{"who": "4"}, wantKey: "who", wantValue: "4"},
		{name: "osd scrub missing", op: "osd_scrub", args: map[string]string{}, wantErr: true},

		{name: "balancer on", op: "balancer_on", args: map[string]string{}, wantKey: "prefix", wantValue: "balancer on"},
		{name: "balancer off", op: "balancer_off", args: map[string]string{}, wantKey: "prefix", wantValue: "balancer off"},

		{name: "osd down id", op: "osd_down", args: map[string]string{"id": "2"}, wantKey: "prefix", wantValue: "osd down"},
		{name: "osd down missing", op: "osd_down", args: map[string]string{}, wantErr: true},
		{name: "osd destroy valid", op: "osd_destroy", args: map[string]string{"id": "3"}, wantKey: "id", wantValue: 3},
		{name: "osd destroy bad id", op: "osd_destroy", args: map[string]string{"id": "-1"}, wantErr: true},
		{name: "osd purge valid", op: "osd_purge", args: map[string]string{"id": "osd.5"}, wantKey: "id", wantValue: 5},
		{name: "osd purge missing", op: "osd_purge", args: map[string]string{}, wantErr: true},

		{name: "mgr fail valid", op: "mgr_fail", args: map[string]string{"who": "a"}, wantKey: "who", wantValue: "a"},
		{name: "mgr fail missing", op: "mgr_fail", args: map[string]string{}, wantErr: true},
		{name: "mgr fail bad name", op: "mgr_fail", args: map[string]string{"who": "a b"}, wantErr: true},

		{name: "mon remove valid", op: "mon_remove", args: map[string]string{"name": "b"}, wantKey: "name", wantValue: "b"},
		{name: "mon remove missing", op: "mon_remove", args: map[string]string{}, wantErr: true},
		{name: "mon remove bad name", op: "mon_remove", args: map[string]string{"name": "b;rm"}, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			op, ok := adminOps[tc.op]
			if !ok {
				t.Fatalf("operation %q missing from allow-list", tc.op)
			}
			cmd, err := op.build(tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got cmd=%v", cmd)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantKey != "" && tc.wantValue != nil {
				got := cmd[tc.wantKey]
				if got != tc.wantValue {
					t.Fatalf("cmd[%q] = %#v, want %#v", tc.wantKey, got, tc.wantValue)
				}
			}
		})
	}
}

func TestPoolSet_ValidationBranches(t *testing.T) {
	op := adminOps["pool_set"]
	_, err := op.build(map[string]string{"pool": "rbd", "var": "nosuch", "val": "1"})
	if err == nil || !strings.Contains(err.Error(), "not permitted") {
		t.Fatalf("expected var rejection, got %v", err)
	}
	_, err = op.build(map[string]string{"pool": "rbd", "var": "size", "val": "NaN"})
	if err == nil {
		t.Fatal("expected float validation error")
	}
	_, err = op.build(map[string]string{"pool": "rbd", "var": "pg_autoscale_mode", "val": "bogus"})
	if err == nil || !strings.Contains(err.Error(), "must be one of") {
		t.Fatalf("expected enum validation error, got %v", err)
	}
}

// Ceph's mon accepts a MonCommand with an unknown argument key by IGNORING it,
// defaulting the real argument to empty — and for `mds fail` it then returns
// rc 0 anyway ("MDS named ” does not exist"). So a wrong key is not a loud
// failure: the agent saw rc 0, the API logged success/200, the UI said done, and
// the failover never happened. Nothing above this layer can catch that, which is
// why the exact key names are pinned here.
//
// The names come from the mon's own get_command_descriptions on a live cluster —
// they are deliberately inconsistent upstream, so they cannot be inferred:
//
//	mds fail        -> role_or_gid   (NOT who)
//	osd pool scrub  -> who           (NOT pool)
//	mgr fail        -> who
//	osd scrub       -> who
//	mon remove      -> name
func TestAdminBuilders_ArgNamesMatchCephSignatures(t *testing.T) {
	cases := []struct {
		op      string
		args    map[string]string
		wantKey string
		wantVal any
	}{
		{"mds_fail", map[string]string{"who": "myfs-a"}, "role_or_gid", "myfs-a"},
		{"mgr_fail", map[string]string{"who": "a"}, "who", "a"},
		{"osd_scrub", map[string]string{"who": "0"}, "who", "0"},
		{"osd_deep_scrub", map[string]string{"who": "0"}, "who", "0"},
		{"mon_remove", map[string]string{"name": "a"}, "name", "a"},
		{"pool_scrub", map[string]string{"pool": "rbd"}, "who", []string{"rbd"}},
		{"pool_deep_scrub", map[string]string{"pool": "rbd"}, "who", []string{"rbd"}},
	}

	for _, tc := range cases {
		spec, ok := adminOps[tc.op]
		if !ok {
			t.Errorf("%s: operation not registered", tc.op)
			continue
		}
		got, err := spec.build(tc.args)
		if err != nil {
			t.Errorf("%s: build failed: %v", tc.op, err)
			continue
		}
		val, present := got[tc.wantKey]
		if !present {
			t.Errorf("%s: missing key %q — Ceph would ignore the target and no-op; got %v", tc.op, tc.wantKey, got)
			continue
		}
		if fmt.Sprintf("%v", val) != fmt.Sprintf("%v", tc.wantVal) {
			t.Errorf("%s[%s] = %v, want %v", tc.op, tc.wantKey, val, tc.wantVal)
		}
		// A stray legacy key would be silently ignored by the mon, so the target
		// must travel under the real name and nothing else.
		for _, dead := range []string{"who", "pool"} {
			if dead == tc.wantKey {
				continue
			}
			if _, bad := got[dead]; bad {
				t.Errorf("%s: stale key %q still sent (mon ignores it): %v", tc.op, dead, got)
			}
		}
	}
}

func TestAdminBuilders_PrefixesAndArgKeysExistInCeph(t *testing.T) {
	// `format` is accepted by essentially every Ceph command, so it never needs
	// to be listed per-prefix.
	universal := map[string]bool{"prefix": true, "format": true}

	for op := range adminOps {
		if _, ok := validAdminArgs[op]; !ok {
			t.Errorf("%s: no valid args — every operation must be pinned against the mon's real signature", op)
		}
	}

	for op, args := range validAdminArgs {
		assertAdminBuilderSignature(t, op, args, universal)
	}
}

func TestRequireHelpers_MoreBranches(t *testing.T) {
	_, err := requireOSDIDs(map[string]string{"ids": " , , "})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no valid OSD ids")

	_, err = requireFloatInRange(map[string]string{"weight": "NaN"}, "weight", 0, 1)
	require.Error(t, err)

	_, err = requireFloatInRange(map[string]string{"weight": "Inf"}, "weight", 0, 1)
	require.Error(t, err)

	v, err := requireFloatInRange(map[string]string{"weight": "0.5"}, "weight", 0, 1)
	require.NoError(t, err)
	assert.Equal(t, 0.5, v)
}

// cephMonArgKeys pins, per MonCommand prefix, the argument keys the mon ACTUALLY
// accepts, captured from `get_command_descriptions` on a live Ceph cluster
// (2026-08-02, Rook/RKE2). Regenerate with:
//
//	kubectl -n rook-ceph exec deploy/rook-ceph-mgr-a -c mgr -- python3 -c \
//	  "import rados,json,os; c=rados.Rados(conffile='', conf={'mon_host':os.environ['ROOK_CEPH_MON_HOST'],'keyring':'/etc/ceph/keyring-store/keyring'},name='mgr.a'); \
//	   c.connect(); print(c.mon_command(json.dumps({'prefix':'get_command_descriptions'}),b'')[1])"
//
// This exists because the mon IGNORES an unknown argument key and still returns
// rc 0: a misnamed key is a silent no-op that the agent, the API audit log and
// the UI all report as success. TestAdminBuilders_ArgNamesMatchCephSignatures
// above pins the exact value for the handful of keys that are counter-intuitive;
// this one is the blanket guard — no builder may emit a key the mon never heard
// of, and no builder may invent a prefix.
var cephMonArgKeys = map[string][]string{
	"osd set":                  {"key", "yes_i_really_mean_it"},
	"osd unset":                {"key"},
	"osd reweight":             {"id", "weight"},
	"osd out":                  {"ids"},
	"osd in":                   {"ids"},
	"osd down":                 {"ids", "definitely_dead"},
	"osd destroy":              {"id", "force", "yes_i_really_mean_it"},
	"osd purge":                {"id", "force", "yes_i_really_mean_it"},
	"osd crush rm":             {"name", "ancestor"},
	"mgr fail":                 {"who"},
	"mds fail":                 {"role_or_gid", "yes_i_really_mean_it"},
	"mon remove":               {"name"},
	"osd scrub":                {"who"},
	"osd deep-scrub":           {"who"},
	"pg scrub":                 {"pgid"},
	"pg deep-scrub":            {"pgid"},
	"pg repair":                {"pgid"},
	"balancer on":              {},
	"balancer off":             {},
	"osd pool set":             {"pool", "var", "val", "yes_i_really_mean_it"},
	"mgr module enable":        {"module", "force"},
	"mgr module disable":       {"module"},
	"osd ok-to-stop":           {"ids", "max"},
	"osd safe-to-destroy":      {"ids"},
	"mon ok-to-stop":           {"ids"},
	"mds ok-to-stop":           {"ids"},
	"osd tree":                 {"epoch", "states"},
	"osd pool scrub":           {"who"},
	"osd pool deep-scrub":      {"who"},
	"osd pool rm":              {"pool", "pool2", "yes_i_really_really_mean_it", "yes_i_really_really_mean_it_not_faking"},
	"crash ls":                 {"format"},
	"crash info":               {"id"},
	"crash archive":            {"id"},
	"crash archive-all":        {},
	"crash prune":              {"keep"},
	"crash rm":                 {"id"},
	"fs subvolume snapshot rm": {"vol_name", "sub_name", "snap_name", "group_name", "force"},

	// READ path (state_collector.go + snapshot_inventory.go + pgInactiveState).
	// Same live dump, same danger: a key the mon ignores yields a payload that
	// answers a DIFFERENT question, and the API stores it as cluster truth.
	"status":                    {},
	"mon dump":                  {"epoch"},
	"mgr dump":                  {"epoch"},
	"osd dump":                  {"epoch"},
	"fs dump":                   {"epoch"},
	"osd crush dump":            {},
	"osd crush rule dump":       {"name"},
	"mon metadata":              {"id"},
	"mgr metadata":              {"who"},
	"osd metadata":              {"id"},
	"mds metadata":              {"who"},
	"df":                        {"detail"},
	"health":                    {"detail"},
	"pg stat":                   {},
	"pg dump_stuck":             {"stuckops", "threshold"},
	"pg dump":                   {"dumpcontents"},
	"balancer status":           {},
	"progress json":             {},
	"osd pool autoscale-status": {},
	"osd pool stats":            {"pool_name"},
	"device ls":                 {},
	"osd pool ls":               {"detail"},
	"osd df":                    {"output_method", "filter_by", "filter"},
	"fs volume ls":              {},
	"fs subvolume ls":           {"vol_name", "group_name"},
	"fs subvolumegroup ls":      {"vol_name"},
	"fs subvolume snapshot ls":  {"vol_name", "sub_name", "group_name"},
	"fs clone status":           {"vol_name", "clone_name", "group_name"},
	"fs subvolumegroup info":    {"vol_name", "group_name"},

	// The guards and cephx_inspect. Their signatures are taken from the Ceph
	// source (MonCommands.h), not from the live capture above.
	"service dump":   {},
	"fsid":           {},
	"quorum_status":  {},
	"auth dump-keys": {},
}

func assertAdminBuilderSignature(t *testing.T, operation string, args map[string]string, universal map[string]bool) {
	t.Helper()
	spec, ok := adminOps[operation]
	if !ok {
		t.Errorf("%s: sample args for an operation that no longer exists", operation)
		return
	}
	command, err := spec.build(args)
	if err != nil {
		t.Errorf("%s: build failed with sample args %v: %v", operation, args, err)
		return
	}
	prefix, hasPrefix := command["prefix"].(string)
	if !hasPrefix {
		return
	}
	allowed, known := cephMonArgKeys[prefix]
	if !known {
		t.Errorf("%s: prefix %q is not a command this Ceph serves — the mon would reject it", operation, prefix)
		return
	}
	allowSet := map[string]bool{}
	for _, key := range allowed {
		allowSet[key] = true
	}
	for key := range command {
		if !universal[key] && !allowSet[key] {
			t.Errorf("%s (%q): argument key %q is unknown to the mon — it would be SILENTLY IGNORED and the command would no-op with rc 0. Real keys: %v", operation, prefix, key, allowed)
		}
	}
}
