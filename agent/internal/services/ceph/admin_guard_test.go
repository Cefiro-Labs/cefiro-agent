package ceph

// Tests for docs/specs/ceph-admin-operations.md. Each test names the criterion
// it proves.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"

	"github.com/stretchr/testify/require"
)

const (
	testFSID  = "8e0a5c9d-1234-4abc-9def-0123456789ab"
	otherFSID = "11111111-2222-4333-8444-555555555555"
)

func fsidReply(fsid string) []byte { return []byte(fmt.Sprintf(`{"fsid":%q}`, fsid)) }

// validAdminArgs has one valid argument set per executor operation. The
// inventory tests below fail when an operation has none, so a new operation
// is covered by the guard and timeout tests automatically.
var validAdminArgs = map[string]map[string]string{
	"balancer_off":             {},
	"balancer_on":              {},
	"cephfs_snap_rm":           {"filesystem": "myfs", "subvolume": "csi-vol-1", "name": "csi-snap-1"},
	"cephx_inspect":            {},
	"crash_archive":            {"id": "2024-01-02T03:04:05.678901Z_abcd"},
	"crash_archive_all":        {},
	"crash_info":               {"id": "2024-01-02T03:04:05.678901Z_abcd"},
	"crash_ls":                 {},
	"crash_prune":              {"keep": "7"},
	"crash_rm":                 {"id": "2024-01-02T03:04:05.678901Z_abcd"},
	"mds_fail":                 {"who": "a"},
	"mgr_fail":                 {"who": "a"},
	"mgr_module_disable":       {"module": "dashboard"},
	"mgr_module_enable":        {"module": "dashboard"},
	"mon_remove":               {"name": "c"},
	"node_maintenance_inspect": {"request": `{"osds":[3],"mons":["a"],"mds":["myfs-a"]}`},
	"osd_deep_scrub":           {"who": "3"},
	"osd_destroy":              {"id": "3"},
	"osd_down":                 {"ids": "3"},
	"osd_in":                   {"ids": "3"},
	"osd_ok_to_stop":           {"ids": "3"},
	"osd_out":                  {"ids": "3"},
	"osd_crush_remove_host":    {"name": "node-a"},
	"osd_purge":                {"id": "3"},
	"osd_reweight":             {"id": "3", "weight": "0.5"},
	"osd_safe_to_destroy":      {"ids": "3"},
	"osd_scrub":                {"who": "3"},
	"osd_set_flag":             {"flag": "noout"},
	"osd_unset_flag":           {"flag": "noout"},
	"pg_deep_scrub":            {"pgid": "1.0"},
	"pg_repair":                {"pgid": "1.0"},
	"pg_scrub":                 {"pgid": "1.0"},
	"pool_deep_scrub":          {"pool": "rbd"},
	"pool_scrub":               {"pool": "rbd"},
	"pool_set":                 {"pool": "rbd", "var": "size", "val": "3"},
	"rbd_qos_set":              {"pool": "rbd", "key": "qos_iops_limit", "val": "100"},
	"rbd_snap_rm":              {"pool": "rbd", "name": "csi-snap-1", "kind": "direct", "source": "csi-vol-1"},
	"rbd_trash_purge":          {"pool": "rbd"},
}

// guardPrefixes are the read-only queries the guard and the target resolution
// (cephfs_snap_rm finding its subvolume group) send.
var guardPrefixes = map[string]bool{"fsid": true, "osd safe-to-destroy": true, "quorum_status": true, "osd crush dump": true, "fs subvolumegroup ls": true, "fs subvolume snapshot ls": true}

// safeCluster answers the guard as a healthy cluster with FSID testFSID: osd.3
// is safe to destroy and three monitors are all in quorum.
func safeCluster() *mockCephClient {
	mock := newMockCephClient(readyConnInfo("rook-ceph"))
	mock.monByPrefix["fsid"] = fsidReply(testFSID)
	mock.monByPrefix["osd safe-to-destroy"] = []byte(`{"safe_to_destroy":[3],"active":[],"missing_stats":[],"stored_pgs":[]}`)
	mock.monByPrefix["quorum_status"] = []byte(`{"quorum_names":["a","b","c"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`)
	mock.monByPrefix["osd crush dump"] = []byte(crushDump(-2, "node-a", "host", nil))
	mock.monByPrefix["fs subvolumegroup ls"] = []byte(`[{"name":"csi"}]`)
	mock.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-1"}]`)
	return mock
}

func managerFor(mock *mockCephClient) *CephConnManager {
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	return mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph"))
}

// executedCalls counts what reached Ceph beyond the guard's own queries: the
// operation's mon/mgr command or a librbd mutation.
func executedCalls(mock *mockCephClient) int {
	n := 0
	for _, cmd := range mock.sentCommands() {
		if prefix, _ := cmd["prefix"].(string); !guardPrefixes[prefix] {
			n++
		}
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	return n + mock.trashCalls + len(mock.snapRmCalls)
}

func requireNotStarted(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var notStartedErr *cephcontract.NotStartedError
	require.True(t, errors.As(err, &notStartedErr), "want a not-started refusal, got %v", err)
}

func irreversibleOps(t *testing.T) []string {
	t.Helper()
	var ops []string
	for _, op := range radosOps {
		if cephadmin.IsIrreversible(op) {
			require.Contains(t, validAdminArgs, op, "irreversible op %q needs a fixture", op)
			ops = append(ops, op)
		}
	}
	require.NotEmpty(t, ops)
	return ops
}

// Criteria 3, 4 and 9: for every irreversible operation, a missing, malformed
// or foreign FSID, or an unreadable live FSID, refuses the operation as not
// started and nothing reaches Ceph; the reviewed FSID runs it exactly once.
func TestIrreversibleOperationsRequireTheReviewedCluster(t *testing.T) {
	for _, op := range irreversibleOps(t) {
		for _, tc := range []struct {
			name     string
			expected string
			prepare  func(*mockCephClient)
		}{
			{name: "missing fsid"},
			{name: "malformed fsid", expected: "cluster-a"},
			{name: "other cluster", expected: otherFSID},
			{name: "live fsid unreadable", expected: testFSID, prepare: func(m *mockCephClient) { m.monErrByPrefix["fsid"] = errors.New("mon down") }},
			{name: "live fsid malformed", expected: testFSID, prepare: func(m *mockCephClient) { m.monByPrefix["fsid"] = []byte(`{"fsid":""}`) }},
		} {
			t.Run(op+"/"+tc.name, func(t *testing.T) {
				mock := safeCluster()
				if tc.prepare != nil {
					tc.prepare(mock)
				}
				_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, validAdminArgs[op], tc.expected)
				requireNotStarted(t, err)
				require.Zero(t, executedCalls(mock))
				if _, wellFormed := cephadmin.NormalizeFSID(tc.expected); !wellFormed {
					// An unbound request is refused before the cluster is even asked.
					require.Empty(t, mock.sentCommands())
				}
			})
		}
		t.Run(op+"/reviewed cluster", func(t *testing.T) {
			mock := safeCluster()
			_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, validAdminArgs[op], strings.ToUpper(testFSID))
			require.NoError(t, err)
			require.Equal(t, 1, executedCalls(mock))
		})
	}
}

// The catalog's "Agent guard" column: the operations that check a
// precondition of their own on the connection, after the FSID binding of an
// irreversible one, and the irreversible ones the agent binds to the reviewed
// cluster only (the snapshot removals check their target names in their build
// and resolve the CephFS group in their native step, not as a precondition).
func TestAdminPreconditionsMatchTheAgentGuardColumn(t *testing.T) {
	withPrecondition := map[string]bool{"osd_crush_remove_host": true, "osd_destroy": true, "osd_purge": true, "mon_remove": true, "pg_scrub": true, "pg_deep_scrub": true, "pg_repair": true}
	var fsidOnly []string
	for _, op := range radosOps {
		has := adminOps[op].precondition != nil
		require.Equal(t, withPrecondition[op], has, "%s: precondition", op)
		if cephadmin.IsIrreversible(op) && !has {
			fsidOnly = append(fsidOnly, op)
		}
	}
	slices.Sort(fsidOnly)
	require.Equal(t, []string{"cephfs_snap_rm", "crash_prune", "crash_rm", "rbd_snap_rm", "rbd_trash_purge"}, fsidOnly)
}

// pool_rm is not an operation: the API has not sent it since b0d9283b. One
// that still does gets the unknown-operation refusal, as not started, and
// nothing reaches Ceph; no RADOS pool-delete command is ever built.
func TestPoolRemovalIsRefusedAsAnUnknownOperation(t *testing.T) {
	_, known := adminOps["pool_rm"]
	require.False(t, known, "the executor must not know pool_rm")
	mock := safeCluster()
	_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "pool_rm", map[string]string{"pool": "rbd"}, testFSID)
	requireNotStarted(t, err)
	require.ErrorContains(t, err, "operation not allowed")
	require.Empty(t, mock.sentCommands())
}

// Criteria 5–7: preconditions. Unsafe and undecidable both refuse as not
// started; only a positive verdict runs the operation, once.
func TestIrreversiblePreconditions(t *testing.T) {
	const (
		mons3 = `"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}`
		mons5 = `"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"},{"name":"d"},{"name":"e"}]}`
	)
	type tc struct {
		name, op, target, reply string
		replyErr                error
		run                     bool
	}
	var cases []tc
	for _, op := range []string{"osd_destroy", "osd_purge"} {
		cases = append(cases,
			tc{name: "safe", op: op, reply: `{"safe_to_destroy":[3],"active":[],"missing_stats":[],"stored_pgs":[]}`, run: true},
			tc{name: "active", op: op, reply: `{"safe_to_destroy":[],"active":[3],"missing_stats":[],"stored_pgs":[]}`},
			tc{name: "stores pgs", op: op, reply: `{"safe_to_destroy":[],"active":[],"missing_stats":[],"stored_pgs":[3]}`},
			tc{name: "other id safe", op: op, reply: `{"safe_to_destroy":[4]}`},
			tc{name: "no verdict", op: op, reply: `{}`},
			tc{name: "unparseable", op: op, reply: `not json`},
			tc{name: "query error", op: op, replyErr: errors.New("EAGAIN")},
			tc{name: "query error with safe body", op: op, reply: `{"safe_to_destroy":[3]}`, replyErr: errors.New("EBUSY")},
		)
	}
	cases = append(cases,
		tc{name: "all in quorum", op: "mon_remove", target: "c", reply: `{"quorum_names":["a","b","c"],` + mons3 + `}`, run: true},
		tc{name: "remove the out-of-quorum mon", op: "mon_remove", target: "c", reply: `{"quorum_names":["a","b"],` + mons3 + `}`, run: true},
		tc{name: "quorum lost", op: "mon_remove", target: "a", reply: `{"quorum_names":["a","b"],` + mons3 + `}`},
		tc{name: "five mons keep majority", op: "mon_remove", target: "d", reply: `{"quorum_names":["a","b","c"],` + mons5 + `}`, run: true},
		tc{name: "five mons lose majority", op: "mon_remove", target: "a", reply: `{"quorum_names":["a","b","c"],` + mons5 + `}`},
		tc{name: "last mon", op: "mon_remove", target: "a", reply: `{"quorum_names":["a"],"monmap":{"mons":[{"name":"a"}]}}`},
		tc{name: "not in monmap", op: "mon_remove", target: "z", reply: `{"quorum_names":["a","b","c"],` + mons3 + `}`},
		tc{name: "empty monmap", op: "mon_remove", target: "c", reply: `{"quorum_names":["a"]}`},
		tc{name: "unparseable", op: "mon_remove", target: "c", reply: `[`},
		// A repeated or unknown quorum name never makes up the majority.
		tc{name: "a repeated quorum name counts once", op: "mon_remove", target: "a", reply: `{"quorum_names":["b","b","b"],` + mons3 + `}`},
		tc{name: "a quorum name outside the monmap", op: "mon_remove", target: "a", reply: `{"quorum_names":["b","x"],` + mons3 + `}`},
		tc{name: "a monmap that repeats a monitor", op: "mon_remove", target: "c", reply: `{"quorum_names":["a","b"],"monmap":{"mons":[{"name":"a"},{"name":"a"},{"name":"b"},{"name":"c"}]}}`},
		tc{name: "query error", op: "mon_remove", target: "c", replyErr: errors.New("timed out")},
	)
	for _, c := range cases {
		t.Run(c.op+"/"+c.name, func(t *testing.T) {
			mock := safeCluster()
			prefix, args := "osd safe-to-destroy", map[string]string{"id": "3"}
			if c.op == "mon_remove" {
				prefix, args = "quorum_status", map[string]string{"name": c.target}
			}
			mock.monByPrefix[prefix] = []byte(c.reply)
			if c.replyErr != nil {
				mock.monErrByPrefix[prefix] = c.replyErr
			}
			_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", c.op, args, testFSID)
			if c.run {
				require.NoError(t, err)
				require.Equal(t, 1, executedCalls(mock))
				return
			}
			requireNotStarted(t, err)
			require.Zero(t, executedCalls(mock))
		})
	}
}

// Criterion 8: a refusal reaches the API as mutation_not_started with the
// command ID and an error; a failure after execution started never does.
func TestGuardRefusalIsReportedAsNotStarted(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mock := safeCluster()
	req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "osd_purge", Args: map[string]string{"id": "3"}, ExpectedFsid: otherFSID}
	result := handlers.HandleAdminCommand(context.Background(), "cmd-1", req, adminFor(managerFor(mock)), nil, logger)
	require.Equal(t, "cmd-1", result.GetCommandId())
	require.True(t, result.GetMutationNotStarted())
	require.Contains(t, result.GetCephAdminCommandResponse().GetError(), "not the cluster that was reviewed")
	require.Zero(t, executedCalls(mock))

	mock = safeCluster()
	mock.monErrByPrefix["osd purge"] = codedErr{code: -110}
	req.ExpectedFsid = testFSID
	result = handlers.HandleAdminCommand(context.Background(), "cmd-2", req, adminFor(managerFor(mock)), nil, logger)
	require.False(t, result.GetMutationNotStarted(), "a command that reached Ceph has an uncertain outcome")
	require.NotEmpty(t, result.GetCephAdminCommandResponse().GetError())
}

// Criterion 10: after a timeout of any mutating operation the outcome is
// unknown, and the error never suggests retrying.
func TestMutatingTimeoutNeverSuggestsRetry(t *testing.T) {
	timeout := codedErr{code: -110} // librados: ret=-110, Connection timed out
	for op, spec := range adminOps {
		if cephadmin.IsReadOnly(op) {
			continue
		}
		args, ok := validAdminArgs[op]
		require.True(t, ok, "op %q needs a fixture", op)
		t.Run(op, func(t *testing.T) {
			mock := safeCluster()
			mock.trashErr, mock.snapRmErr, mock.qosErr = context.DeadlineExceeded, context.DeadlineExceeded, context.DeadlineExceeded
			cmd, err := spec.build(args)
			require.NoError(t, err)
			if prefix, ok := cmd["prefix"].(string); ok {
				mock.monErrByPrefix[prefix] = timeout
			}
			_, _, err = adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, args, testFSID)
			require.Error(t, err)
			require.NotContains(t, strings.ToLower(err.Error()), "retry")
			require.Contains(t, err.Error(), "outcome is unknown")
			var notStartedErr *cephcontract.NotStartedError
			require.False(t, errors.As(err, &notStartedErr))
		})
	}
}

var safeArgValue = regexp.MustCompile(`^[\w.:*+-]+$`)

// Criterion 11 (property): for every executor operation and arbitrary
// arguments, build either fails or yields a command whose keys are declared
// for that operation and whose string values are single safe tokens.
func FuzzAdminOpBuildersStayInsideTheirShape(f *testing.F) {
	keys := []string{"id", "ids", "weight", "who", "name", "pgid", "pool", "var", "val", "key", "flag", "module", "keep", "kind", "source", "filesystem", "subvolume"}
	for i := range radosOps {
		args := validAdminArgs[radosOps[i]]
		if radosOps[i] == "pool_set" {
			f.Add(uint8(i), "rbd", "quota_max_bytes", "1024", "", "")
			f.Add(uint8(i), "rbd", "quota_max_objects", "32", "", "")
		}
		if radosOps[i] == "rbd_trash_purge" {
			f.Add(uint8(i), "rbd", "", "", "namespace", "replicated")
		}
		f.Add(uint8(i), args["id"]+args["ids"]+args["who"]+args["name"]+args["pool"]+args["flag"]+args["module"]+args["keep"]+args["pgid"], args["var"]+args["key"]+args["kind"], args["val"]+args["weight"]+args["source"], "x", "y")
	}
	for i := range radosOps {
		f.Add(uint8(i), "a b;rm", "../etc", "-1", "", "")
	}
	f.Add(uint8(0), "a b", "../etc", "*", "1;rm", "\n")
	f.Fuzz(func(t *testing.T, opIndex uint8, a, b, c, extraKey, extraValue string) {
		op := radosOps[int(opIndex)%len(radosOps)]
		spec := adminOps[op]
		values := []string{a, b, c}
		args := map[string]string{extraKey: extraValue}
		for i, key := range keys {
			args[key] = values[i%len(values)]
		}
		cmd, err := spec.build(args)
		if err != nil {
			return
		}
		prefix, allowed := declaredCommandShape(t, op, args)
		require.Equal(t, prefix, cmd["prefix"])
		for key, value := range cmd {
			require.True(t, allowed[key], "%s produced undeclared key %q", op, key)
			checkSafeValue(t, op, key, value)
		}
		// Criterion 33: an irreversible OSD operation never carries force
		// or its synonym, so the manager re-checks safety when it runs.
		if op == "osd_destroy" || op == "osd_purge" {
			require.NotContains(t, cmd, "force", "%s sends force", op)
			require.NotContains(t, cmd, "yes_i_really_mean_it", "%s sends force's synonym", op)
		}
		// Criterion 35: a snapshot removal only ever names Ceph-CSI objects.
		switch op {
		case "rbd_snap_rm":
			require.True(t, strings.HasPrefix(cmd["name"].(string), cephcontract.CSISnapPrefix), "%s targets %v", op, cmd)
			if source := cmd["source"].(string); source != "" || cmd["kind"] == cephcontract.RBDSnapKindDirect {
				require.True(t, strings.HasPrefix(source, cephcontract.CSIVolPrefix), "%s targets %v", op, cmd)
			}
		case "cephfs_snap_rm":
			require.True(t, strings.HasPrefix(cmd["snap_name"].(string), cephcontract.CSISnapPrefix), "%s targets %v", op, cmd)
			require.True(t, strings.HasPrefix(cmd["sub_name"].(string), cephcontract.CSIVolPrefix), "%s targets %v", op, cmd)
		}
	})
}

func declaredCommandShape(t *testing.T, op string, args map[string]string) (any, map[string]bool) {
	t.Helper()
	if op == "pool_set" {
		if args["var"] == "quota_max_objects" || args["var"] == "quota_max_bytes" {
			return "osd pool set-quota", map[string]bool{"prefix": true, "pool": true, "field": true, "val": true}
		}
		return "osd pool set", map[string]bool{"prefix": true, "pool": true, "var": true, "val": true}
	}
	cmd, err := adminOps[op].build(validAdminArgs[op])
	require.NoError(t, err, op)
	keys := map[string]bool{}
	for key := range cmd {
		keys[key] = true
	}
	if op == "rbd_snap_rm" || op == "rbd_trash_purge" {
		keys["namespace"] = true
	}
	return cmd["prefix"], keys
}

func checkSafeValue(t *testing.T, op, key string, value any) {
	t.Helper()
	switch v := value.(type) {
	case string:
		if key == "prefix" {
			return
		}
		// Optional source of a clone snapshot may be empty.
		if v == "" && op == "rbd_snap_rm" && key == "source" {
			return
		}
		require.Regexp(t, safeArgValue, v, "%s.%s", op, key)
	case []string:
		require.NotEmpty(t, v)
		for _, item := range v {
			require.Regexp(t, safeArgValue, item, "%s.%s", op, key)
		}
	case int, float64, bool:
	default:
		t.Fatalf("%s.%s has unexpected type %T", op, key, value)
	}
}

// A null element of safe_to_destroy is no id: it must not read as osd.0.
func TestSafeToDestroyRefusesANullId(t *testing.T) {
	for _, reply := range []string{`{"safe_to_destroy":[null]}`, `{"safe_to_destroy":[0,null]}`, `{"safe_to_destroy":["0"]}`} {
		mock := safeCluster()
		mock.monByPrefix["osd safe-to-destroy"] = []byte(reply)
		_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "osd_destroy", map[string]string{"id": "0"}, testFSID)
		requireNotStarted(t, err)
		require.Zero(t, executedCalls(mock), reply)
	}
}

// crushDump is `osd crush dump` with the root, one bucket under test and a rule
// taking the root.
func crushDump(id int, name, typ string, items []int) string {
	it := ""
	for i, n := range items {
		if i > 0 {
			it += ","
		}
		it += fmt.Sprintf(`{"id":%d,"weight":65536,"pos":%d}`, n, i)
	}
	return fmt.Sprintf(`{"buckets":[{"id":-1,"name":"default","type_name":"root","items":[]},{"id":%d,"name":%q,"type_name":%q,"items":[%s]}],"rules":[{"steps":[{"op":"take","item":-1},{"op":"emit"}]}]}`, id, name, typ, it)
}

// The precondition of osd_crush_remove_host (osd-lifecycle D10): only an empty
// host bucket no rule takes is removed, and anything unclear sends nothing.
func TestCrushHostRemovalRefusesABucketThatIsNotAnEmptyHost(t *testing.T) {
	takesIt := `{"buckets":[{"id":-2,"name":"node-a","type_name":"host","items":[]}],"rules":[{"steps":[{"op":"take","item":-2}]}]}`
	cases := []struct {
		name, reply string
		replyErr    error
		args        map[string]string
		run         bool
	}{
		{name: "an empty host", reply: crushDump(-2, "node-a", "host", nil), run: true},
		{name: "a host that still holds an OSD", reply: crushDump(-2, "node-a", "host", []int{2})},
		{name: "a bucket of another type", reply: crushDump(-2, "node-a", "rack", nil)},
		{name: "a bucket that is absent", reply: crushDump(-2, "node-b", "host", nil)},
		{name: "a rule takes the bucket", reply: takesIt},
		{name: "an unreadable dump", reply: `[`},
		{name: "a dump without buckets", reply: `{}`},
		{name: "a dump that fails", replyErr: errors.New("timed out")},
		{name: "a name that is an OSD", reply: crushDump(-2, "node-a", "host", nil), args: map[string]string{"name": "osd.2"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mock := safeCluster()
			mock.monByPrefix["osd crush dump"] = []byte(c.reply)
			if c.replyErr != nil {
				mock.monErrByPrefix["osd crush dump"] = c.replyErr
			}
			args := map[string]string{"name": "node-a"}
			if c.args != nil {
				args = c.args
			}
			_, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "osd_crush_remove_host", args, testFSID)
			if c.run {
				require.NoError(t, err)
				require.Equal(t, 1, executedCalls(mock), "osd crush rm runs once")
				return
			}
			requireNotStarted(t, err)
			require.Zero(t, executedCalls(mock), "nothing is sent")
		})
	}
}
