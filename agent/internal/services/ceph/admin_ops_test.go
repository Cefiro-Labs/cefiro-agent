package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"

	"github.com/stretchr/testify/require"
)

// TestAdminOpsMatchCanonical guards against drift between the agent's two
// executors and the shared canonical allow-list the API validates against: the
// RADOS executor's adminOps holds every operation of the RADOS class and none
// of the HTTP class (the rgw_ operations run in agent/internal/rgwadmin), and
// together with rgwadmin.Operations it is exactly cephadmin.Operations. If you
// add or remove an operation, update api/pkg/cephadmin/operations.go too
// (docs/specs/rgw-admin-operations.md, criterion 2).
func TestAdminOpsMatchCanonical(t *testing.T) {
	canonical := make(map[string]struct{}, len(cephadmin.Operations))
	for _, op := range cephadmin.Operations {
		canonical[op] = struct{}{}
	}

	// Every executor op must be in the canonical list, in the RADOS class.
	for op := range adminOps {
		if _, ok := canonical[op]; !ok {
			t.Errorf("executor op %q is missing from cephadmin.Operations", op)
		}
		if cephadmin.Executor(op) != cephadmin.ExecutorRADOS {
			t.Errorf("adminOps holds %q, an operation of the HTTP class", op)
		}
	}
	// Every canonical op of the RADOS class must have an executor; the others
	// are the RGW executor's catalog.
	for op := range canonical {
		if cephadmin.Executor(op) == cephadmin.ExecutorHTTP {
			if !rgwadmin.IsOperation(op) {
				t.Errorf("HTTP-class op %q is not in rgwadmin.Operations", op)
			}
			continue
		}
		if _, ok := adminOps[op]; !ok {
			t.Errorf("canonical op %q has no executor in adminOps", op)
		}
	}
	require.Len(t, adminOps, len(canonical)-len(rgwadmin.Operations), "the two executors cover the canonical list exactly")
}

// TestRbdTrashPurgeValidation checks the librbd op validates its pool arg up
// front (before any connection) and is wired through the exec path, not the
// mon/mgr command path.
func TestRbdTrashPurgeValidation(t *testing.T) {
	op, ok := adminOps["rbd_trash_purge"]
	if !ok {
		t.Fatal("rbd_trash_purge not registered")
	}
	if op.exec == nil {
		t.Fatal("rbd_trash_purge must run via the exec (librbd) path")
	}
	if _, err := op.build(map[string]string{}); err == nil {
		t.Error("expected an error when pool is missing")
	}
	if _, err := op.build(map[string]string{"pool": "rbd-pool"}); err != nil {
		t.Errorf("unexpected validation error for a valid pool: %v", err)
	}
}

// TestCrashOps checks the crash-module ops build the right Ceph command and
// validate their args: id-bearing ops reject a missing/garbage id, prune needs a
// non-negative keep, and archive-all/ls take no args.
func TestCrashOps(t *testing.T) {
	for _, name := range []string{"crash_archive", "crash_rm", "crash_info"} {
		op := adminOps[name]
		if _, err := op.build(map[string]string{}); err == nil {
			t.Errorf("%s: expected error for missing id", name)
		}
		if _, err := op.build(map[string]string{"id": "bad id!"}); err == nil {
			t.Errorf("%s: expected error for invalid id", name)
		}
		cmd, err := op.build(map[string]string{"id": "2024-01-02T03:04:05.678901Z_8e0a5c9d-dead-beef"})
		if err != nil {
			t.Errorf("%s: valid id rejected: %v", name, err)
		}
		if _, ok := cmd["prefix"]; !ok {
			t.Errorf("%s: build produced no prefix", name)
		}
	}

	prune := adminOps["crash_prune"]
	for _, invalid := range []string{"0", "0.5", "-1", "1.5", "NaN", ""} {
		_, err := prune.build(map[string]string{"keep": invalid})
		if err == nil {
			t.Errorf("unexpected crash prune for %q", invalid)
		}
	}
	if _, err := prune.build(map[string]string{}); err == nil {
		t.Error("crash_prune: expected error for missing keep")
	}
	if _, err := prune.build(map[string]string{"keep": "-1"}); err == nil {
		t.Error("crash_prune: expected error for negative keep")
	}
	if cmd, err := prune.build(map[string]string{"keep": "30"}); err != nil || cmd["keep"] != 30 {
		t.Errorf("crash_prune: valid keep failed: cmd=%v err=%v", cmd, err)
	}

	if _, err := adminOps["crash_archive_all"].build(map[string]string{}); err != nil {
		t.Errorf("crash_archive_all should take no args: %v", err)
	}
}

// TestMapCephCommandError turns a raw librados timeout (ret=-110) into a
// readable explanation, and passes other failures through.
func TestMapCephCommandError(t *testing.T) {
	timeout := mapCephCommandError("pg_scrub", false, codedErr{code: -110}, "timed out")
	if !strings.Contains(timeout.Error(), "timed out") || !strings.Contains(timeout.Error(), "primary OSD") {
		t.Errorf("timeout error not mapped to a friendly message: %v", timeout)
	}

	other := mapCephCommandError("pg_scrub", false, errors.New("rados: ret=-22, Invalid argument"), "EINVAL")
	if !strings.Contains(other.Error(), "EINVAL") || strings.Contains(other.Error(), "primary OSD") {
		t.Errorf("non-timeout error should pass through verbatim: %v", other)
	}

	plain := mapCephCommandError("osd_set_flag", false, errors.New("permission denied"), "")
	if !strings.Contains(plain.Error(), `ceph "osd_set_flag" failed`) {
		t.Errorf("error without status should still name the operation: %v", plain)
	}
}

func TestPgInactiveState(t *testing.T) {
	const dump = `{"pg_stats":[{"pgid":"1.0","state":"active+clean"},{"pgid":"1.1","state":"peering"}]}`
	pgDump := func(body string, err error) *mockCephClient {
		mock := newMockCephClient(readyConnInfo("rook-ceph"))
		mock.monByPrefix["pg dump"] = []byte(body)
		if err != nil {
			mock.monErrByPrefix["pg dump"] = err
		}
		return mock
	}

	for _, state := range []string{"inactive+inconsistent", "stale+active+inconsistent"} {
		body := strings.Replace(dump, "peering", state, 1)
		require.Equal(t, state, pgInactiveState(t.Context(), pgDump(body, nil), "1.1"))
	}

	if st := pgInactiveState(context.Background(), pgDump(dump, nil), "1.1"); st != "peering" {
		t.Errorf("inactive PG should report its state, got %q", st)
	}
	if st := pgInactiveState(context.Background(), pgDump(dump, nil), "1.0"); st != "" {
		t.Errorf("active PG must not be flagged, got %q", st)
	}
	// Unknown PG, query error, and bare-array form all return "" (proceed/no gate).
	if st := pgInactiveState(context.Background(), pgDump(dump, nil), "9.9"); st != "" {
		t.Errorf("unknown PG should not be flagged, got %q", st)
	}
	if st := pgInactiveState(context.Background(), pgDump(dump, errors.New("boom")), "1.1"); st != "" {
		t.Errorf("query failure should not block, got %q", st)
	}
	const bare = `[{"pgid":"2.0","state":"down"}]`
	if st := pgInactiveState(context.Background(), pgDump(bare, nil), "2.0"); st != "down" {
		t.Errorf("bare-array pgmap should parse, got %q", st)
	}
}

// The admin output always carries the count and both lists.
func TestTrashPurgeOutputKeepsTheCount(t *testing.T) {
	mock := safeCluster()
	mock.trashPurged = 2
	out, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "rbd_trash_purge", map[string]string{"pool": "rbd"}, testFSID)
	require.NoError(t, err)
	require.JSONEq(t, `{"purged":2,"failed":[],"skipped":[]}`, out)
}
