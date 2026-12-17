package ceph

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
)

func TestRbdSnapRmOpValidation(t *testing.T) {
	op, ok := adminOps["rbd_snap_rm"]
	if !ok {
		t.Fatal("rbd_snap_rm not registered")
	}
	if op.exec == nil {
		t.Fatal("rbd_snap_rm must run via the exec (librbd) path")
	}

	valid := map[string]string{"pool": "rbd", "name": "csi-snap-a", "kind": "clone", "source": "csi-vol-b"}
	if _, err := op.build(valid); err != nil {
		t.Fatalf("valid args rejected: %v", err)
	}
	// A clone may have no known parent (flattened).
	if _, err := op.build(map[string]string{"pool": "rbd", "name": "csi-snap-a", "kind": "clone"}); err != nil {
		t.Fatalf("clone without source rejected: %v", err)
	}

	bad := []map[string]string{
		{"name": "csi-snap-a", "kind": "clone"},                                   // no pool
		{"pool": "rbd", "name": "my-image", "kind": "clone"},                      // non-CSI target
		{"pool": "rbd", "name": "csi-snap-a", "kind": "flatten"},                  // unknown kind
		{"pool": "rbd", "name": "csi-snap-a", "kind": "direct"},                   // direct needs source
		{"pool": "rbd", "name": "csi-snap-a", "kind": "direct", "source": "img1"}, // non-CSI source
	}
	for _, args := range bad {
		if _, err := op.build(args); err == nil {
			t.Errorf("expected build error for %v", args)
		}
	}

	mock := newMockCephClient(readyConnInfo("rook-ceph"))
	cmd, err := op.build(valid)
	if err != nil {
		t.Fatalf("build(valid): %v", err)
	}
	out, err := op.exec(context.Background(), mock, cmd)
	if err != nil || !strings.Contains(out, "csi-snap-a") {
		t.Fatalf("exec: out=%q err=%v", out, err)
	}
	if len(mock.snapRmCalls) != 1 || mock.snapRmCalls[0] != "rbd/csi-snap-a/clone/csi-vol-b" {
		t.Fatalf("unexpected client call: %v", mock.snapRmCalls)
	}
}

func TestCephfsSnapRmOpBuild(t *testing.T) {
	op, ok := adminOps["cephfs_snap_rm"]
	if !ok {
		t.Fatal("cephfs_snap_rm not registered")
	}
	if op.exec == nil {
		t.Fatal("cephfs_snap_rm resolves the group and sends its mgr command itself")
	}

	cmd, err := op.build(map[string]string{
		"filesystem": "myfs", "subvolume": "csi-vol-b", "name": "csi-snap-a",
	})
	if err != nil {
		t.Fatalf("valid args rejected: %v", err)
	}
	// Arg names pinned: the mgr ignores unknown keys silently (see
	// TestAdminBuilders_ArgNamesMatchCephSignatures for the mon-side precedent).
	// group_name is resolved on the cluster by exec, never assumed here.
	for key, want := range map[string]any{
		"prefix": "fs subvolume snapshot rm", "vol_name": "myfs", "sub_name": "csi-vol-b",
		"snap_name": "csi-snap-a", "force": true,
	} {
		if got := cmd[key]; fmt.Sprintf("%v", got) != fmt.Sprintf("%v", want) {
			t.Errorf("cmd[%s] = %v, want %v", key, got, want)
		}
	}
	if _, assumed := cmd["group_name"]; assumed || op.exec == nil {
		t.Error("the subvolume group must be resolved on the cluster, not assumed by the builder")
	}

	bad := []map[string]string{
		{"subvolume": "csi-vol-b", "name": "csi-snap-a"},                        // no filesystem
		{"filesystem": "myfs", "subvolume": "subvol1", "name": "csi-snap-a"},    // non-CSI subvolume
		{"filesystem": "myfs", "subvolume": "csi-vol-b", "name": "snap1"},       // non-CSI snapshot
		{"filesystem": "my fs", "subvolume": "csi-vol-b", "name": "csi-snap-a"}, // bad charset
	}
	for _, args := range bad {
		if _, err := op.build(args); err == nil {
			t.Errorf("expected build error for %v", args)
		}
	}
}

// Criterion 35 (ceph-admin-operations): the irreversible snapshot removals
// only ever target Ceph-CSI objects, whatever the API sends. A snapshot not
// named csi-snap-*, or a source volume or subvolume not named csi-vol-*, is
// refused as not started before a connection is built, and nothing reaches
// Ceph, even with the reviewed FSID.
func TestSnapshotRemovalsRefuseNonCSINames(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, tc := range []struct {
		name, op string
		args     map[string]string
	}{
		{"rbd snapshot without the csi-snap- prefix", "rbd_snap_rm", map[string]string{"pool": "rbd", "name": "my-image", "kind": "clone"}},
		{"rbd snapshot with the prefix inside its name", "rbd_snap_rm", map[string]string{"pool": "rbd", "name": "x-csi-snap-1", "kind": "clone"}},
		{"rbd volume instead of a snapshot", "rbd_snap_rm", map[string]string{"pool": "rbd", "name": "csi-vol-1", "kind": "clone"}},
		{"rbd snapshot outside the charset", "rbd_snap_rm", map[string]string{"pool": "rbd", "name": "csi-snap-1/../x", "kind": "clone"}},
		{"direct snapshot on a foreign image", "rbd_snap_rm", map[string]string{"pool": "rbd", "name": "csi-snap-1", "kind": "direct", "source": "img1"}},
		{"direct snapshot without its source", "rbd_snap_rm", map[string]string{"pool": "rbd", "name": "csi-snap-1", "kind": "direct"}},
		{"clone of a foreign image", "rbd_snap_rm", map[string]string{"pool": "rbd", "name": "csi-snap-1", "kind": "clone", "source": "csi-snap-2"}},
		{"cephfs snapshot without the csi-snap- prefix", "cephfs_snap_rm", map[string]string{"filesystem": "myfs", "subvolume": "csi-vol-1", "name": "snap1"}},
		{"cephfs subvolume without the csi-vol- prefix", "cephfs_snap_rm", map[string]string{"filesystem": "myfs", "subvolume": "subvol1", "name": "csi-snap-1"}},
		{"cephfs snapshot named like a subvolume", "cephfs_snap_rm", map[string]string{"filesystem": "myfs", "subvolume": "csi-vol-1", "name": "csi-vol-2"}},
		{"cephfs subvolume outside the charset", "cephfs_snap_rm", map[string]string{"filesystem": "myfs", "subvolume": "csi-vol-1 x", "name": "csi-snap-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := safeCluster()
			built := 0
			deps := newTestDependencies()
			deps.clientFactory = func(CephConnInfo) CephClient { built++; return mock }
			manager := mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph"))
			req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: tc.op, Args: tc.args, ExpectedFsid: testFSID}
			result := handlers.HandleAdminCommand(context.Background(), "cmd-1", req, adminFor(manager), nil, logger)
			msg := result.GetCephAdminCommandResponse().GetError()
			require.Contains(t, msg, "invalid arguments")
			require.True(t, result.GetMutationNotStarted(), msg)
			require.Zero(t, built, "refused before a connection is built")
			require.Empty(t, mock.sentCommands(), "nothing reaches Ceph")
			require.Zero(t, executedCalls(mock))
			require.Zero(t, epochsOf(manager).Epoch("rook-ceph"))
		})
	}
}
