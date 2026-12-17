package ceph

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
)

// The monitor IGNORES an argument key it does not know and answers rc 0, so a
// misnamed key in any command the agent sends is a silent no-op that reads as
// success (see cephMonArgKeys). The builders are checked by
// TestAdminBuilders_ArgNamesMatchCephSignatures; this test holds every other
// command to the same signature map: the collector's command table, and the
// commands the read helpers, the guards, the CephFS snapshot removal and
// cephx_inspect really send.
func TestEveryCommandTheAgentSendsMatchesACephSignature(t *testing.T) {
	universal := map[string]bool{"prefix": true, "format": true}
	check := func(source string, command map[string]any) {
		t.Helper()
		prefix, _ := command["prefix"].(string)
		allowed, known := cephMonArgKeys[prefix]
		require.True(t, known, "%s: prefix %q is not a command this Ceph serves", source, prefix)
		for key := range command {
			if universal[key] {
				continue
			}
			require.Contains(t, allowed, key, "%s (%q): key %q would be silently ignored by the mon and the command would no-op with rc 0", source, prefix, key)
		}
	}

	// The collector's table and the two reads written inline beside it.
	tabled := 0
	for _, r := range agentwire.RadosResources() {
		if r.Prefix == "" {
			continue
		}
		command := map[string]any{"prefix": r.Prefix}
		for key, value := range r.Args {
			command[key] = value
		}
		check("table "+r.Name, command)
		tabled++
	}
	require.Positive(t, tabled)

	// What the code sends, recorded on one cluster that answers every query.
	info := readyConnInfo("rook-ceph")
	mock := safeCluster().withDefaultCollectResponses()
	mock.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
	mock.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
	mock.monByPrefix["fs subvolumegroup info"] = []byte(`{}`)
	mock.monByPrefix["osd pool ls"] = []byte(`[{"pool_name":"rbd","application_metadata":{"rbd":{}}}]`)
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	mgr := mgrWithConnInfoDeps(deps, info)
	ctx := context.Background()

	collector := collectorFor(mgr, nil, time.Minute)
	defer collector.CloseConnections(ctx)
	_, err := collector.Collect(ctx, info.Namespace)
	require.NoError(t, err)
	collector.walkSnapshots(ctx, info.Namespace)
	cloneNotComplete(ctx, mock, "myfs", "csi", "csi-vol-1")
	collector.readGroupInfo(ctx, mock, "myfs", &fsGroupEntry{group: "csi"})

	admin := adminFor(mgr)
	for _, operation := range []string{"pg_scrub", "osd_destroy", "osd_safe_to_destroy", "mon_remove", "cephfs_snap_rm", "cephx_inspect"} {
		// The outcome is not the point; the commands sent on the way are.
		_, _, _ = admin.ExecuteBoundAdminCommand(ctx, info.Namespace, operation, validAdminArgs[operation], testFSID)
	}

	// node_maintenance_inspect needs a cluster that answers its own reads.
	inspected := nodeMaintenanceCluster()
	_, err = adminFor(managerFor(inspected)).InspectNodeMaintenance(ctx, info.Namespace, nodemaint.InspectRequest{OSDs: []int{3}, Mons: []string{"a"}, MDS: []string{"myfs-a"}})
	require.NoError(t, err)

	seen := map[string]bool{}
	for i, command := range append(mock.sentCommands(), inspected.sentCommands()...) {
		check(fmt.Sprintf("sent command #%d", i), command)
		seen[command["prefix"].(string)] = true
	}
	for _, prefix := range []string{
		"osd df", "osd pool ls", "fs volume ls", "fs subvolumegroup ls", "fs subvolume ls", "fs subvolume snapshot ls",
		"fs subvolumegroup info", "fs clone status", "fsid", "quorum_status", "osd safe-to-destroy", "pg dump", "auth dump-keys", "health",
		"osd ok-to-stop", "mon ok-to-stop", "mds ok-to-stop", "osd dump", "osd tree", "mgr dump",
	} {
		require.True(t, seen[prefix], "the run never sent %q: the test would not see a misnamed key of it", prefix)
	}
}
