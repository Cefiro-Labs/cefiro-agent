package ceph

import (
	"context"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// managerModuleCommands are the commands a manager module serves that the
// agent sends besides the RADOS table's Mgr reads: the CephFS snapshot walk
// (with the clone status of a subvolume whose listing failed) and group
// resolution, cephfs_snap_rm, and the balancer and crash operations.
var managerModuleCommands = []string{
	"fs volume ls", "fs subvolumegroup ls", "fs subvolume ls", "fs subvolume snapshot ls", "fs clone status", "fs subvolume snapshot rm",
	"balancer on", "balancer off",
	"crash ls", "crash info", "crash archive", "crash archive-all", "crash prune", "crash rm",
}

// Criterion 30: librados leaves a timed-out mgr_command queued with pointers
// into its caller's stack, and a late reply writes through them. No port
// offers it, and every command a collect or an admin operation sends, those a
// manager module serves included, reaches Ceph through a monitor.
func TestMgrBackedReadsGoThroughMonCommand(t *testing.T) {
	for _, port := range []reflect.Type{reflect.TypeFor[CephReader](), reflect.TypeFor[CephAdminClient]()} {
		_, ok := port.MethodByName("MgrCommand")
		assert.False(t, ok, "%s offers librados mgr_command", port)
	}

	routes := map[string]string{} // prefix -> where it was last sent
	record := func(mock *mockCephClient) {
		via := mock.sentCommandsVia()
		for i, cmd := range mock.sentCommands() {
			prefix, _ := cmd["prefix"].(string)
			want := "mon"
			if managerOnlyPrefixes[prefix] {
				want = "mgr" // the monitor answers EINVAL for these on Ceph 20.2.5
			}
			assert.Equal(t, want, via[i], "%q went to the wrong daemon", prefix)
			routes[prefix] = via[i]
		}
	}

	// A collect, and a snapshot walk that reaches a CephFS snapshot.
	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	mock.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
	mock.monByPrefix["fs subvolumegroup ls"] = []byte(`[{"name":"csi"}]`)
	mock.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
	mock.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-1"}]`)
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	collector := collectorFor(mgrWithConnInfoDeps(deps, info), slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)
	defer collector.CloseConnections(context.Background())
	_, err := collector.Collect(context.Background(), info.Namespace)
	require.NoError(t, err)
	require.True(t, collector.walkSnapshots(context.Background(), info.Namespace))
	record(mock)

	// A snapshot walk that meets a clone still being made.
	mock = newMockCephClient(info).withDefaultCollectResponses()
	mock.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
	mock.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
	mock.monErrByPrefix["fs subvolume snapshot ls"] = errEAGAIN
	mock.monByPrefix["fs clone status"] = cloneStatus("in-progress")
	deps = newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	cloneCollector := collectorFor(mgrWithConnInfoDeps(deps, info), slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)
	defer cloneCollector.CloseConnections(context.Background())
	require.True(t, cloneCollector.walkSnapshots(context.Background(), info.Namespace))
	record(mock)

	// Every admin operation, on a cluster that passes its guard.
	for op := range adminOps {
		mock := safeCluster()
		_, _, _ = adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, validAdminArgs[op], testFSID)
		record(mock)
	}

	mgrBacked := slices.Clone(managerModuleCommands)
	for _, r := range agentwire.RadosResources() {
		if r.Mgr {
			mgrBacked = append(mgrBacked, r.Prefix)
		}
	}
	for _, prefix := range mgrBacked {
		assert.Equal(t, "mon", routes[prefix], "%q was not sent through a monitor", prefix)
	}
}
