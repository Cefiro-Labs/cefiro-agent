package ceph

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
)

var updateCollectorGolden = flag.Bool("update-collector-golden", false, "rewrite testdata/collector_wire_golden.json")

type collectorGolden struct {
	Commands  []string          `json:"commands"`
	Resources map[string]string `json:"resources"`
	Missing   []string          `json:"missing"`
}

func collectForGolden(t *testing.T, failing bool) collectorGolden {
	t.Helper()
	deps := newTestDependencies()
	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	// Distinct payloads, so a resource read into the wrong field shows. The
	// reads a manager module serves keep the payloads they were recorded with.
	for prefix := range mock.monByPrefix {
		switch prefix {
		case "status", "fsid", "osd pool ls", "device ls", "fs volume ls", "fs subvolumegroup ls":
		case "balancer status", "osd pool autoscale-status", "osd pool stats":
			mock.monByPrefix[prefix] = []byte(`{"mgr":"` + prefix + `"}`)
		default:
			mock.monByPrefix[prefix] = []byte(`{"mon":"` + prefix + `"}`)
		}
	}
	mock.monByPrefix["pg dump"] = []byte(`{"pg_map":{"pg_stats":[]}}`)
	mock.monByPrefix["progress json"] = []byte(`{"events":[]}`)
	if failing {
		// Every read fails but cluster_status, so the cycle is not a dead
		// connection and MissingRequired lists the required reads in order.
		for _, prefix := range []string{"mon dump", "mgr dump", "osd dump", "fs dump", "osd crush dump",
			"osd crush rule dump", "mon metadata", "mgr metadata", "osd metadata", "mds metadata", "df",
			"health", "pg stat", "pg dump", "pg dump_stuck", "osd pool ls", "osd df", "device ls"} {
			mock.monErrByPrefix[prefix] = errors.New("boom")
		}
		for _, prefix := range []string{"balancer status", "osd pool autoscale-status", "osd pool stats", "progress json"} {
			mock.monErrByPrefix[prefix] = errors.New("boom")
		}
	}
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	collector := collectorFor(mgrWithConnInfoDeps(deps, info), slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)
	// The snapshot walk runs in its own loop: one round first, so the collect
	// reports what it published. Only the collect's commands are pinned.
	collector.walkSnapshots(context.Background(), "rook-ceph")
	walked := len(mock.sentCommands())
	snap, err := collector.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)

	out := collectorGolden{Resources: map[string]string{}, Missing: snap.MissingRequired}
	via := mock.sentCommandsVia()[walked:]
	for i, cmd := range mock.sentCommands()[walked:] {
		raw, err := json.Marshal(cmd)
		require.NoError(t, err)
		out.Commands = append(out.Commands, via[i]+" "+string(raw))
	}
	for _, r := range cephcontract.SnapshotResources(snap) {
		name, payload := r.Name, r.Payload
		if payload == nil {
			out.Resources[name] = "nil"
			continue
		}
		if name == "snapshot_inventory" || name == "fs_subvolume_groups" {
			// Stamped with the wall-clock time of its walk.
			var doc map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(payload, &doc))
			delete(doc, "collected_at")
			payload, err = json.Marshal(doc)
			require.NoError(t, err)
		}
		sum := sha256.Sum256(payload)
		out.Resources[name] = hex.EncodeToString(sum[:8])
	}
	pg := sha256.Sum256(snap.PGInventory)
	out.Resources["(pg_inventory field)"] = hex.EncodeToString(pg[:8])
	return out
}

// TestCollectorWireGolden pins the commands a collect issues (order, where
// they go, arguments), the payload each resource of the snapshot table
// carries, and the order of the required reads reported missing. It was
// recorded before the RADOS resource table replaced the collector's own read
// list; the reads a manager module serves have gone to a monitor since.
func TestCollectorWireGolden(t *testing.T) {
	got := map[string]collectorGolden{
		"ok":      collectForGolden(t, false),
		"failing": collectForGolden(t, true),
	}
	path := filepath.Join("testdata", "collector_wire_golden.json")
	if *updateCollectorGolden {
		raw, err := json.MarshalIndent(got, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, append(raw, '\n'), 0o644))
	}
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var want map[string]collectorGolden
	require.NoError(t, json.Unmarshal(raw, &want))
	require.Equal(t, want, got)
}

// TestWrappedRadosResourcesAreBareArraysFromTheCollector pins agent-kinds
// criterion 67 on the collector's side: the converter sends a RadosWrapped
// resource as {WrapKey: payload}, so its payload must be the bare array the
// API reads under that key. A resource the collector builds as an object
// (the RBD namespace and subvolume group documents) must not be wrapped, or
// the API finds an object where it reads an array and closes the stream.
func TestWrappedRadosResourcesAreBareArraysFromTheCollector(t *testing.T) {
	deps := newTestDependencies()
	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	// What Ceph answers for the commands behind the wrapped resources: arrays.
	mock.monByPrefix["osd pool autoscale-status"] = []byte(`[{"pool_name":"replicapool","pg_num_target":32}]`)
	mock.monByPrefix["osd pool stats"] = []byte(`[{"pool_name":"replicapool","client_io_rate":{}}]`)
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	collector := collectorFor(mgrWithConnInfoDeps(deps, info), slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)
	collector.walkSnapshots(context.Background(), "rook-ceph")
	snap, err := collector.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)

	checked := map[string]bool{}
	for _, r := range cephcontract.SnapshotResources(snap) {
		spec, ok := agentwire.LookupRadosResource(r.Name)
		if !ok || r.Payload == nil {
			continue
		}
		trimmed := bytes.TrimSpace(r.Payload)
		if spec.Shape == agentwire.RadosWrapped {
			require.True(t, len(trimmed) > 0 && trimmed[0] == '[', "%s is wrapped under %q but the collector emits %.60s", r.Name, spec.WrapKey, trimmed)
		}
		checked[r.Name] = true
	}
	// The two partition documents are among the payloads judged.
	require.True(t, checked["rbd_namespaces"], "the collect emitted no rbd_namespaces document")
	require.True(t, checked["fs_subvolume_groups"], "the collect emitted no fs_subvolume_groups document")
}
