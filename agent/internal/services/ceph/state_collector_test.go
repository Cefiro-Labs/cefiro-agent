package ceph

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestComputeDigest verifies the digest computation works correctly
func TestComputeDigest(t *testing.T) {
	// The same payload should produce the same digest
	payload1 := []byte(`{"test": "value"}`)
	payload2 := []byte(`{"test": "value"}`)

	digest1 := computeDigest(payload1)
	digest2 := computeDigest(payload2)

	assert.Equal(t, digest1, digest2, "same payload should produce same digest")
	assert.NotEmpty(t, digest1, "digest should not be empty")

	// A different payload should produce a different digest
	payload3 := []byte(`{"test": "different"}`)
	digest3 := computeDigest(payload3)

	assert.NotEqual(t, digest1, digest3, "different payload should produce different digest")

	// An empty payload should produce an empty digest
	emptyDigest := computeDigest([]byte{})
	assert.Empty(t, emptyDigest, "empty payload should produce empty digest")
}

// Run the production collection and emission path. Do not reproduce its digest
// algorithm in the test: doing that once preserved a deleted DELETED branch.
func TestCephAutoCollector_ProductionChangeLifecycle(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	client := newMockCephClient(info).withDefaultCollectResponses()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := mgrWithConnInfoDeps(deps, info)
	collector := collectorFor(manager, logger, time.Second)
	defer collector.CloseConnections(context.Background())
	auto := NewCephAutoCollector(manager, collector, logger, time.Minute, 100)
	collect := func(full bool) []CephResourceChange {
		t.Helper()
		if full {
			auto.ForceFullRescan()
		}
		auto.collectNamespace(context.Background(), info.Namespace)
		var osds []CephResourceChange
		for {
			select {
			case change := <-auto.Changes():
				require.NotEqual(t, "DELETED", change.ChangeType, "missing collection payload is not proof of deletion")
				if change.Resource == "osd_dump" {
					osds = append(osds, change)
				}
			default:
				return osds
			}
		}
	}
	client.monByPrefix["osd dump"] = []byte(`{"osds":[{"osd":0,"up":1}]}`)
	added := collect(false)
	require.Len(t, added, 1)
	require.Equal(t, "UPDATED", added[0].ChangeType, "a first sighting is an update too")
	require.JSONEq(t, string(client.monByPrefix["osd dump"]), string(added[0].Payload))
	require.Empty(t, collect(false), "unchanged payload is suppressed between full scans")
	client.monByPrefix["osd dump"] = []byte(`{"osds":[{"osd":0,"up":0}]}`)
	updated := collect(false)
	require.Len(t, updated, 1)
	require.Equal(t, "UPDATED", updated[0].ChangeType)
	require.JSONEq(t, string(client.monByPrefix["osd dump"]), string(updated[0].Payload))
	refresh := collect(true)
	require.Len(t, refresh, 1)
	require.Equal(t, "UPDATED", refresh[0].ChangeType)
	require.Equal(t, "full_ceph_refresh", refresh[0].ScanType)
	client.monByPrefix["osd dump"] = nil
	require.Empty(t, collect(false), "missing payload must not synthesize deletion")
}

func TestReportedLeaderMatchesTheObservedMonMapAndQuorum(t *testing.T) {
	original := json.RawMessage(`{"fsid":"cluster","epoch":7,"mons":[{"rank":0,"name":"a"},{"rank":1,"name":"b"}],"quorum":[0,1]}`)
	for _, tc := range []struct {
		fsid         string
		epoch        int
		quorum       []int
		leader, want string
	}{
		{"cluster", 7, []int{1, 0}, "b", "b"},
		{"other", 7, []int{0, 1}, "b", ""},
		{"cluster", 8, []int{0, 1}, "b", ""},
		{"cluster", 7, []int{0}, "a", ""},
		{"cluster", 7, []int{0, 1}, "unlisted", ""},
		{"cluster", 7, []int{0, 1}, "", ""},
	} {
		response, err := json.Marshal(map[string]any{"quorum_leader_name": tc.leader, "quorum": tc.quorum, "monmap": map[string]any{"fsid": tc.fsid, "epoch": tc.epoch}})
		require.NoError(t, err)
		var observation map[string]any
		require.NoError(t, json.Unmarshal(withQuorumLeader(original, func() ([]byte, error) { return response, nil }), &observation))
		dump, err := agentwire.ReadMonDump(observation)
		require.NoError(t, err)
		require.Equal(t, tc.want, dump.Leader)
	}
}

func TestQuorumLeaderRequiresEveryVotingRank(t *testing.T) {
	for _, tc := range []struct {
		name, dumpQuorum, statusQuorum string
		wantRead, wantLeader           bool
	}{
		{"rank zero elects the leader", "[0,1]", "[1,0]", true, true},
		{"null in the mon dump", "[null,1]", "[0,1]", false, false},
		{"null in the quorum status", "[0,1]", "[null,1]", true, false},
		{"null in both", "[null,1]", "[null,1]", false, false},
		{"duplicated vote", "[0,0]", "[0,0]", false, false},
		{"negative vote", "[0,-1]", "[-1,0]", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dump := json.RawMessage(`{"fsid":"cluster","epoch":7,"mons":[{"rank":0,"name":"a"},{"rank":1,"name":"b"}],"quorum":` + tc.dumpQuorum + `}`)
			status := []byte(`{"monmap":{"fsid":"cluster","epoch":7},"quorum_leader_name":"a","quorum":` + tc.statusQuorum + `}`)
			read := false
			combined := withQuorumLeader(dump, func() ([]byte, error) { read = true; return status, nil })
			require.Equal(t, tc.wantRead, read)
			if !tc.wantLeader {
				require.Equal(t, dump, combined)
				return
			}
			var observation map[string]any
			require.NoError(t, json.Unmarshal(combined, &observation))
			parsed, err := agentwire.ReadMonDump(observation)
			require.NoError(t, err)
			require.Equal(t, "a", parsed.Leader)
		})
	}
}
