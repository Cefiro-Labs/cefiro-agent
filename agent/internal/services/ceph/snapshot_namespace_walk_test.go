package ceph

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func nsSnap(name string) RBDSnapEntry {
	return RBDSnapEntry{Name: name, SourceImage: "csi-vol-src", SourceVolume: "csi-vol-src", Kind: "clone"}
}

// Criterion 24: the walk's RBD units are (pool, namespace). Every namespace is
// listed in its own namespace and each entry carries it; the default namespace
// reads as "".
func TestSnapshotWalkReadsEveryRBDNamespaceOfAPool(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.rbdNamespacesByPool = map[string][]string{"rbd": {"", "team-a", "team-b"}}
	client.rbdSnapsByNamespace = map[string][]RBDSnapEntry{
		"rbd/":       {nsSnap("csi-snap-0001")},
		"rbd/team-a": {nsSnap("csi-snap-0001"), nsSnap("csi-snap-0002")},
		"rbd/team-b": {},
	}

	raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool))

	var doc struct {
		Snapshots []map[string]any `json:"snapshots"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	var got []string
	for _, s := range doc.Snapshots {
		ns, present := s["namespace"]
		require.True(t, present, "every RBD entry carries its namespace: %v", s)
		got = append(got, s["pool"].(string)+"/"+ns.(string)+"/"+s["ceph_name"].(string))
	}
	require.Equal(t, []string{"rbd//csi-snap-0001", "rbd/team-a/csi-snap-0001", "rbd/team-a/csi-snap-0002"}, got)
}

// A namespace whose listing fails keeps the walk from publishing: a partial
// inventory would retract the snapshots of the namespace it never read. A
// namespace removed since the namespace listing is simply empty.
func TestSnapshotWalkNamespaceListingFailureIsNotPublishedButENOENTIsEmpty(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.rbdNamespacesByPool = map[string][]string{"rbd": {"", "team-a", "gone"}}
	client.rbdSnapsByNamespace = map[string][]RBDSnapEntry{"rbd/": {nsSnap("csi-snap-0001")}}
	client.rbdSnapsNamespaceErr = map[string]error{"rbd/gone": errENOENT, "rbd/team-a": context.DeadlineExceeded}
	require.Nil(t, snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool)))

	delete(client.rbdSnapsNamespaceErr, "rbd/team-a")
	client.rbdSnapsByNamespace["rbd/team-a"] = nil
	raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool))
	require.NotNil(t, raw)
	require.Contains(t, string(raw), `"csi-snap-0001"`)
}

// A pool deleted after the walk listed it answers ENOENT to its namespace
// listing: no units, no rows, and the walk completes.
func TestSnapshotWalkPoolDeletedBeforeItsNamespacesAreListed(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.rbdNamespacesErr = map[string]error{"rbd": errENOENT}

	raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool))

	require.JSONEq(t, `{"snapshots":[]}`, string(raw))
}
