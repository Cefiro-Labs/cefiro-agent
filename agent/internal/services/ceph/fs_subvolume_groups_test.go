package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// walkGroups runs a whole walk in one round and returns the
// ceph_fs_subvolume_groups blob it produced, or nil when it did not complete.
var walkStart = time.Unix(1700000000, 0)

const walkStamp = `"collected_at":"2023-11-14T22:13:20Z"`

func walkGroups(t *testing.T, client CephReader) json.RawMessage {
	t.Helper()
	c := snapTestCollector()
	w := c.startSnapshotWalk(context.Background(), client, json.RawMessage(`[]`), 0, walkStart)
	require.NotNil(t, w)
	if complete, _ := c.advanceSnapshotWalk(context.Background(), client, w); !complete {
		return nil
	}
	return w.groupsPayload()
}

func infoClient() *groupRoutedClient {
	c := groupedCephFS()
	c.byGroup["fs subvolumegroup info|tenant-a"] = []byte(`{"bytes_pcent":"12.50","bytes_quota":1000,"bytes_used":125,"data_pool":"myfs-replicated","mode":16877}`)
	c.byGroup["fs subvolumegroup info|csi"] = []byte(`{"bytes_pcent":"undefined","bytes_quota":"infinite","bytes_used":42,"data_pool":"myfs-data"}`)
	c.byGroup["fs subvolume ls|csi"] = []byte(`[{"name":"csi-vol-b"},{"name":"manual-1"}]`)
	return c
}

// Criterion 25: one entry per group, from `fs subvolumegroup info` and `fs
// subvolume ls --group_name`, through the mon; an infinite quota and an
// undefined percentage are null, and the `_` groups are never reported.
func TestFSSubvolumeGroupsAreReportedPerGroupWithUsageAndSubvolumeCount(t *testing.T) {
	client := infoClient()

	raw := walkGroups(t, client)

	require.JSONEq(t, `{"collected_at":"2023-11-14T22:13:20Z","filesystems":[{"filesystem":"myfs","listing_complete":true,"groups":[
	  {"group":"tenant-a","bytes_used":125,"bytes_quota":1000,"bytes_pcent":12.5,"data_pool":"myfs-replicated","subvolumes":1,"complete":true},
	  {"group":"csi","bytes_used":42,"bytes_quota":null,"bytes_pcent":null,"data_pool":"myfs-data","subvolumes":2,"complete":true}]}]}`, string(raw))
	require.Equal(t, []string{"tenant-a", "csi"}, sentGroups(client.mockCephClient, "fs subvolumegroup info"))
	for _, via := range client.sentCommandsVia() {
		require.Equal(t, "mon", via, "every command goes through the mon")
	}
}

// A group whose info cannot be read is complete=false with no counts, is
// counted under the collection failure counter, and does not hold the walk:
// the snapshots of its subvolumes are still read.
func TestFSSubvolumeGroupWithUnreadableInfoIsIncompleteAndCounted(t *testing.T) {
	counter := metrics.DropCounter(metrics.DropCeph, "fs_subvolume_groups_incomplete")
	before := testutil.ToFloat64(counter)
	client := infoClient()
	client.errByGroup["fs subvolumegroup info|tenant-a"] = errors.New("EPERM")
	client.byGroup["fs subvolumegroup info|csi"] = []byte(`{"bytes_quota":"infinite"}`)

	raw := walkGroups(t, client)

	require.JSONEq(t, `{"collected_at":"2023-11-14T22:13:20Z","filesystems":[{"filesystem":"myfs","listing_complete":true,"groups":[
	  {"group":"tenant-a","complete":false},{"group":"csi","complete":false}]}]}`, string(raw))
	require.Equal(t, before+2, testutil.ToFloat64(counter))
	rows := decodeInventoryRows(t, snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`)))
	require.Len(t, rows, 2, "the inventory is read whatever the group info says")
}

// A group whose subvolume listing fails holds the walk back, but the document is still published
// for the walk: that group is complete=false with no count (never zero, never the last walk's),
// and the group that was read keeps its numbers (criterion 25).
func TestFSSubvolumeGroupWhoseListingFailsIsPublishedIncomplete(t *testing.T) {
	client := infoClient()
	client.errByGroup["fs subvolume ls|csi"] = errors.New("EAGAIN")
	c := snapTestCollector()
	w := c.startSnapshotWalk(context.Background(), client, json.RawMessage(`[]`), 0, walkStart)
	require.NotNil(t, w)
	complete, _ := c.advanceSnapshotWalk(context.Background(), client, w)
	require.False(t, complete)

	require.JSONEq(t, `{`+walkStamp+`,"filesystems":[{"filesystem":"myfs","listing_complete":true,"groups":[
	  {"group":"tenant-a","bytes_used":125,"bytes_quota":1000,"bytes_pcent":12.5,"data_pool":"myfs-replicated","subvolumes":1,"complete":true},
	  {"group":"csi","complete":false}]}]}`, string(w.groupsPayload()))
}

// A filesystem whose group listing failed is listing_complete=false with no groups.
func TestFSSubvolumeGroupsOfAFilesystemWhoseListingFailedAreNotAnEmptyListing(t *testing.T) {
	c := snapTestCollector()
	w := &snapshotWalk{started: walkStart, filesystems: []*cephfsPass{{fs: "myfs"}}}
	require.JSONEq(t, `{`+walkStamp+`,"filesystems":[{"filesystem":"myfs","listing_complete":false,"groups":[]}]}`, string(w.groupsPayload()))
	_ = c
}

// A collect reports the document of the last complete walk with its snapshot.
func TestCollectReportsTheLastCompleteWalksSubvolumeGroups(t *testing.T) {
	c := snapTestCollector()
	require.Nil(t, c.reportedSubvolumeGroups("ns"), "none before a walk completes")
	c.inventories["ns"] = &snapshotInventoryState{groups: json.RawMessage(`{"filesystems":[]}`)}
	require.JSONEq(t, `{"filesystems":[]}`, string(c.reportedSubvolumeGroups("ns")))
}

func TestParseGroupInfo(t *testing.T) {
	info, err := parseGroupInfo([]byte(`{"bytes_used":"7","bytes_quota":"infinite","bytes_pcent":3.5,"data_pool":"p"}`))
	require.NoError(t, err)
	require.Equal(t, uint64(7), info.bytesUsed)
	require.Nil(t, info.bytesQuota)
	require.InDelta(t, 3.5, *info.bytesPcent, 0)
	_, err = parseGroupInfo([]byte(`{"data_pool":"p"}`))
	require.ErrorIs(t, err, errMgrDecode, "a reply without bytes_used is never a group of zero bytes")
	_, err = parseGroupInfo([]byte(`[]`))
	require.ErrorIs(t, err, errMgrDecode)
}

func TestGroupInfoNullAndNonFiniteValuesAreNotObserved(t *testing.T) {
	_, err := parseGroupInfo([]byte(`{"bytes_used":null,"data_pool":"p"}`))
	require.ErrorIs(t, err, errMgrDecode, "a null bytes_used is never a group of zero bytes")
	info, err := parseGroupInfo([]byte(`{"bytes_used":1,"bytes_quota":null,"bytes_pcent":"NaN"}`))
	require.NoError(t, err)
	require.Nil(t, info.bytesQuota)
	require.Nil(t, info.bytesPcent)
	_, ok := jsonFloat([]byte(`"Inf"`))
	require.False(t, ok)
	_, ok = jsonFloat([]byte(` null `))
	require.False(t, ok)
	_, ok = jsonUint([]byte(`null`))
	require.False(t, ok)
}
