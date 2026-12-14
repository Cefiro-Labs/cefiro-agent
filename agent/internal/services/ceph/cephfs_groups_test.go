package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// groupRoutedClient answers CephFS group-scoped reads per subvolume group
// ("prefix|group"), falling back to the embedded mock.
type groupRoutedClient struct {
	*mockCephClient
	byGroup    map[string][]byte
	errByGroup map[string]error
}

func (c *groupRoutedClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	if json.Unmarshal(args, &req) == nil {
		if group, ok := req["group_name"].(string); ok {
			key := req["prefix"].(string) + "|" + group
			if err, ok := c.errByGroup[key]; ok {
				c.record("mon", req)
				return nil, "", err
			}
			if out, ok := c.byGroup[key]; ok {
				c.record("mon", req)
				return out, "", nil
			}
		}
	}
	return c.mockCephClient.MonCommand(ctx, args)
}

func groupedCephFS() *groupRoutedClient {
	mock := safeCluster().withDefaultCollectResponses()
	mock.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
	mock.monByPrefix["fs subvolumegroup ls"] = []byte(`[{"name":"_nogroup"},{"name":"tenant-a"},{"name":"csi"}]`)
	return &groupRoutedClient{
		mockCephClient: mock,
		byGroup: map[string][]byte{
			"fs subvolume ls|tenant-a":          []byte(`[{"name":"csi-vol-a"}]`),
			"fs subvolume ls|csi":               []byte(`[{"name":"csi-vol-b"}]`),
			"fs subvolume snapshot ls|tenant-a": []byte(`[{"name":"csi-snap-1"}]`),
			"fs subvolume snapshot ls|csi":      []byte(`[{"name":"csi-snap-2"}]`),
		},
		errByGroup: map[string]error{},
	}
}

func sentGroups(mock *mockCephClient, prefix string) []string {
	var groups []string
	for _, cmd := range mock.sentCommands() {
		if cmd["prefix"] == prefix {
			group, _ := cmd["group_name"].(string)
			groups = append(groups, group)
		}
	}
	return groups
}

// The CephFS inventory walks the subvolume groups the filesystem has, not a
// hard-coded "csi"; Ceph's internal "_" directories are left out.
func TestCephFSInventoryWalksDiscoveredGroups(t *testing.T) {
	client := groupedCephFS()
	raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`))
	rows := decodeInventoryRows(t, raw)
	require.Len(t, rows, 2)
	require.Equal(t, "csi-vol-a", rows[0]["subvolume"])
	require.Equal(t, "csi-vol-b", rows[1]["subvolume"])
	require.Equal(t, []string{"tenant-a", "csi"}, sentGroups(client.mockCephClient, "fs subvolume ls"))
}

// A group that cannot be read is an incomplete inventory, never an empty one:
// ENOENT for a listed group, a failed or malformed group listing all keep the
// last published list. A filesystem with no groups is a complete empty read.
// ENOENT for the group listing itself is a removed filesystem (criterion 27,
// TestWalkGoesOnWithoutAFilesystemRemovedAfterTheListing).
func TestCephFSUnreadableGroupIsNotAuthoritativeAbsence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*groupRoutedClient)
	}{
		{"subvolume ls ENOENT for a listed group", func(c *groupRoutedClient) { c.errByGroup["fs subvolume ls|csi"] = errENOENT }},
		{"subvolume ls fails", func(c *groupRoutedClient) { c.errByGroup["fs subvolume ls|tenant-a"] = errors.New("EIO") }},
		{"group listing fails", func(c *groupRoutedClient) { c.monErrByPrefix["fs subvolumegroup ls"] = errors.New("EIO") }},
		{"group listing malformed", func(c *groupRoutedClient) { c.monByPrefix["fs subvolumegroup ls"] = []byte(`[{"name":""}]`) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := groupedCephFS()
			tc.prepare(client)
			require.Nil(t, snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`)))
		})
	}
	client := groupedCephFS()
	client.monByPrefix["fs subvolumegroup ls"] = []byte(`[]`)
	require.JSONEq(t, `{"snapshots":[]}`, string(snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`))))
}

func cephfsRmArgs(subvolume, name string) map[string]string {
	return map[string]string{"filesystem": "myfs", "subvolume": subvolume, "name": name}
}

func cephfsRmManager(client *groupRoutedClient) *CephConnManager {
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	return mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph"))
}

// cephfs_snap_rm removes the snapshot in the group that holds it. A snapshot
// in no group was already removed (success, nothing sent); one in several
// groups, or a group that cannot be read, refuses the removal as not started.
func TestCephFSSnapshotRemovalResolvesTheGroup(t *testing.T) {
	run := func(client *groupRoutedClient, subvolume, name string) (string, error) {
		out, _, err := adminFor(cephfsRmManager(client)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "cephfs_snap_rm", cephfsRmArgs(subvolume, name), testFSID)
		return out, err
	}

	client := groupedCephFS()
	client.errByGroup["fs subvolume snapshot ls|csi"] = errENOENT // csi-vol-a is not in csi
	_, err := run(client, "csi-vol-a", "csi-snap-1")
	require.NoError(t, err)
	require.Equal(t, []string{"tenant-a"}, sentGroups(client.mockCephClient, "fs subvolume snapshot rm"))
	require.NotContains(t, sentGroups(client.mockCephClient, "fs subvolume snapshot ls"), "_nogroup")

	client = groupedCephFS()
	out, err := run(client, "csi-vol-a", "csi-snap-9")
	require.NoError(t, err)
	require.JSONEq(t, `{"removed":"csi-snap-9","already_absent":true}`, out)
	require.Empty(t, sentGroups(client.mockCephClient, "fs subvolume snapshot rm"))

	for name, prepare := range map[string]func(*groupRoutedClient){
		"one matching group and one unknown row": func(c *groupRoutedClient) {
			c.byGroup["fs subvolume snapshot ls|csi"] = []byte(`[null]`)
		},
		"in several groups": func(c *groupRoutedClient) {
			c.byGroup["fs subvolume snapshot ls|csi"] = []byte(`[{"name":"csi-snap-1"}]`)
		},
		"groups unreadable":    func(c *groupRoutedClient) { c.monErrByPrefix["fs subvolumegroup ls"] = errors.New("EACCES") },
		"snapshots unreadable": func(c *groupRoutedClient) { c.errByGroup["fs subvolume snapshot ls|csi"] = errors.New("EIO") },
	} {
		t.Run(name, func(t *testing.T) {
			client := groupedCephFS()
			prepare(client)
			_, err := run(client, "csi-vol-a", "csi-snap-1")
			requireNotStarted(t, err)
			require.Empty(t, sentGroups(client.mockCephClient, "fs subvolume snapshot rm"))
		})
	}
}
