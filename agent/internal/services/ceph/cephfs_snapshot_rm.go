// CephFS CSI-snapshot removal. The API names the filesystem, subvolume and
// snapshot from the inventory row, not the subvolume group: Ceph-CSI's group is
// configurable, so the agent finds it on the cluster immediately before the
// removal. `fs subvolume snapshot rm --force` against the wrong group would
// answer success without removing anything.

package ceph

import (
	"context"
	"fmt"
	"slices"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// removeCephFSSnapshot resolves the subvolume group holding the snapshot and
// removes it there. Every failure before the removal is a not-started refusal.
// A snapshot found in no group was already removed: the call succeeds without
// a mutation, as the forced removal it replaces did.
func removeCephFSSnapshot(ctx context.Context, client CephAdminClient, cmd map[string]any) (string, error) {
	volume, _ := cmd["vol_name"].(string)
	subvolume, _ := cmd["sub_name"].(string)
	name, _ := cmd["snap_name"].(string)
	group, err := subvolumeGroupOfSnapshot(ctx, client, volume, subvolume, name)
	if err != nil {
		return "", err
	}
	if group == "" {
		return fmt.Sprintf(`{"removed":%q,"already_absent":true}`, name), nil
	}
	cmd["group_name"] = group
	out, status, err := cephCommand(ctx, client, cmd)
	if err != nil {
		if status != "" {
			return string(out), fmt.Errorf("%w (%s)", err, status)
		}
		return string(out), err
	}
	return string(out), nil
}

// subvolumeGroupOfSnapshot returns the one subvolume group whose subvolume
// holds the snapshot, or "" when none does. ENOENT means the subvolume is not
// in that group; any other failure, or the snapshot in several groups, cannot
// be decided and refuses the removal.
func subvolumeGroupOfSnapshot(ctx context.Context, client CephReader, volume, subvolume, name string) (string, error) {
	groups, err := listSubvolumeGroups(ctx, client, volume)
	if err != nil {
		return "", cephcontract.NotStarted("refusing cephfs_snap_rm: could not list the subvolume groups of %s (%v); nothing was executed", volume, err)
	}
	var found []string
	for _, group := range groups {
		snapshots, err := listCephFSSnapshots(ctx, client, volume, subvolume, group)
		if cephcontract.IsNotFound(err) {
			continue
		}
		if err != nil {
			return "", cephcontract.NotStarted("refusing cephfs_snap_rm: could not read the snapshots of %s in subvolume group %s (%v); nothing was executed", subvolume, group, err)
		}
		if slices.ContainsFunc(snapshots, func(s cephfsSnapshotName) bool {
			return s.Name == name
		}) {
			found = append(found, group)
		}
	}
	if len(found) > 1 {
		return "", cephcontract.NotStarted("refusing cephfs_snap_rm: %s/%s exists in several subvolume groups (%v); nothing was executed", subvolume, name, found)
	}
	if len(found) == 0 {
		return "", nil
	}
	return found[0], nil
}
