package ceph

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// Criterion 26 (agent side): rbd_snap_rm and rbd_trash_purge take an optional
// namespace, validated like any Ceph name, and pass it to the client; absent
// or empty is the default namespace.
func TestRBDSnapRmAndTrashPurgeTakeAnOptionalNamespace(t *testing.T) {
	snapRm, trashPurge := adminOps["rbd_snap_rm"], adminOps["rbd_trash_purge"]
	snapArgs := map[string]string{"pool": "rbd", "name": "csi-snap-a", "kind": "clone", "source": "csi-vol-b"}

	for _, namespace := range []string{"a/b", "a b", "../x"} {
		_, err := snapRm.build(withArg(snapArgs, "namespace", namespace))
		require.ErrorContains(t, err, "namespace", namespace)
		_, err = trashPurge.build(map[string]string{"pool": "rbd", "namespace": namespace})
		require.ErrorContains(t, err, "namespace", namespace)
	}

	mock := newMockCephClient(readyConnInfo("ns"))
	for _, tc := range []struct {
		args      map[string]string
		namespace string
	}{
		{snapArgs, ""},
		{withArg(snapArgs, "namespace", ""), ""},
		{withArg(snapArgs, "namespace", " team-a "), "team-a"},
	} {
		cmd, err := snapRm.build(tc.args)
		require.NoError(t, err)
		_, err = snapRm.exec(context.Background(), mock, cmd)
		require.NoError(t, err)
		require.Equal(t, tc.namespace, mock.snapRmNamespaces[len(mock.snapRmNamespaces)-1])
	}

	for _, tc := range []struct{ namespace, want string }{{"", "rbd/"}, {"team-a", "rbd/team-a"}} {
		cmd, err := trashPurge.build(map[string]string{"pool": "rbd", "namespace": tc.namespace})
		require.NoError(t, err)
		_, err = trashPurge.exec(context.Background(), mock, cmd)
		require.NoError(t, err)
		require.Equal(t, tc.want, mock.trashCallArgs[len(mock.trashCallArgs)-1])
	}
}

func withArg(args map[string]string, key, value string) map[string]string {
	out := map[string]string{}
	for k, v := range args {
		out[k] = v
	}
	out[key] = value
	return out
}
