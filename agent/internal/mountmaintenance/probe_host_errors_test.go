package mountmaintenance

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func hostFile(t *testing.T, root, name, value string) {
	t.Helper()
	path := filepath.Join(root, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path, []byte(value), 0600))
}

func TestHostIdentityRejectsIncompleteAndIncompatibleEvidence(t *testing.T) {
	for _, mode := range []string{"boot", "empty boot", "kernel", "fips unreadable", "fips invalid", "old kernel", "fips old kernel", "valid fips"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			hostFile(t, root, "sys/kernel/random/boot_id", "boot")
			hostFile(t, root, "sys/kernel/osrelease", "7.2.0")
			hostFile(t, root, "sys/crypto/fips_enabled", "1")
			switch mode {
			case "boot":
				require.NoError(t, os.Remove(filepath.Join(root, "sys/kernel/random/boot_id")))
			case "empty boot":
				hostFile(t, root, "sys/kernel/random/boot_id", "")
			case "kernel":
				require.NoError(t, os.Remove(filepath.Join(root, "sys/kernel/osrelease")))
			case "fips unreadable":
				require.NoError(t, os.Remove(filepath.Join(root, "sys/crypto/fips_enabled")))
				require.NoError(t, os.Mkdir(filepath.Join(root, "sys/crypto/fips_enabled"), 0700))
			case "fips invalid":
				hostFile(t, root, "sys/crypto/fips_enabled", "unknown")
			case "old kernel":
				hostFile(t, root, "sys/kernel/osrelease", "6.9.0")
			case "fips old kernel":
				hostFile(t, root, "sys/kernel/osrelease", "7.1.0")
			}
			p := &MountProbe{}
			err := inspectHostIdentity(p, root)
			if mode == "valid fips" {
				require.NoError(t, err)
				require.True(t, p.FIPS)
				require.Equal(t, "boot", p.BootID)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestDeviceInspectionRequiresCredentialEvidenceAndCountsOnlyActiveNBD(t *testing.T) {
	root := t.TempDir()
	p := &MountProbe{}
	require.ErrorContains(t, inspectNBDDevices(p, root), "block device inventory")
	for name, value := range map[string]string{"class/block/sda/pid": "99", "class/block/nbd0/pid": "0", "class/block/nbd1/pid": "42", "class/block/nbd2/pid": ""} {
		hostFile(t, root, name, value)
	}
	require.NoError(t, os.MkdirAll(filepath.Join(root, "class/block/nbd3"), 0700))
	require.NoError(t, inspectNBDDevices(p, root))
	require.Equal(t, 1, p.NBDDevices)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "class/block/nbd4/pid"), 0700))
	require.ErrorContains(t, inspectNBDDevices(&MountProbe{}, root), "NBD device inventory")

	hostFile(t, root, "bus/rbd/devices/0/config_info", "monitor name=client.csi-rbd-node.2,secret=private-key pool image")
	p = &MountProbe{}
	require.NoError(t, inspectKernelDevices(p, root, filepath.Join(root, "debug")))
	require.Equal(t, 1, p.RBDDevices)
	require.Equal(t, []string{"csi-rbd-node.2"}, p.CredentialUsers)
	for _, content := range []string{"", "monitor secret=private-key", strings.Repeat("x", 4097)} {
		hostFile(t, root, "bus/rbd/devices/0/config_info", content)
		err := inspectKernelDevices(&MountProbe{}, root, filepath.Join(root, "debug"))
		require.ErrorContains(t, err, "RBD credential identity unavailable")
		require.NotContains(t, err.Error(), "private-key")
	}
	require.NoError(t, os.Remove(filepath.Join(root, "bus/rbd/devices/0/config_info")))
	require.ErrorContains(t, inspectKernelDevices(&MountProbe{}, root, filepath.Join(root, "debug")), "RBD credential identity unavailable")
}

func TestMountInventoryBoundsAndMissingCredentialsFailClosed(t *testing.T) {
	for _, line := range []string{"1 0 - ceph", "1 0 - ceph source rw", strings.Repeat("x", 1<<20), strings.Repeat("1 0 - ext4 /dev/sda rw\n", (16<<20)/22+1)} {
		_, err := countCephMounts(strings.NewReader(line), &MountProbe{})
		require.Error(t, err)
	}
	root := t.TempDir()
	hostFile(t, root, "oversize", strings.Repeat("x", 4097))
	_, err := readSmall(filepath.Join(root, "oversize"))
	require.ErrorContains(t, err, "bounded host read failed")
}

// A host process can exit between listing /proc and reading it: the kernel then
// answers ESRCH (task reaped) or EINVAL (zombie without a mount namespace)
// instead of ENOENT. Such a process holds no mounts and is skipped; a denied
// read (EACCES) still fails closed.
func TestProcessInspectionToleratesProcessesExitingMidRead(t *testing.T) {
	root := t.TempDir()
	for _, id := range []string{"1", "2", "3", "4", "5"} {
		hostFile(t, root, id+"/comm", "app")
		hostFile(t, root, id+"/mountinfo", "1 0 0:1 / /mnt rw - ceph mon:/ rw,name=csi-cephfs-node.2\n")
		require.NoError(t, os.MkdirAll(filepath.Join(root, id, "ns"), 0700))
		require.NoError(t, os.Symlink("mnt:["+id+"]", filepath.Join(root, id, "ns/mnt")))
	}
	failures := map[string]error{
		filepath.Join(root, "2/comm"):      syscall.ESRCH,
		filepath.Join(root, "3/ns/mnt"):    syscall.ESRCH,
		filepath.Join(root, "4/mountinfo"): syscall.EINVAL,
		filepath.Join(root, "5/mountinfo"): syscall.ESRCH,
	}
	openFile, readLink := hostOpen, hostReadlink
	t.Cleanup(func() { hostOpen, hostReadlink = openFile, readLink })
	hostOpen = func(name string) (*os.File, error) {
		if err := failures[name]; err != nil {
			return nil, &os.PathError{Op: "open", Path: name, Err: err}
		}
		return openFile(name)
	}
	hostReadlink = func(name string) (string, error) {
		if err := failures[name]; err != nil {
			return "", &os.PathError{Op: "readlink", Path: name, Err: err}
		}
		return readLink(name)
	}
	p := &MountProbe{CredentialUsers: []string{}}
	require.NoError(t, inspectProcesses(p, root))
	require.Equal(t, 1, p.Mounts)
	require.Equal(t, []string{"csi-cephfs-node.2"}, p.CredentialUsers)

	failures[filepath.Join(root, "1/mountinfo")] = syscall.EACCES
	require.ErrorContains(t, inspectProcesses(&MountProbe{}, root), "mount inventory unavailable")
	delete(failures, filepath.Join(root, "1/mountinfo"))
	failures[filepath.Join(root, "1/ns/mnt")] = syscall.EACCES
	require.ErrorContains(t, inspectProcesses(&MountProbe{}, root), "mount namespace unavailable")
	delete(failures, filepath.Join(root, "1/ns/mnt"))
	// Without CAP_SYS_PTRACE the kernel answers another process's ns/mnt
	// with an empty link and no error (lab, 2026-11-03): that fails closed
	// too instead of folding every such process into one namespace.
	emptyLink := filepath.Join(root, "1/ns/mnt")
	hostReadlink = func(name string) (string, error) {
		if name == emptyLink {
			return "", nil
		}
		return readLink(name)
	}
	require.ErrorContains(t, inspectProcesses(&MountProbe{}, root), "mount namespace unavailable")
	hostReadlink = func(name string) (string, error) {
		if err := failures[name]; err != nil {
			return "", &os.PathError{Op: "readlink", Path: name, Err: err}
		}
		return readLink(name)
	}
	failures[filepath.Join(root, "1/comm")] = syscall.EACCES
	require.ErrorContains(t, inspectProcesses(&MountProbe{}, root), "process identity unavailable")

	// The mount namespaces are deduplicated (two processes in one namespace
	// count their mounts once) and a process that left /proc entirely is skipped.
	t.Run("deduplicates namespaces", func(t *testing.T) {
		root := t.TempDir()
		require.ErrorContains(t, inspectProcesses(&MountProbe{}, filepath.Join(root, "missing")), "process inventory unavailable")
		require.ErrorContains(t, inspectProcesses(&MountProbe{}, root), "no host mount namespaces")
		for _, id := range []string{"1", "2"} {
			hostFile(t, root, id+"/comm", "ceph-fuse")
			hostFile(t, root, id+"/mountinfo", "1 0 0:1 / / rw - fuse.ceph ceph-fuse rw\n")
			require.NoError(t, os.MkdirAll(filepath.Join(root, id, "ns"), 0700))
			require.NoError(t, os.Symlink("mnt:[123]", filepath.Join(root, id, "ns/mnt")))
		}
		require.NoError(t, os.Mkdir(filepath.Join(root, "3"), 0700))
		hostFile(t, root, "4/comm", "kworker")
		p := &MountProbe{}
		require.NoError(t, inspectProcesses(p, root))
		require.Equal(t, 1, p.Mounts)
		require.Equal(t, 2, p.FuseClients)
		require.NoError(t, os.Remove(filepath.Join(root, "1/mountinfo")))
		require.NoError(t, inspectProcess(&MountProbe{}, filepath.Join(root, "1"), map[string]bool{}))
		hostFile(t, root, "1/mountinfo", "broken")
		require.ErrorContains(t, inspectProcess(&MountProbe{}, filepath.Join(root, "1"), map[string]bool{}), "invalid mount inventory")
		require.NoError(t, os.Remove(filepath.Join(root, "1/ns/mnt")))
		hostFile(t, root, "1/ns/mnt", "not a symlink")
		require.ErrorContains(t, inspectProcess(&MountProbe{}, filepath.Join(root, "1"), map[string]bool{}), "mount namespace unavailable")
		require.NoError(t, os.Remove(filepath.Join(root, "1/comm")))
		require.NoError(t, os.Mkdir(filepath.Join(root, "1/comm"), 0700))
		require.ErrorContains(t, inspectProcess(&MountProbe{}, filepath.Join(root, "1"), map[string]bool{}), "process identity unavailable")
	})
}
