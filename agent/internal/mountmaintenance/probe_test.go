package mountmaintenance

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestDetachedKernelClientPreventsEmptyMountEvidence(t *testing.T) {
	root := t.TempDir()
	proc, sys, debug := filepath.Join(root, "proc"), filepath.Join(root, "sys"), filepath.Join(root, "debug")
	for name, content := range map[string]string{"proc/sys/kernel/random/boot_id": "boot", "proc/sys/kernel/osrelease": "7.0.1", "proc/1/comm": "init", "proc/1/mountinfo": "1 0 0:1 / / rw - ext4 /dev/sda rw\n"} {
		path := filepath.Join(root, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
		require.NoError(t, os.WriteFile(path, []byte(content), 0600))
	}
	for _, dir := range []string{"proc/1/ns", "sys/class/block", "debug/ceph/fsid.client123"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0700))
	}
	require.NoError(t, os.Symlink("mnt:[123]", filepath.Join(proc, "1/ns/mnt")))
	p := MountProbe{Protocol: 1, Nonce: "nonce"}
	require.NoError(t, inspectHost(&p, proc, sys, debug))
	require.Equal(t, 0, p.Mounts)
	require.Equal(t, 1, p.KernelClients)
	p.Mounts = 1
	p.CredentialUsers = []string{"csi-cephfs-node.2"}
	require.False(t, probeUsesCurrentCredentials(p, 2), "a visible mount cannot identify a separate unobserved kernel client")
	options := filepath.Join(debug, "ceph/fsid.client123/client_options")
	require.NoError(t, os.WriteFile(options, []byte("name=csi-rbd-node.2,key=never-expose"), 0600))
	p = MountProbe{Protocol: 1}
	require.NoError(t, inspectHost(&p, proc, sys, debug))
	require.True(t, probeUsesCurrentCredentials(p, 2))
	require.NoError(t, os.Remove(options))
	require.False(t, probeEmpty(p))
	require.NoError(t, os.Remove(filepath.Join(debug, "ceph/fsid.client123")))
	p = MountProbe{Protocol: 1}
	require.NoError(t, inspectHost(&p, proc, sys, debug))
	require.True(t, probeEmpty(p))
	require.NoError(t, os.WriteFile(filepath.Join(proc, "1/mountinfo"), []byte("invalid secret=never-forward"), 0600))
	err := inspectHost(&p, proc, sys, debug)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "never-forward")
}

func TestProbeUsesRunningDigestWithoutAPICredentialsOrWritableHostPaths(t *testing.T) {
	digest := "ghcr.io/cefiro-labs/cefiro-storage-agent@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	self := &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "agent", ImageID: digest}}}}
	p, err := probePod(self, &journal{Status: cephx.MountMaintenance{OperationID: "operation"}, ProbeName: "probe"}, cephx.MountNode{Name: "node"}, "agent")
	require.NoError(t, err)
	require.Equal(t, digest, p.Spec.Containers[0].Image)
	require.False(t, *p.Spec.AutomountServiceAccountToken)
	// Host processes are read only through the read-only hostPath /proc, a
	// procfs instance of the host PID namespace: no host namespace is joined.
	require.False(t, p.Spec.HostPID)
	require.False(t, p.Spec.HostNetwork)
	require.False(t, p.Spec.HostIPC)
	// Not privileged: two capabilities, AppArmor unconfined (field and the
	// annotation older clusters read), RuntimeDefault seccomp, spc_t on
	// SELinux nodes (mount-maintenance, criterion 45).
	sc := p.Spec.Containers[0].SecurityContext
	require.False(t, *sc.Privileged)
	require.False(t, *sc.AllowPrivilegeEscalation)
	require.Equal(t, []corev1.Capability{"ALL"}, sc.Capabilities.Drop)
	require.Equal(t, []corev1.Capability{"SYS_ADMIN", "SYS_PTRACE"}, sc.Capabilities.Add)
	require.Equal(t, corev1.AppArmorProfileTypeUnconfined, sc.AppArmorProfile.Type)
	require.Equal(t, "unconfined", p.Annotations["container.apparmor.security.beta.kubernetes.io/probe"])
	require.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, sc.SeccompProfile.Type)
	require.Equal(t, "spc_t", sc.SELinuxOptions.Type)
	hostPaths := map[string]string{}
	for _, v := range p.Spec.Volumes {
		if v.HostPath != nil {
			hostPaths[v.Name] = v.HostPath.Path
		}
	}
	require.Equal(t, map[string]string{"proc": "/proc", "sys": "/sys"}, hostPaths)
	for _, mount := range p.Spec.Containers[0].VolumeMounts {
		if mount.Name != "debug" {
			require.True(t, mount.ReadOnly)
		}
	}
	data, err := json.Marshal(p)
	require.NoError(t, err)
	require.NotContains(t, string(data), "AGENT_API_CLIENT_SECRET")
	self.Status.ContainerStatuses = nil
	_, err = probePod(self, &journal{}, cephx.MountNode{}, "agent")
	require.Error(t, err)
}

// The probe's report travels from the helper pod's log to the agent and is
// kept in the journal ConfigMap, which an agent of another version may read:
// its JSON names stay as they are.
func TestMountProbeKeepsItsJSONNames(t *testing.T) {
	p := MountProbe{Protocol: 1, Nonce: "n", BootID: "b", Kernel: "7.0.1", FIPS: true, Mounts: 1, RBDDevices: 2, NBDDevices: 3, KernelClients: 4, FuseClients: 5, CredentialUsers: []string{"csi-rbd-node.2"}, Error: "e"}
	data, err := json.Marshal(p)
	require.NoError(t, err)
	require.JSONEq(t, `{"protocol":1,"nonce":"n","boot_id":"b","kernel":"7.0.1","fips":true,"mounts":1,"rbd_devices":2,"nbd_devices":3,"kernel_clients":4,"fuse_clients":5,"credential_users":["csi-rbd-node.2"],"error":"e"}`, string(data))
	data, err = json.Marshal(MountProbe{Protocol: 1, CredentialUsers: []string{}})
	require.NoError(t, err)
	require.JSONEq(t, `{"protocol":1,"nonce":"","boot_id":"","kernel":"","fips":false,"mounts":0,"rbd_devices":0,"nbd_devices":0,"kernel_clients":0,"fuse_clients":0,"credential_users":[]}`, string(data), "error is omitted when empty")
}

func TestActualMountIdentityRejectsCachedPreviousCredentials(t *testing.T) {
	p := MountProbe{Protocol: 1, CredentialUsers: []string{}}
	require.True(t, recordCredential(&p, "name=csi-rbd-node.1,secret=never-forward", ""))
	require.False(t, probeUsesCurrentCredentials(p, 2), "a remount with the cached old Secret must not authorize retirement")
	data, err := json.Marshal(p)
	require.NoError(t, err)
	require.NotContains(t, string(data), "never-forward")
	p = MountProbe{Protocol: 1, CredentialUsers: []string{}}
	require.True(t, recordCredential(&p, "name=csi-rbd-node.2,key=never-forward", ""))
	n, err := countCephMounts(strings.NewReader("42 1 0:80 / /mnt rw - ceph csi-cephfs-node.2@fsid.myfs=/ rw,secret=never-forward\n"), &p)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	p.Mounts = n
	require.True(t, probeUsesCurrentCredentials(p, 2))
	require.ElementsMatch(t, []string{"csi-rbd-node.2", "csi-cephfs-node.2"}, p.CredentialUsers)
	require.True(t, recordCredential(&p, "name=external-private-client,secret=never-forward", ""))
	require.False(t, probeUsesCurrentCredentials(p, 2))
	data, err = json.Marshal(p)
	require.NoError(t, err)
	require.NotContains(t, string(data), "never-forward")
	require.NotContains(t, string(data), "external-private-client")
	require.False(t, probeUsesCurrentCredentials(MountProbe{Protocol: 1}, 2))
}
