package mountmaintenance

// Spec: docs/specs/mount-maintenance.md#probe-admission-policy (criterion 27).
//
// The chart's ValidatingAdmissionPolicy admits a Pod CREATE by the agent's
// account only in the probe's exact shape, built from
// deploy/helm/cefiro-storage-agent/files/mount-probe-pod.yaml. This module's tests
// cannot read deploy/, so testdata/probe-pod-contract.yaml is a byte-identical
// copy (tests/unit/test_helm_agent_probe_policy.py compares them, and also
// compares admissionRules below with the rendered policy's messages, in order).
// admits mirrors each CEL rule without CEL; the probe the agent builds must
// pass every one of them.

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/utils/ptr"
)

type probeContract struct {
	NamePrefix               string   `json:"namePrefix"`
	Label                    string   `json:"label"`
	Container                string   `json:"container"`
	Command                  []string `json:"command"`
	ProbeFlag                string   `json:"probeFlag"`
	MaxActiveDeadlineSeconds int64    `json:"maxActiveDeadlineSeconds"`
	HostPathVolumes          []struct {
		Name, Path, MountPath string
	} `json:"hostPathVolumes"`
	EmptyDirVolumes []struct {
		Name, MountPath string
	} `json:"emptyDirVolumes"`
	AddedCapabilities []corev1.Capability `json:"addedCapabilities"`
}

func loadProbeContract(t *testing.T) probeContract {
	t.Helper()
	b, err := os.ReadFile("testdata/probe-pod-contract.yaml")
	require.NoError(t, err)
	var c probeContract
	require.NoError(t, yaml.Unmarshal(b, &c))
	require.NotEmpty(t, c.NamePrefix)
	require.Len(t, c.HostPathVolumes, 2)
	require.Len(t, c.EmptyDirVolumes, 1)
	return c
}

// admissionRules are the policy's validation messages, in order.
var admissionRules = []string{
	"the agent may create Pods only in its own namespace",
	"only mount-maintenance probe Pods: name prefix",
	"only mount-maintenance probe Pods: probe label",
	"only mount-maintenance probe Pods: pinned to a node, never restarted, bounded deadline",
	"only mount-maintenance probe Pods: exactly one container, no init or ephemeral containers",
	"only mount-maintenance probe Pods: the agent binary in probe mode for this Pod",
	"only mount-maintenance probe Pods: an allowed agent image pinned by digest",
	"only mount-maintenance probe Pods: no environment, lifecycle hooks, probes or devices",
	"only mount-maintenance probe Pods: only the probe volumes",
	"only mount-maintenance probe Pods: only the probe mounts",
	"only mount-maintenance probe Pods: no service-account token, host namespaces, sysctls or other account",
	"only mount-maintenance probe Pods: not privileged, every capability dropped but the probe's",
}

var digestSuffix = regexp.MustCompile(`@sha256:[0-9a-f]{64}$`)

// admits returns the messages of the rules p violates (CEL-free mirror of the
// chart's policy for a CREATE in namespace ns).
func admits(c probeContract, p *corev1.Pod, ns string, repos []string) []string {
	s := p.Spec
	ok := make([]bool, len(admissionRules))
	ok[0] = ns == "agent-ns"
	ok[1] = strings.HasPrefix(p.Name, c.NamePrefix)
	_, ok[2] = p.Labels[c.Label]
	ok[3] = s.NodeName != "" && s.RestartPolicy == corev1.RestartPolicyNever && s.ActiveDeadlineSeconds != nil && *s.ActiveDeadlineSeconds <= c.MaxActiveDeadlineSeconds
	ok[4] = len(s.Containers) == 1 && len(s.InitContainers) == 0 && len(s.EphemeralContainers) == 0
	if len(s.Containers) == 1 {
		k := s.Containers[0]
		ok[5] = k.Name == c.Container && slices.Equal(k.Command, c.Command) && slices.Equal(k.Args, []string{c.ProbeFlag, p.Name})
		ok[6] = digestSuffix.MatchString(k.Image) && slices.ContainsFunc(repos, func(r string) bool {
			return strings.HasPrefix(k.Image, r+"@sha256:") && len(k.Image) == len(r)+72
		})
		ok[7] = len(k.Env) == 0 && len(k.EnvFrom) == 0 && k.Lifecycle == nil && k.LivenessProbe == nil && k.ReadinessProbe == nil && k.StartupProbe == nil && len(k.VolumeDevices) == 0
		want := map[string]corev1.VolumeMount{}
		for _, v := range c.HostPathVolumes {
			want[v.Name] = corev1.VolumeMount{Name: v.Name, MountPath: v.MountPath, ReadOnly: true}
		}
		for _, v := range c.EmptyDirVolumes {
			want[v.Name] = corev1.VolumeMount{Name: v.Name, MountPath: v.MountPath}
		}
		ok[9] = len(k.VolumeMounts) == len(want)
		for _, m := range k.VolumeMounts {
			w, found := want[m.Name]
			// readOnly is required on host paths and free on the emptyDir.
			ok[9] = ok[9] && found && m.MountPath == w.MountPath && (m.ReadOnly || !w.ReadOnly) && m.SubPath == "" && m.SubPathExpr == "" && m.MountPropagation == nil
			delete(want, m.Name)
		}
		ok[9] = ok[9] && len(want) == 0
		if sc := k.SecurityContext; sc != nil && sc.Capabilities != nil {
			ok[11] = (sc.Privileged == nil || !*sc.Privileged) && sc.AllowPrivilegeEscalation != nil && !*sc.AllowPrivilegeEscalation &&
				slices.Contains(sc.Capabilities.Drop, "ALL") && !slices.ContainsFunc(sc.Capabilities.Add, func(x corev1.Capability) bool { return !slices.Contains(c.AddedCapabilities, x) })
		}
	}
	vols := map[string]bool{}
	ok[8] = len(s.Volumes) == len(c.HostPathVolumes)+len(c.EmptyDirVolumes)
	for _, v := range s.Volumes {
		match := false
		for _, h := range c.HostPathVolumes {
			match = match || (v.Name == h.Name && v.HostPath != nil && v.HostPath.Path == h.Path)
		}
		for _, e := range c.EmptyDirVolumes {
			match = match || (v.Name == e.Name && v.EmptyDir != nil)
		}
		ok[8] = ok[8] && match && !vols[v.Name]
		vols[v.Name] = true
	}
	ok[10] = s.AutomountServiceAccountToken != nil && !*s.AutomountServiceAccountToken && !s.HostNetwork && !s.HostPID && !s.HostIPC &&
		(s.SecurityContext == nil || len(s.SecurityContext.Sysctls) == 0) && (s.ServiceAccountName == "" || s.ServiceAccountName == "default")
	var failed []string
	for i, passed := range ok {
		if !passed {
			failed = append(failed, admissionRules[i])
		}
	}
	return failed
}

func agentProbe(t *testing.T) *corev1.Pod {
	t.Helper()
	digest := "ghcr.io/cefiro-labs/cefiro-storage-agent@sha256:" + strings.Repeat("a", 64)
	self := &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "agent", ImageID: "docker-pullable://" + digest}}}}
	j := &journal{Status: cephx.MountMaintenance{OperationID: "operation"}, ProbeSerial: 1}
	node := cephx.MountNode{Name: "worker-1", UID: "node-uid"}
	j.ProbeName = probeName(j, node)
	p, err := probePod(self, j, node, "agent-ns")
	require.NoError(t, err)
	return p
}

func TestProbePodMatchesTheAdmissionContract(t *testing.T) {
	c := loadProbeContract(t)
	repos := []string{"ghcr.io/cefiro-labs/cefiro-storage-agent"}
	p := agentProbe(t)
	require.Empty(t, admits(c, p, "agent-ns", repos), "the agent's own probe would be denied")

	// The mirror is not vacuous: each attack fails at least the named rule.
	for name, tc := range map[string]struct {
		mutate func(*corev1.Pod)
		ns     string
		rule   int
	}{
		"other namespace": {func(*corev1.Pod) {}, "kube-system", 0},
		"other name":      {func(p *corev1.Pod) { p.Name = "debug" }, "agent-ns", 1},
		"no label":        {func(p *corev1.Pod) { p.Labels = nil }, "agent-ns", 2},
		"long deadline":   {func(p *corev1.Pod) { p.Spec.ActiveDeadlineSeconds = ptr.To(int64(86400)) }, "agent-ns", 3},
		"sidecar":         {func(p *corev1.Pod) { p.Spec.Containers = append(p.Spec.Containers, p.Spec.Containers[0]) }, "agent-ns", 4},
		"init container":  {func(p *corev1.Pod) { p.Spec.InitContainers = []corev1.Container{{Name: "x"}} }, "agent-ns", 4},
		"shell":           {func(p *corev1.Pod) { p.Spec.Containers[0].Command = []string{"/bin/sh", "-c"} }, "agent-ns", 5},
		"other args":      {func(p *corev1.Pod) { p.Spec.Containers[0].Args = []string{"--cephx-mount-probe", "x", "y"} }, "agent-ns", 5},
		"other image": {func(p *corev1.Pod) {
			p.Spec.Containers[0].Image = "evil.example/agent@sha256:" + strings.Repeat("b", 64)
		}, "agent-ns", 6},
		"tag not digest": {func(p *corev1.Pod) { p.Spec.Containers[0].Image = "ghcr.io/cefiro-labs/cefiro-storage-agent:latest" }, "agent-ns", 6},
		"repository prefix": {func(p *corev1.Pod) {
			p.Spec.Containers[0].Image = "ghcr.io/cefiro-labs/cefiro-storage-agent-x@sha256:" + strings.Repeat("b", 64)
		}, "agent-ns", 6},
		"env":            {func(p *corev1.Pod) { p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "GODEBUG", Value: "x"}} }, "agent-ns", 7},
		"postStart hook": {func(p *corev1.Pod) { p.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{} }, "agent-ns", 7},
		"host root":      {func(p *corev1.Pod) { p.Spec.Volumes[0].HostPath.Path = "/" }, "agent-ns", 8},
		"secret volume": {func(p *corev1.Pod) {
			p.Spec.Volumes[2].VolumeSource = corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "s"}}
		}, "agent-ns", 8},
		"writable host mount": {func(p *corev1.Pod) { p.Spec.Containers[0].VolumeMounts[0].ReadOnly = false }, "agent-ns", 9},
		"bidirectional": {func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts[2].MountPropagation = ptr.To(corev1.MountPropagationBidirectional)
		}, "agent-ns", 9},
		"token":         {func(p *corev1.Pod) { p.Spec.AutomountServiceAccountToken = nil }, "agent-ns", 10},
		"host network":  {func(p *corev1.Pod) { p.Spec.HostNetwork = true }, "agent-ns", 10},
		"agent account": {func(p *corev1.Pod) { p.Spec.ServiceAccountName = "cefiro-storage-agent" }, "agent-ns", 10},
		"privileged":    {func(p *corev1.Pod) { p.Spec.Containers[0].SecurityContext.Privileged = ptr.To(true) }, "agent-ns", 11},
		"escalation":    {func(p *corev1.Pod) { p.Spec.Containers[0].SecurityContext.AllowPrivilegeEscalation = nil }, "agent-ns", 11},
		"other capability": {func(p *corev1.Pod) {
			p.Spec.Containers[0].SecurityContext.Capabilities.Add = append(p.Spec.Containers[0].SecurityContext.Capabilities.Add, "NET_ADMIN")
		}, "agent-ns", 11},
		"capabilities kept": {func(p *corev1.Pod) { p.Spec.Containers[0].SecurityContext.Capabilities.Drop = nil }, "agent-ns", 11},
	} {
		t.Run(name, func(t *testing.T) {
			attack := agentProbe(t)
			tc.mutate(attack)
			require.Contains(t, admits(c, attack, tc.ns, repos), admissionRules[tc.rule])
		})
	}
}
