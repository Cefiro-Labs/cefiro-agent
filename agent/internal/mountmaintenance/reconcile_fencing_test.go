package mountmaintenance

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

func TestCordonRequiresUnchangedIdentityAndObservedEffect(t *testing.T) {
	for _, mode := range []string{"missing", "uid", "foreign owner", "boot", "readiness", "changed scheduling", "patch error", "effect missing", "already cordoned", "already restored", "restore marker missing", "restore after a reboot on a NotReady node", "restore of a replaced node", "restore of another operation's node"} {
		t.Run(mode, func(t *testing.T) {
			testCordonRequiresUnchangedIdentityAndObservedEffectCase(t, mode)
		})
	}
}

func TestPreflightDoesNotAdvanceOnUnknownOrUnsupportedHostEvidence(t *testing.T) {
	for _, mode := range []string{"pending", "error", "nbd", "fuse", "unmanaged"} {
		t.Run(mode, func(t *testing.T) {
			testPreflightDoesNotAdvanceOnUnknownOrUnsupportedHostEvidenceCase(t, mode)
		})
	}
}

// The 15-minute limit is TestNodeStepRefusedAfterFifteenMinutes
// (drain_progress_test.go).
func TestNodeCannotAdvanceAfterLostFence(t *testing.T) {
	for _, phase := range []string{"draining", "verifying_unmount", "unknown", "cordoning", "restoring"} {
		t.Run(phase, func(t *testing.T) {
			c, k, _ := fixture(t)
			ctx := context.Background()
			j := &journal{Status: cephx.MountMaintenance{OperationID: "operation", Phase: "renewing", Nodes: []cephx.MountNode{{Name: "node", UID: "node-uid", BootID: "boot", Phase: phase}}}, Nodes: []nodeState{{}}}
			if phase == "cordoning" || phase == "restoring" {
				require.NoError(t, k.CoreV1().Nodes().Delete(ctx, "node", metav1.DeleteOptions{}))
			}
			require.Error(t, c.step(ctx, j, &inventory{}))
			require.False(t, j.Status.Verified)
		})
	}
}

func TestMountVerificationWaitsForWorkloadsAndFreshProbe(t *testing.T) {
	for _, mode := range []string{"consumer", "pending", "error"} {
		t.Run(mode, func(t *testing.T) {
			testMountVerificationWaitsForWorkloadsAndFreshProbeCase(t, mode)
		})
	}
}

func TestFinalVerificationCannotIgnoreLostReadinessOrOldCredentials(t *testing.T) {
	for _, mode := range []string{"readiness", "pending", "error", "old key"} {
		t.Run(mode, func(t *testing.T) {
			testFinalVerificationCannotIgnoreLostReadinessOrOldCredentialsCase(t, mode)
		})
	}
}

func testCordonRequiresUnchangedIdentityAndObservedEffectCase(t *testing.T, mode string) {
	t.Helper()
	c, k, _ := fixture(t)
	ctx := context.Background()
	j := &journal{Status: cephx.MountMaintenance{OperationID: "operation"}}
	node := cephx.MountNode{Name: "node", UID: "node-uid", BootID: "boot"}
	live, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
	require.NoError(t, err)
	restore := mode == "already restored" || strings.HasPrefix(mode, "restore")
	switch mode {
	case "restore after a reboot on a NotReady node":
		// Restore needs the same UID and our marker, not the boot or
		// readiness: a cancellation after a reboot still uncordons.
		live.Spec.Unschedulable = true
		live.Annotations = map[string]string{ownerAnnotation: "operation"}
		live.Status.NodeInfo.BootID = "reboot"
		live.Status.Conditions = nil
	case "restore of a replaced node":
		live.UID = "replacement"
		live.Spec.Unschedulable = true
		live.Annotations = map[string]string{ownerAnnotation: "operation"}
	case "restore of another operation's node":
		live.Spec.Unschedulable = true
		live.Annotations = map[string]string{ownerAnnotation: "foreign"}
	case "uid":
		live.UID = "replacement"
	case "foreign owner":
		live.Annotations = map[string]string{ownerAnnotation: "foreign"}
	case "boot":
		live.Status.NodeInfo.BootID = "reboot"
	case "readiness":
		live.Status.Conditions = nil
	case "changed scheduling", "restore marker missing":
		live.Spec.Unschedulable = true
	case "already cordoned":
		live.Spec.Unschedulable = true
		live.Annotations = map[string]string{ownerAnnotation: "operation"}
	}
	_, err = k.CoreV1().Nodes().Update(ctx, live, metav1.UpdateOptions{})
	require.NoError(t, err)
	if mode == "missing" {
		require.NoError(t, k.CoreV1().Nodes().Delete(ctx, "node", metav1.DeleteOptions{}))
	}
	if mode == "patch error" || mode == "effect missing" {
		k.PrependReactor("patch", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
			if mode == "patch error" {
				return true, nil, errors.New("unavailable")
			}
			return true, live, nil
		})
	}
	err = c.cordon(ctx, j, node, restore)
	switch mode {
	case "already restored", "already cordoned":
		require.NoError(t, err)
	case "restore after a reboot on a NotReady node":
		require.NoError(t, err)
		restored, getErr := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
		require.NoError(t, getErr)
		require.False(t, restored.Spec.Unschedulable, "the original scheduling is back")
		require.NotContains(t, restored.Annotations, ownerAnnotation)
	default:
		require.Error(t, err)
	}
	// Identity or effect failures must also prevent advancing a drain.
	if mode != "already cordoned" {
		require.Error(t, c.verifyCordon(ctx, j, node))
	}
}

func testPreflightDoesNotAdvanceOnUnknownOrUnsupportedHostEvidenceCase(t *testing.T, mode string) {
	t.Helper()
	c, _, _ := fixture(t)
	j := &journal{Status: cephx.MountMaintenance{Phase: "preflight", Nodes: []cephx.MountNode{{Name: "node"}}}}
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
		if mode == "pending" {
			return nil, nil
		}
		if mode == "error" {
			return nil, errors.New("unavailable")
		}
		p := &MountProbe{Protocol: 1, CredentialUsers: []string{}}
		switch mode {
		case "nbd":
			p.NBDDevices = 1
		case "fuse":
			p.FuseClients = 1
		case "unmanaged":
			p.CredentialUsers = []string{"unsupported-client"}
		}
		return p, nil
	}
	err := c.step(context.Background(), j, &inventory{})
	if mode == "pending" {
		require.NoError(t, err)
	} else {
		require.Error(t, err)
	}
	require.Zero(t, j.PreflightIndex)
	require.Equal(t, "preflight", j.Status.Phase)
}

func testMountVerificationWaitsForWorkloadsAndFreshProbeCase(t *testing.T, mode string) {
	t.Helper()
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	_, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	node := &j.Status.Nodes[0]
	require.NoError(t, c.cordon(ctx, j, *node, false))
	node.Phase = "verifying_unmount"
	live := &inventory{claims: map[string]bool{"apps/data": true}}
	if mode == "consumer" {
		pod, err := k.CoreV1().Pods("apps").Get(ctx, "app-0", metav1.GetOptions{})
		require.NoError(t, err)
		live.pods = podRecords([]corev1.Pod{*pod})
	}
	calls := 0
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
		calls++
		if mode == "error" {
			return nil, errors.New("unavailable")
		}
		return nil, nil
	}
	err = c.verifyNodeUnmount(ctx, j, live, node)
	if mode == "error" {
		require.Error(t, err)
	} else {
		require.NoError(t, err)
	}
	require.Empty(t, node.UnmountedAt)
	if mode == "consumer" {
		require.Equal(t, "draining", node.Phase)
		require.Zero(t, calls)
	} else {
		require.Equal(t, "verifying_unmount", node.Phase)
	}
}

func testFinalVerificationCannotIgnoreLostReadinessOrOldCredentialsCase(t *testing.T, mode string) {
	t.Helper()
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	_, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	pods, err := k.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	require.NoError(t, err)
	live := &inventory{pods: podRecords(pods.Items)}
	if mode == "readiness" {
		live.pods = nil
	}
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
		if mode == "error" {
			return nil, errors.New("unavailable")
		}
		if mode == "pending" {
			return nil, nil
		}
		return &MountProbe{Protocol: 1, Mounts: 1, CredentialUsers: []string{}}, nil
	}
	err = c.finalVerificationStep(ctx, j, live)
	if mode == "pending" || mode == "readiness" {
		// Lost readiness waits (TestFinalVerificationWaitsOnReadinessDip).
		require.NoError(t, err)
	} else {
		require.Error(t, err)
	}
	require.False(t, j.Status.Verified)
	require.Zero(t, j.CredentialCheckIndex)
}
