package commandstream

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

func TestGenericDispatcherReachesOnlySelectedResourceOperations(t *testing.T) {
	const manifest = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: settings\n  namespace: ns\n"
	spy := &effectSpy{present: func(string) bool { return false }}
	cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), spy, nil, nil, newRunContext(context.Background())))
	scans := 0
	cd.hooks.FullScanTrigger = func() bool { scans++; return true }
	cd.hooks.ReadNamespaces = func() []string { return []string{"ns"} }
	for _, command := range []*v1.Command{
		{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: manifest}}},
		{Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: manifest}}},
		{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "ns", Name: "pod", PatchType: "merge", PatchData: `{"metadata":{"labels":{"reviewed":"yes"}}}`}}},
		{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "ns", Name: "pod"}}},
		{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{Resource: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "ns", Name: "pod"}, ExpectedUid: "uid", ExpectedResourceVersion: "42"}}},
		{Payload: &v1.Command_ListResourcePageRequest{ListResourcePageRequest: &v1.ListResourcesRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "ns", PageSize: 10, ContinueToken: "cursor"}}},
	} {
		command.Id = "correlated"
		result := cd.Dispatch(command)
		require.Equal(t, command.Id, result.CommandId)
		require.False(t, commandResultFailed(result), "%T: %v", command.Payload, result)
	}
	// Each command reaches only its own operation, with the arguments it
	// carried; the deletes read back whether the object is gone.
	const pod = "/v1, Kind=Pod ns/pod"
	require.Equal(t, []string{
		fmt.Sprintf("editor apply %q", manifest),
		fmt.Sprintf("create %q", manifest),
		"editor patch dry-run=false " + pod + ` application/merge-patch+json {"metadata":{"labels":{"reviewed":"yes"}}}`,
		"delete " + pod, "exists " + pod,
		"delete-if-uid " + pod + " uid=uid rv=42 force=false", "exists " + pod,
		"list /v1, Kind=Pod ns continue=cursor",
	}, spy.sent())
	require.Equal(t, 2, scans)
	require.True(t, commandResultFailed(cd.Dispatch(nil)))
	require.True(t, commandResultFailed(nil))
	require.NotNil(t, cd.Dispatch(&v1.Command{Payload: &v1.Command_ListResourcePageRequest{}}).GetErrorResponse())
	policy := cd.Dispatch(&v1.Command{Payload: &v1.Command_VolumeReclaimPolicyRequest{}})
	require.Equal(t, "BAD_REQUEST", policy.GetVolumeReclaimPolicyResponse().GetErrorCode())
	namespaces := cd.Dispatch(&v1.Command{Payload: &v1.Command_NamespaceOptionsRequest{}})
	require.NotNil(t, namespaces.GetListResourcesResponse())
}

// recordingNudger records each re-collect the dispatcher asks for.
type recordingNudger struct {
	mu         sync.Mutex
	namespaces []string
}

func (n *recordingNudger) RefreshAfterMutation(namespace string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.namespaces = append(n.namespaces, namespace)
}

func (n *recordingNudger) seen() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.namespaces)
}

// Criterion 28 (agent-commands): a successful patch of a Rook custom resource
// (ceph.rook.io, a namespace given, not a dry run) asks the Ceph manager,
// through the CollectNudger port, to re-collect that namespace, once and at
// once: the manager owns the settle spread and its cancellation
// (TestSettleNudgesAtDelaysAndStopOnShutdown), and the dispatcher starts no
// goroutine or timer for it. No other patch asks, and a dispatcher without the
// port patches all the same.
func TestRookPatchUsesCollectNudger(t *testing.T) {
	rookPatch := func() *v1.UpdateResourceRequest {
		return &v1.UpdateResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBlockPool", Namespace: "ns", Name: "pool", PatchType: "merge", PatchData: `{"spec":{"size":3}}`}
	}
	for name, tc := range map[string]struct {
		change  func(*v1.UpdateResourceRequest)
		outcome uint8
		failed  bool
		want    []string
	}{
		"a Rook CR patch":     {want: []string{"ns"}},
		"a dry run":           {change: func(r *v1.UpdateResourceRequest) { r.DryRun = true }},
		"another API group":   {change: func(r *v1.UpdateResourceRequest) { r.Group, r.Kind = "apps", "Deployment" }},
		"no namespace":        {change: func(r *v1.UpdateResourceRequest) { r.Namespace = "" }},
		"a refused patch":     {outcome: 1, failed: true},
		"an uncertain patch":  {outcome: 5, failed: true},
		"a not-started patch": {outcome: outcomeNotStarted, failed: true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				req := rookPatch()
				if tc.change != nil {
					tc.change(req)
				}
				nudger := &recordingNudger{}
				cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), &effectSpy{outcome: tc.outcome}, nil, nil, newRunContext(context.Background())))
				cd.collectNudger = nudger
				cd.wg = &background.Group{}
				result := cd.Dispatch(&v1.Command{Id: "patch", Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: req}})
				require.Equal(t, tc.failed, commandResultFailed(result), "%v", result)
				require.Equal(t, tc.want, nudger.seen())
				synctest.Wait()
				stopped := time.Now()
				_ = cd.wg.Wait(context.Background())
				require.Zero(t, time.Since(stopped), "the dispatcher holds no goroutine or timer for a re-collect")
				time.Sleep(time.Hour)
				synctest.Wait()
				require.Equal(t, tc.want, nudger.seen(), "no later re-collect comes from the dispatcher")
			})
		})
	}
	t.Run("without the port", func(t *testing.T) {
		cd := withoutPolicyGate(NewCommandDispatcher(slog.Default(), &effectSpy{}, nil, nil, newRunContext(context.Background())))
		require.False(t, commandResultFailed(cd.Dispatch(&v1.Command{Id: "patch", Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: rookPatch()}})))
	})
}
