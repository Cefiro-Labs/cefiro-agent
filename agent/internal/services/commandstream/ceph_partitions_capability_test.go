package commandstream

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// docs/specs/rados-namespaces-and-subvolume-groups.md criterion 10: the agent
// advertises ceph-partitions-v1 only because its full scan lists the three
// kinds, its write scope admits the two partition kinds in the create, patch
// and guarded delete payloads (never a CephClient, whose one write is the
// retirement of an unrecoverable cluster: criterion 109) and it refuses the
// force annotation. The native reads are advertised with it statically.
func TestCephPartitionsCapabilityRequiresScanAndWriteScope(t *testing.T) {
	scanned := map[string]bool{}
	for _, gvk := range eventbased.ScannedKinds() {
		scanned[gvk.Group+"/"+gvk.Kind] = true
	}
	scope := resourcepolicy.CommandScope{}
	for _, kind := range []string{"CephBlockPoolRadosNamespace", "CephFilesystemSubVolumeGroup", "CephClient"} {
		require.True(t, scanned["ceph.rook.io/"+kind], "the full scan must list %s", kind)
	}
	for _, kind := range []string{"CephBlockPoolRadosNamespace", "CephFilesystemSubVolumeGroup"} {
		manifest := "apiVersion: ceph.rook.io/v1\nkind: " + kind + "\nmetadata:\n  name: x\n  namespace: rook-ceph\nspec: {}\n"
		require.NoError(t, resourcepolicy.ValidateCommandManifest(manifest, scope), "create %s", kind)
		require.NoError(t, resourcepolicy.ValidateCommandPatch("ceph.rook.io", kind, "rook-ceph", "x", "merge", `{"spec":{}}`, scope), "patch %s", kind)
		require.NoError(t, resourcepolicy.ValidateCommandGuardedDelete("ceph.rook.io", kind, "rook-ceph", "x", false, scope), "delete %s", kind)
	}
	// A CephClient is created and changed by nothing. Its guarded delete is
	// the retirement's alone, which the dispatcher runs behind the live gate
	// that proves the cluster dead and never through the delete handler.
	client := "apiVersion: ceph.rook.io/v1\nkind: CephClient\nmetadata:\n  name: x\n  namespace: rook-ceph\nspec: {}\n"
	require.ErrorIs(t, resourcepolicy.ValidateCommandManifest(client, scope), resourcepolicy.ErrOutsideCommandScope)
	require.ErrorIs(t, resourcepolicy.ValidateCommandPatch("ceph.rook.io", "CephClient", "rook-ceph", "x", "merge", `{"spec":{}}`, scope), resourcepolicy.ErrOutsideCommandScope)
	require.ErrorIs(t, resourcepolicy.ValidateCommandNameOnlyDelete("ceph.rook.io", "CephClient", "rook-ceph", false, scope), resourcepolicy.ErrOutsideCommandScope)
	require.NoError(t, resourcepolicy.ValidateCommandGuardedDelete("ceph.rook.io", "CephClient", "rook-ceph", "x", false, scope))
	require.True(t, resourcepolicy.RetirementGatedDelete("ceph.rook.io", "CephClient"), "a CephClient's delete runs only behind the retirement's live gate")
	forced := "apiVersion: ceph.rook.io/v1\nkind: CephBlockPoolRadosNamespace\nmetadata:\n  name: x\n  namespace: rook-ceph\n  annotations:\n    rook.io/force-deletion: \"true\"\nspec: {}\n"
	require.ErrorIs(t, resourcepolicy.ValidateCommandManifest(forced, scope), resourcepolicy.ErrOutsideCommandScope)

	md, ok := metadata.FromOutgoingContext(commandStreamContext(context.Background()))
	require.True(t, ok)
	require.Contains(t, md.Get(agentwire.CommandCapabilitiesHeader), v1.CapabilityCephPartitionsV1)
}

// Criterion 71: the dispatcher refuses a force-annotation payload before any
// Kubernetes call, feature and generic editor payloads alike.
func TestForceDeletionPayloadsNeverReachKubernetes(t *testing.T) {
	forced := "apiVersion: ceph.rook.io/v1\nkind: CephBlockPool\nmetadata:\n  name: p\n  namespace: rook-ceph\n  annotations:\n    rook.io/force-deletion: \"true\"\nspec: {}\n"
	patch := `{"metadata":{"annotations":{"rook.io/force-deletion":"true"}}}`
	cases := map[string]*v1.Command{
		"feature create": {Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: forced}}},
		"feature apply":  {Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: forced}}},
		"editor apply":   {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: forced}}},
		"feature patch": {Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBlockPool", Namespace: "rook-ceph", Name: "p", PatchType: "merge", PatchData: patch}}},
		"editor patch": {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephFilesystemSubVolumeGroup", Namespace: "rook-ceph", Name: "g", PatchType: "merge", PatchData: patch}}},
	}
	for name, cmd := range cases {
		t.Run(name, func(t *testing.T) {
			spy := &effectSpy{}
			cmd.Id = "force"
			result := scopedSpyDispatcher(spy).dispatch(context.Background(), cmd)
			require.True(t, result.GetMutationNotStarted())
			require.Contains(t, result.GetErrorResponse().GetError(), resourcepolicy.ErrOutsideCommandScope.Error())
			for _, call := range spy.snapshot() {
				require.Falsef(t, call.write, "%s reached the cluster", call.method)
			}
		})
	}
}

// The capabilities the CommandStream's opening header carries are a subset of
// the ones the capabilities answer lists: one source, so adding a capability to
// one list cannot leave the other behind.
func TestStreamHeaderCapabilitiesAreAdvertised(t *testing.T) {
	for _, capability := range capabilitiesInHeader {
		require.Contains(t, staticCapabilities, capability)
	}
	require.Len(t, slices.Compact(slices.Sorted(slices.Values(capabilitiesInHeader))), len(capabilitiesInHeader), "a header capability is listed twice")
}
