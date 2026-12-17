package commandstream

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
)

// docs/specs/object-storage.md criterion 8: the agent advertises
// object-storage-v1 only because its full scan lists the three kinds and its
// write scope admits CephObjectStore and ObjectBucketClaim in the create,
// patch and guarded delete payloads. The advertisement is unconditional in
// code, so this test ties it to the two facts it promises: a change that drops
// a scanned kind or narrows the scope fails here, not on a customer's agent.
func TestObjectStorageCapabilityRequiresTheScanAndTheWriteScope(t *testing.T) {
	listed := map[string]bool{}
	for _, a := range eventbased.RequiredAccess() {
		if a.Verb == "list" {
			listed[a.Group+"/"+a.Resource] = true
		}
	}
	for _, resource := range []string{"ceph.rook.io/cephobjectstores", "objectbucket.io/objectbucketclaims", "objectbucket.io/objectbuckets"} {
		require.True(t, listed[resource], "the full scan must list %s", resource)
	}

	scope := resourcepolicy.CommandScope{}
	store := `apiVersion: ceph.rook.io/v1
kind: CephObjectStore
metadata:
  name: s
  namespace: rook-ceph
spec:
  gateway:
    instances: 1
`
	claim := `apiVersion: objectbucket.io/v1alpha1
kind: ObjectBucketClaim
metadata:
  name: b
  namespace: apps
spec:
  generateBucketName: b
  storageClassName: c
`
	for name, manifest := range map[string]string{"CephObjectStore": store, "ObjectBucketClaim": claim} {
		require.NoError(t, resourcepolicy.ValidateCommandManifest(manifest, scope), "create %s", name)
	}
	for _, target := range []struct{ group, kind, namespace string }{
		{"ceph.rook.io", "CephObjectStore", "rook-ceph"},
		{"objectbucket.io", "ObjectBucketClaim", "apps"},
	} {
		require.NoError(t, resourcepolicy.ValidateCommandPatch(target.group, target.kind, target.namespace, "x", "merge", `{"metadata":{"labels":{"a":"b"}}}`, scope), "patch %s", target.kind)
		require.NoError(t, resourcepolicy.ValidateCommandGuardedDelete(target.group, target.kind, target.namespace, "x", false, scope), "delete %s", target.kind)
	}

	// The advertisement itself: on the stream header and in the answer.
	md, ok := metadata.FromOutgoingContext(commandStreamContext(context.Background()))
	require.True(t, ok)
	require.Contains(t, md.Get(agentwire.CommandCapabilitiesHeader), v1.CapabilityObjectStorage)
}

// docs/specs/object-storage.md criterion 140: the agent advertises
// object-storage-v2 only because its full scan lists the thirteen wave 2a kinds
// (and reads the manager's service dump). No write scope is tied to it:
// nothing writes those kinds. A change that drops a scanned kind fails here.
func TestObjectStorageV2CapabilityRequiresTheWaveTwoScan(t *testing.T) {
	scanned := map[string]bool{}
	for _, gvk := range eventbased.ScannedKinds() {
		scanned[gvk.Group+"/"+gvk.Kind] = true
	}
	for _, kind := range []string{"CephObjectStoreUser", "CephBucketTopic", "CephBucketNotification", "CephObjectRealm",
		"CephObjectZoneGroup", "CephObjectZone", "CephObjectStoreAccount", "CephCOSIDriver"} {
		require.True(t, scanned["ceph.rook.io/"+kind], "the full scan must list %s", kind)
	}
	for _, kind := range []string{"BucketClaim", "Bucket", "BucketAccess", "BucketClass", "BucketAccessClass"} {
		require.True(t, scanned["objectstorage.k8s.io/"+kind], "the full scan must list %s", kind)
	}
	require.True(t, func() bool {
		for _, row := range agentwire.RadosResources() {
			if row.Name == "service_dump" {
				return true
			}
		}
		return false
	}(), "the collector must read the service dump")

	md, ok := metadata.FromOutgoingContext(commandStreamContext(context.Background()))
	require.True(t, ok)
	require.Contains(t, md.Get(agentwire.CommandCapabilitiesHeader), v1.CapabilityObjectStorageV2)
	require.Contains(t, md.Get(agentwire.CommandCapabilitiesHeader), v1.CapabilityObjectStorage, "object-storage-v1 keeps its wave 1 meaning")
}

// docs/specs/object-storage.md criterion 175: the agent advertises
// object-storage-v3 only because its write scope admits the three identity
// kinds in the create, patch and guarded delete payloads and refuses a topic
// credential. A change that narrows the scope fails here.
func TestObjectStorageV3CapabilityRequiresTheWriteScope(t *testing.T) {
	scope := resourcepolicy.CommandScope{}
	for _, kind := range []string{"CephObjectStoreUser", "CephBucketTopic", "CephBucketNotification"} {
		manifest := "apiVersion: ceph.rook.io/v1\nkind: " + kind + "\nmetadata:\n  name: x\n  namespace: rook-ceph\nspec: {}\n"
		require.NoError(t, resourcepolicy.ValidateCommandManifest(manifest, scope), "create %s", kind)
		require.NoError(t, resourcepolicy.ValidateCommandPatch("ceph.rook.io", kind, "rook-ceph", "x", "merge", `{"metadata":{"labels":{"a":"b"}}}`, scope), "patch %s", kind)
		require.NoError(t, resourcepolicy.ValidateCommandGuardedDelete("ceph.rook.io", kind, "rook-ceph", "x", false, scope), "delete %s", kind)
	}
	credential := "apiVersion: ceph.rook.io/v1\nkind: CephBucketTopic\nmetadata:\n  name: x\n  namespace: rook-ceph\nspec:\n  endpoint:\n    amqp:\n      uri: amqp://user:secret@broker:5672\n"
	require.ErrorIs(t, resourcepolicy.ValidateCommandManifest(credential, scope), resourcepolicy.ErrOutsideCommandScope)
	require.ErrorIs(t, resourcepolicy.ValidateCommandPatch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "x", "merge",
		`{"spec":{"endpoint":{"http":{"uri":"http://u:p@h/"}}}}`, scope), resourcepolicy.ErrOutsideCommandScope)

	md, ok := metadata.FromOutgoingContext(commandStreamContext(context.Background()))
	require.True(t, ok)
	for _, capability := range []string{v1.CapabilityObjectStorage, v1.CapabilityObjectStorageV2, v1.CapabilityObjectStorageV3, commandpolicy.AdvancedCapabilityV3} {
		require.Contains(t, md.Get(agentwire.CommandCapabilitiesHeader), capability)
	}
}

// The fixture was emitted by the PATCH admin-operations route and the generic
// FEATURE wire converter of API 4ea0113d, with fixed command IDs and policy stamps.
func TestPriorAPIAdminPermissionCommandsRequireTheSelectedIdentity(t *testing.T) {
	body, err := os.ReadFile("testdata/rgw-admin-caps-4ea0113d.json")
	require.NoError(t, err)
	var messages []json.RawMessage
	require.NoError(t, json.Unmarshal(body, &messages))
	require.Len(t, messages, 3)

	for _, message := range messages {
		var cmd v1.Command
		require.NoError(t, protojson.Unmarshal(message, &cmd))
		t.Run(cmd.GetId(), func(t *testing.T) {
			recorder := &effectSpy{}
			d := NewCommandDispatcher(discardLogger(), recorder, nil, nil, newRunContext(t.Context()))
			d.writeScope.AgentNamespace = "cefiro-storage-agent"
			result := d.Dispatch(&cmd)
			require.True(t, result.GetMutationNotStarted())
			require.Contains(t, result.GetErrorResponse().GetError(), resourcepolicy.ErrOutsideCommandScope.Error())
			require.Empty(t, recorder.snapshot())

			// Same operation from a guarded API: confirm that the write goes through
			// the same dispatcher with both selected Kubernetes preconditions.
			req := cmd.GetGenericUpdateResourceRequest()
			cmd.Id += "-guarded"
			req.PatchData = rgwadmin.GuardedAdminCapsPatch(req.GetPatchData(), "selected-uid", "17")
			require.False(t, commandResultFailed(d.Dispatch(&cmd)))
			sent := recorder.sent()
			require.Len(t, sent, 1)
			require.Contains(t, sent[0], req.PatchData)
		})
	}
}

// docs/specs/object-buckets.md criterion 26: the agent advertises object-storage-v7 beside v6, whenever it knows its
// namespace and whatever the chart value says, because its write scope admits the admin user's buckets write and
// ratelimit grants (the create and the merge patch) and refuses the near misses; the six bucket operations are
// proven by the RGW executor's catalog test. An agent that does not know its namespace advertises none of them.
func TestObjectStorageV7CapabilityRequiresTheWriteScope(t *testing.T) {
	const ns = "cefiro-storage-agent"
	scope := resourcepolicy.CommandScope{AgentNamespace: ns}
	patch := func(name, body string) error {
		return resourcepolicy.ValidateCommandPatch("ceph.rook.io", "CephObjectStoreUser", ns, name, "merge", body, scope)
	}
	guarded := rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatchV7, "observed-uid", "7")
	require.NoError(t, patch("my-store-cefiro-admin", guarded))
	require.Error(t, patch("my-store-cefiro-admin", rgwadmin.AdminUserCapsPatchV7))
	require.Error(t, patch("my-user", guarded))
	require.Error(t, patch("my-store-cefiro-admin", `{"spec":{"capabilities":{"buckets":"write","ratelimit":"read, write","usage":"read","zone":"read"}}}`))

	for _, advertised := range []bool{true, false} {
		d := &CommandDispatcher{writeScope: scope, rgwAdminEnabled: advertised}
		require.Contains(t, d.namespaceCapabilities(), v1.CapabilityGuardedAdminCaps)
		require.Contains(t, d.namespaceCapabilities(), v1.CapabilityObjectStorageV6)
		require.Contains(t, d.namespaceCapabilities(), v1.CapabilityObjectStorageV7, "whatever objectStorage.adminOps.enabled says")
		require.Contains(t, d.namespaceCapabilities(), v1.CapabilityObjectStorageV8, "wherever v7 is")
	}
	require.NotContains(t, (&CommandDispatcher{rgwAdminEnabled: true}).namespaceCapabilities(), v1.CapabilityObjectStorageV7)
}
