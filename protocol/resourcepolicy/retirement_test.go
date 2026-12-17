package resourcepolicy

import (
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
)

func retirementPatchCommand(group, kind, namespace, name, patchType, data string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
		Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name, PatchType: patchType, PatchData: data}}}
}

// The write scope admits a finalizer removal on the retirement kinds only in
// the exact retirement shape, with Rook's own finalizer of the kind; every
// other patch that removes a finalizer from them stays refused
// (docs/specs/kubernetes-writes.md, criterion 88).
func TestRetirementFinalizerPatchScope(t *testing.T) {
	scope := CommandScope{AgentNamespace: "cefiro-storage-agent"}
	kinds := RetirementKinds()
	order := make([]string, 0, len(kinds))
	for _, k := range kinds {
		order = append(order, k.Kind)
	}
	// Children before what they hang from, the cluster last.
	require.Equal(t, []string{
		agentwire.CephBlockPoolRadosNamespaceKind, agentwire.CephFilesystemSubVolumeGroupKind, agentwire.CephObjectStoreUserKind,
		agentwire.ObjectBucketClaimKind, agentwire.ObjectBucketKind, agentwire.CephObjectStoreKind, agentwire.CephRBDMirrorKind,
		agentwire.CephFilesystemKind, agentwire.CephBlockPoolKind, agentwire.CephClientKind, agentwire.CephClusterKind,
	}, order)
	for _, k := range kinds {
		t.Run("admitted "+k.Kind, func(t *testing.T) {
			finalizer, ok := RetirementFinalizer(k.Group, k.Kind)
			require.True(t, ok)
			namespace := retirementTestNamespace(k)
			patch := RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 1, Finalizer: finalizer})
			require.NoError(t, ValidateCommandScope(retirementPatchCommand(k.Group, k.Kind, namespace, "x", "json", patch), scope))
			require.NoError(t, ValidateCommandScope(retirementPatchCommand(k.Group, k.Kind, namespace, "x", "json", patch), CommandScope{}), "the API judges it with an empty scope")
			removal, parsed := ParseRetirementFinalizerPatch(k.Group, k.Kind, "x", "json", patch)
			require.True(t, parsed)
			require.Equal(t, RetirementFinalizerRemoval{UID: "uid-1", Index: 1, Finalizer: finalizer}, removal)
			// The canonical re-encoding the stream owner sends reads the same.
			canonical, err := CanonicalPatch("json", patch)
			require.NoError(t, err)
			require.Equal(t, patch, canonical)
		})
	}
	require.Equal(t, "cephblockpool.ceph.rook.io", mustFinalizer(t, rookGroup, agentwire.CephBlockPoolKind))
	require.Equal(t, "cephclient.ceph.rook.io", mustFinalizer(t, rookGroup, agentwire.CephClientKind))
	require.Equal(t, "objectbucket.io/finalizer", mustFinalizer(t, objectBucketGroup, agentwire.ObjectBucketClaimKind))
	require.Equal(t, "objectbucket.io/finalizer", mustFinalizer(t, objectBucketGroup, agentwire.ObjectBucketKind))

	pool := "cephblockpool.ceph.rook.io"
	good := RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: pool})
	for _, tc := range []struct {
		name                           string
		group, kind, namespace, object string
		patchType, patch               string
	}{
		{"another finalizer", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "kubernetes.io/pvc-protection"})},
		{"another kind's Rook finalizer", rookGroup, agentwire.CephFilesystemKind, "rook-ceph", "p", "json", good},
		{"the whole list", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", `[{"op":"test","path":"/metadata/uid","value":"uid-1"},{"op":"remove","path":"/metadata/finalizers"}]`},
		{"no UID test", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", `[{"op":"test","path":"/metadata/finalizers/0","value":"` + pool + `"},{"op":"remove","path":"/metadata/finalizers/0"}]`},
		{"a first test that is not of the UID", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", `[{"op":"test","path":"/metadata/name","value":"p"},{"op":"test","path":"/metadata/finalizers/0","value":"` + pool + `"},{"op":"remove","path":"/metadata/finalizers/0"}]`},
		{"an empty UID", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{Index: 0, Finalizer: pool})},
		{"test and remove at different indexes", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", `[{"op":"test","path":"/metadata/uid","value":"uid-1"},{"op":"test","path":"/metadata/finalizers/0","value":"` + pool + `"},{"op":"remove","path":"/metadata/finalizers/1"}]`},
		{"an index with a leading zero", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", `[{"op":"test","path":"/metadata/uid","value":"uid-1"},{"op":"test","path":"/metadata/finalizers/00","value":"` + pool + `"},{"op":"remove","path":"/metadata/finalizers/00"}]`},
		{"the end of the list", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", `[{"op":"test","path":"/metadata/uid","value":"uid-1"},{"op":"test","path":"/metadata/finalizers/-","value":"` + pool + `"},{"op":"remove","path":"/metadata/finalizers/-"}]`},
		{"a fourth operation", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "json", good[:len(good)-1] + `,{"op":"remove","path":"/metadata/finalizers/0"}]`},
		{"a merge patch", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "p", "merge", `{"metadata":{"finalizers":null}}`},
		{"a kind outside the retirement", rookGroup, agentwire.CephBucketTopicKind, "rook-ceph", "p", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "cephbuckettopic.ceph.rook.io"})},
		{"a ConfigMap of a claim", coreGroup, "ConfigMap", "apps", "bucket", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "objectbucket.io/finalizer"})},
		{"a Secret of a claim", coreGroup, "Secret", "apps", "bucket", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "objectbucket.io/finalizer"})},
		{"an ObjectBucket with a namespace", objectBucketGroup, agentwire.ObjectBucketKind, "apps", "obc-apps-bucket", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "objectbucket.io/finalizer"})},
		{"an ObjectBucket's other finalizer", objectBucketGroup, agentwire.ObjectBucketKind, "", "obc-apps-bucket", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "example.com/hold"})},
		{"an ObjectBucket's spec", objectBucketGroup, agentwire.ObjectBucketKind, "", "obc-apps-bucket", "merge", `{"spec":{"reclaimPolicy":"Retain"}}`},
		{"an ObjectBucket's whole list", objectBucketGroup, agentwire.ObjectBucketKind, "", "obc-apps-bucket", "merge", `{"metadata":{"finalizers":null}}`},
		{"a CephClient's caps", rookGroup, agentwire.CephClientKind, "rook-ceph", "csi", "merge", `{"spec":{"caps":{"mon":"allow *"}}}`},
		{"a CephClient's whole list", rookGroup, agentwire.CephClientKind, "rook-ceph", "csi", "merge", `{"metadata":{"finalizers":null}}`},
		{"a CephClient's other finalizer", rookGroup, agentwire.CephClientKind, "rook-ceph", "csi", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "example.com/hold"})},
		{"a CephClient in the agent's own namespace", rookGroup, agentwire.CephClientKind, "cefiro-storage-agent", "csi", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "cephclient.ceph.rook.io"})},
		{"a CephFilesystemMirror", rookGroup, agentwire.CephFilesystemMirrorKind, "rook-ceph", "m", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "cephfilesystemmirror.ceph.rook.io"})},
		{"the agent's own namespace", rookGroup, agentwire.CephBlockPoolKind, "cefiro-storage-agent", "p", "json", good},
		{"a system namespace", rookGroup, agentwire.CephBlockPoolKind, "kube-system", "p", "json", good},
		{"no namespace", rookGroup, agentwire.CephBlockPoolKind, "", "p", "json", good},
		{"no name", rookGroup, agentwire.CephBlockPoolKind, "rook-ceph", "", "json", good},
	} {
		t.Run("refused "+tc.name, func(t *testing.T) {
			err := ValidateCommandScope(retirementPatchCommand(tc.group, tc.kind, tc.namespace, tc.object, tc.patchType, tc.patch), scope)
			require.ErrorIs(t, err, ErrOutsideCommandScope)
		})
	}

	// The generic payload with origin FEATURE is the same write and gets the same rule.
	generic := &v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
		Group: rookGroup, ApiVersion: "v1", Kind: agentwire.CephBlockPoolKind, Namespace: "rook-ceph", Name: "p", PatchType: "json", PatchData: good, Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}}}
	require.NoError(t, ValidateCommandScope(generic, scope))
	// The editor never removes a finalizer, in this shape either.
	editor := &v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
		Group: rookGroup, ApiVersion: "v1", Kind: agentwire.CephBlockPoolKind, Namespace: "rook-ceph", Name: "p", PatchType: "json", PatchData: good}}}
	write, ok := KubernetesWrite(editor)
	require.True(t, ok)
	require.ErrorIs(t, ValidateEditorWrite(write), ErrManagedMutation)
}

// retirementTestNamespace is where an object of a retirement kind lives in
// these tests: none for the kind that has none.
func retirementTestNamespace(k RetirementKind) string {
	if RetirementClusterScoped(k.Group, k.Kind) {
		return ""
	}
	return "rook-ceph"
}

// Every delete a retirement sends is a guarded delete inside the write scope,
// never forced; the three kinds no delete route deletes (a CephRBDMirror, a
// CephClient, an ObjectBucket) are admitted for it and marked for the agent's
// live gate, and no other kind is (docs/specs/kubernetes-writes.md, criterion 88).
func TestRetirementDeleteScope(t *testing.T) {
	scope := CommandScope{AgentNamespace: "cefiro-storage-agent"}
	guarded := func(k RetirementKind, namespace string, force bool) *v1.Command {
		return &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource: &v1.DeleteResourceRequest{Group: k.Group, ApiVersion: k.Version, Kind: k.Kind, Namespace: namespace, Name: "x", Force: force}, ExpectedUid: "uid-1"}}}
	}
	var gated []string
	for _, k := range RetirementKinds() {
		require.NoError(t, ValidateCommandScope(guarded(k, retirementTestNamespace(k), false), scope), k.Kind)
		require.NoError(t, ValidateCommandScope(guarded(k, retirementTestNamespace(k), false), CommandScope{}), k.Kind)
		require.ErrorIs(t, ValidateCommandScope(guarded(k, retirementTestNamespace(k), true), scope), ErrOutsideCommandScope, "a retirement never forces: "+k.Kind)
		if RetirementGatedDelete(k.Group, k.Kind) {
			gated = append(gated, k.Kind)
			require.False(t, guardedDeleteKinds[groupKind{k.Group, k.Kind}], "a gated kind is in no delete route's kinds: "+k.Kind)
		}
	}
	require.Equal(t, []string{agentwire.ObjectBucketKind, agentwire.CephRBDMirrorKind, agentwire.CephClientKind}, gated)
	for _, kind := range []string{agentwire.CephRBDMirrorKind, agentwire.CephClientKind} {
		require.ErrorIs(t, ValidateCommandScope(guarded(RetirementKind{Group: rookGroup, Version: "v1", Kind: kind}, "cefiro-storage-agent", false), scope), ErrOutsideCommandScope, kind)
	}
	// A CephClient's delete is the gate's alone: by name only, or as the
	// editor's, it stays refused.
	nameOnly := &v1.Command{Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{
		Group: rookGroup, ApiVersion: "v1", Kind: agentwire.CephClientKind, Namespace: "rook-ceph", Name: "x"}}}
	require.ErrorIs(t, ValidateCommandScope(nameOnly, scope), ErrOutsideCommandScope)
	require.ErrorIs(t, ValidateGenericDeletion(rookGroup, agentwire.CephClientKind), ErrManagedMutation)
	// The kinds a retirement leaves have no delete here.
	for _, kind := range []string{agentwire.CephFilesystemMirrorKind, "CephNFS"} {
		require.False(t, RetirementGatedDelete(rookGroup, kind))
		require.ErrorIs(t, ValidateCommandScope(guarded(RetirementKind{Group: rookGroup, Version: "v1", Kind: kind}, "rook-ceph", false), scope), ErrOutsideCommandScope, kind)
	}
	for _, kind := range []string{"ConfigMap", "Secret"} {
		require.ErrorIs(t, ValidateCommandScope(guarded(RetirementKind{Version: "v1", Kind: kind}, "apps", false), scope), ErrOutsideCommandScope, kind)
	}
}

func mustFinalizer(t *testing.T, group, kind string) string {
	t.Helper()
	finalizer, ok := RetirementFinalizer(group, kind)
	require.True(t, ok)
	return finalizer
}

// Rook's own status is the proof only as its status check writes a failure:
// HEALTH_ERR with a "failed to get status" message among the details.
func TestRookCannotReachCeph(t *testing.T) {
	cluster := func(health string, details map[string]any) map[string]any {
		return map[string]any{"status": map[string]any{"ceph": map[string]any{"health": health, "details": details}}}
	}
	failed := map[string]any{"error": map[string]any{"severity": "Urgent", "message": "failed to get status. . timed out: exit status 1"}}
	message, ok := RookCannotReachCeph(cluster("HEALTH_ERR", failed))
	require.True(t, ok)
	require.Equal(t, "failed to get status. . timed out: exit status 1", message)
	_, ok = RookCannotReachCeph(cluster("HEALTH_ERR", map[string]any{"other-key": map[string]any{"message": "Failed to get status: timed out"}}))
	require.True(t, ok, "whatever key holds the message")

	for name, c := range map[string]map[string]any{
		"healthy":                        cluster("HEALTH_OK", nil),
		"a warning with the message":     cluster("HEALTH_WARN", failed),
		"an error Ceph itself reported":  cluster("HEALTH_ERR", map[string]any{"OSD_DOWN": map[string]any{"severity": "HEALTH_ERR", "message": "3 osds down"}}),
		"an error with no details":       cluster("HEALTH_ERR", nil),
		"the message later in the text":  cluster("HEALTH_ERR", map[string]any{"error": map[string]any{"message": "mgr: failed to get status"}}),
		"no status":                      {"spec": map[string]any{}},
		"a status that is not an object": {"status": "HEALTH_ERR"},
		"details that are not an object": {"status": map[string]any{"ceph": map[string]any{"health": "HEALTH_ERR", "details": "failed to get status"}}},
		"a detail that is not an object": cluster("HEALTH_ERR", map[string]any{"error": "failed to get status"}),
		"a message that is not a string": cluster("HEALTH_ERR", map[string]any{"error": map[string]any{"message": 7}}),
		"health in another letter case":  cluster("health_err", failed),
	} {
		t.Run(name, func(t *testing.T) {
			_, ok := RookCannotReachCeph(c)
			require.False(t, ok)
		})
	}

	require.True(t, ExternalCephCluster(map[string]any{"spec": map[string]any{"external": map[string]any{"enable": true}}}))
	require.False(t, ExternalCephCluster(map[string]any{"spec": map[string]any{"external": map[string]any{"enable": false}}}))
	require.False(t, ExternalCephCluster(map[string]any{}))
}

func TestRunningMonPods(t *testing.T) {
	pod := func(namespace, name, app, phase string) map[string]any {
		return map[string]any{"metadata": map[string]any{"namespace": namespace, "name": name, "labels": map[string]any{"app": app}}, "status": map[string]any{"phase": phase}}
	}
	pods := []map[string]any{
		pod("rook-ceph", "rook-ceph-mon-a", "rook-ceph-mon", "Pending"),
		pod("rook-ceph", "rook-ceph-mon-b", "rook-ceph-mon", "Running"),
		pod("rook-ceph", "rook-ceph-mgr-a", "rook-ceph-mgr", "Running"),
		pod("rook-ceph-b", "rook-ceph-mon-a", "rook-ceph-mon", "Running"),
		{"metadata": map[string]any{"namespace": "rook-ceph", "name": "bare"}},
	}
	require.Equal(t, []string{"rook-ceph-mon-b"}, RunningMonPods(pods, "rook-ceph"))
	require.Empty(t, RunningMonPods(pods[:1], "rook-ceph"))
}

// The monitors' ConfigMap and Secret carry Rook's disaster-protection
// finalizer: the write scope admits its removal from those two objects by name
// and in the one retirement shape, and nothing else of a ConfigMap or Secret
// (docs/specs/cluster-retirement.md, D1 and criterion 11).
func TestRetirementMonitorObjectFinalizerScope(t *testing.T) {
	scope := CommandScope{AgentNamespace: "cefiro-storage-agent"}
	good := RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: RookDisasterProtectionFinalizer})
	for _, tc := range []struct{ kind, name string }{{"ConfigMap", "rook-ceph-mon-endpoints"}, {"Secret", "rook-ceph-mon"}} {
		t.Run("admitted "+tc.kind, func(t *testing.T) {
			require.NoError(t, ValidateCommandScope(retirementPatchCommand(coreGroup, tc.kind, "rook-ceph-b", tc.name, "json", good), scope))
			require.NoError(t, ValidateCommandScope(retirementPatchCommand(coreGroup, tc.kind, "rook-ceph-b", tc.name, "json", good), CommandScope{}))
			removal, parsed := ParseRetirementFinalizerPatch(coreGroup, tc.kind, tc.name, "json", good)
			require.True(t, parsed)
			require.Equal(t, RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: RookDisasterProtectionFinalizer}, removal)
		})
	}
	noUID := EncodeJSONPatch([]JSONPatchOperation{
		{Op: "test", Path: "/metadata/finalizers/0", Value: []byte(`"` + RookDisasterProtectionFinalizer + `"`)},
		{Op: "remove", Path: "/metadata/finalizers/0"}})
	for name, tc := range map[string]struct {
		kind, namespace, object, patchType, patch string
	}{
		"another ConfigMap":                    {"ConfigMap", "rook-ceph-b", "rook-ceph-operator-config", "json", good},
		"another Secret":                       {"Secret", "rook-ceph-b", "rook-csi-rbd-node", "json", good},
		"the Rook finalizer on the Secret":     {"Secret", "rook-ceph-b", "rook-ceph-mon", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "cephcluster.ceph.rook.io"})},
		"a claim's finalizer on the ConfigMap": {"ConfigMap", "rook-ceph-b", "rook-ceph-mon-endpoints", "json", RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: "objectbucket.io/finalizer"})},
		"a merge patch of the Secret":          {"Secret", "rook-ceph-b", "rook-ceph-mon", "merge", `{"metadata":{"finalizers":null}}`},
		"a merge patch of the ConfigMap":       {"ConfigMap", "rook-ceph-b", "rook-ceph-mon-endpoints", "merge", `{"metadata":{"finalizers":null}}`},
		"a patch without the uid test":         {"Secret", "rook-ceph-b", "rook-ceph-mon", "json", noUID},
		"the agent's own namespace":            {"Secret", "cefiro-storage-agent", "rook-ceph-mon", "json", good},
		"a system namespace":                   {"ConfigMap", "kube-system", "rook-ceph-mon-endpoints", "json", good},
		"a Secret's data":                      {"Secret", "rook-ceph-b", "rook-ceph-mon", "json", `[{"op":"replace","path":"/data","value":{}}]`},
	} {
		t.Run("refused "+name, func(t *testing.T) {
			require.ErrorIs(t, ValidateCommandScope(retirementPatchCommand(coreGroup, tc.kind, tc.namespace, tc.object, tc.patchType, tc.patch), scope), ErrOutsideCommandScope)
		})
	}
}

// A bound claim's ConfigMap and Secret are named after the claim in the
// claim's namespace: no write reaches them, with either finalizer (D7).
func TestRetirementFinalizerPatchRefusesACompanionOfABoundClaim(t *testing.T) {
	scope := CommandScope{AgentNamespace: "cefiro-storage-agent"}
	for _, finalizer := range []string{"objectbucket.io/finalizer", RookDisasterProtectionFinalizer} {
		patch := RetirementFinalizerPatch(RetirementFinalizerRemoval{UID: "uid-1", Index: 0, Finalizer: finalizer})
		for _, kind := range []string{"ConfigMap", "Secret"} {
			require.ErrorIs(t, ValidateCommandScope(retirementPatchCommand(coreGroup, kind, "lab-workloads", "lab-bucket-a", "json", patch), scope), ErrOutsideCommandScope, kind+" "+finalizer)
		}
	}
}

func TestMonitorSecretProbeIsTheOneSecretRead(t *testing.T) {
	scope := CommandScope{AgentNamespace: "cefiro-storage-agent"}
	require.True(t, MonitorSecretProbe("", "Secret", "rook-ceph-b", "rook-ceph-mon", scope))
	for name, args := range map[string][4]string{
		"another Secret": {"", "Secret", "rook-ceph-b", "rook-csi-rbd-node"}, "no name": {"", "Secret", "rook-ceph-b", ""},
		"no namespace": {"", "Secret", "", "rook-ceph-mon"}, "the agent's namespace": {"", "Secret", "cefiro-storage-agent", "rook-ceph-mon"},
		"a system namespace": {"", "Secret", "kube-system", "rook-ceph-mon"}, "a ConfigMap": {"", "ConfigMap", "rook-ceph-b", "rook-ceph-mon"},
	} {
		require.False(t, MonitorSecretProbe(args[0], args[1], args[2], args[3], scope), name)
	}
}

// The ceph-csi-operator objects Rook made for a cluster are attributed by the
// cluster's name and its monitors together (D6).
func TestCSIConnectionOfCluster(t *testing.T) {
	connection := func(name string, monitors ...any) map[string]any {
		return map[string]any{"metadata": map[string]any{"name": name, "namespace": "rook-ceph"}, "spec": map[string]any{"monitors": monitors}}
	}
	endpoints := "a=10.0.0.1:6789,b=[fd00::2]:6789"
	for name, tc := range map[string]struct {
		connection map[string]any
		endpoints  string
		want       bool
	}{
		"its name and its monitors":       {connection("rook-ceph-b", "10.0.0.1:3300", "[fd00::2]:3300"), endpoints, true},
		"a name with foreign monitors":    {connection("rook-ceph-b", "10.0.0.1:3300", "10.9.9.9:3300"), endpoints, false},
		"its monitors under another name": {connection("hand-made", "10.0.0.1:3300"), endpoints, false},
		"no monitors":                     {connection("rook-ceph-b"), endpoints, false},
		"no endpoints":                    {connection("rook-ceph-b", "10.0.0.1:3300"), "", false},
		"a bare host":                     {connection("rook-ceph-b", "10.0.0.1"), endpoints, true},
	} {
		require.Equal(t, tc.want, CSIConnectionOfCluster(tc.connection, "rook-ceph-b", tc.endpoints), name)
	}
	profile := map[string]any{"metadata": map[string]any{"name": "p", "namespace": "rook-ceph"}, "spec": map[string]any{"cephConnectionRef": map[string]any{"name": "rook-ceph-b"}}}
	require.True(t, CSIProfileOfConnection(profile, connection("rook-ceph-b")))
	profile["metadata"].(map[string]any)["namespace"] = "other"
	require.False(t, CSIProfileOfConnection(profile, connection("rook-ceph-b")), "another namespace")
	volume := map[string]any{"spec": map[string]any{"csi": map[string]any{"driver": "rook-ceph.rbd.csi.ceph.com", "volumeAttributes": map[string]any{"clusterID": "p"}}}}
	require.True(t, CSIVolumeNamesProfile(volume, "p"))
	require.False(t, CSIVolumeNamesProfile(volume, "q"))
	volume["spec"].(map[string]any)["csi"].(map[string]any)["driver"] = "example.com/other"
	require.False(t, CSIVolumeNamesProfile(volume, "p"), "a driver that is not ceph-csi")
}

// The guarded delete of a CephConnection and a ClientProfile is admitted for
// the retirement only: never forced, never by name, never in a reserved
// namespace, and a ClientProfileMapping never (D6).
func TestRetirementDeleteScopeAdmitsTheCSIObjectsOfACluster(t *testing.T) {
	scope := CommandScope{AgentNamespace: "cefiro-storage-agent"}
	guarded := func(kind, namespace string, force bool) *v1.Command {
		return &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource: &v1.DeleteResourceRequest{Group: csiGroup, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: "rook-ceph-b", Force: force}, ExpectedUid: "uid-1"}}}
	}
	for _, kind := range []string{"CephConnection", "ClientProfile"} {
		require.NoError(t, ValidateCommandScope(guarded(kind, "rook-ceph", false), scope), kind)
		require.True(t, RetirementGatedDelete(csiGroup, kind), kind)
		require.True(t, RetirementCSIKind(csiGroup, kind), kind)
		require.Error(t, ValidateCommandScope(guarded(kind, "kube-system", false), scope), kind+" in a reserved namespace")
		require.Error(t, ValidateCommandScope(guarded(kind, "rook-ceph", true), scope), kind+" forced")
		require.False(t, guardedDeleteKinds[groupKind{csiGroup, kind}], kind+" has no delete route")
	}
	require.Error(t, ValidateCommandScope(guarded("ClientProfileMapping", "rook-ceph", false), scope))
	require.False(t, RetirementCSIKind(csiGroup, "ClientProfileMapping"))
	require.False(t, RetirementCSIKind(csiGroup, "Driver"))
}
