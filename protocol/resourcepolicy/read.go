// Package resourcepolicy defines capabilities shared by the API and agent.
package resourcepolicy

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// ErrOutsideReadScope marks an on-demand read no command may make: a list of
// a namespace-scoped kind (NamespaceScopedRead) across every namespace or in a
// reserved one, or a reclaim policy lookup of a claim in a reserved namespace
// (docs/specs/agent-data-scope.md, On-demand reads). Nothing is read.
var ErrOutsideReadScope = errors.New("outside the agent's read scope")

// CanRead permits only resource kinds used by Cefiro's inventory and wizards.
// In particular, neither credentials nor arbitrary extension resources belong
// to the generic monitoring capability. Match canonical kinds, never aliases.
// The agent chart lets the agent list every kind here
// (docs/specs/agent-connection.md, criterion 60): a kind its RBAC does not
// grant would pass this check and then fail with Forbidden.
func CanRead(group, version, kind string) bool {
	if !validVersion(version) {
		return false
	}
	kinds, ok := readable[group]
	if !ok {
		return false
	}
	_, ok = kinds[kind]
	return ok
}

func kinds(names ...string) map[string]struct{} {
	m := make(map[string]struct{}, len(names))
	for _, name := range names {
		m[name] = struct{}{}
	}
	return m
}

var readable = map[string]map[string]struct{}{
	"":                             kinds("Pod", "ReplicationController", "Namespace", "Node", "ConfigMap", "Service", "Endpoints", "Event", "ServiceAccount", "PersistentVolume", agentwire.PersistentVolumeClaimKind),
	"apps":                         kinds("Deployment", "DaemonSet", "StatefulSet", "ReplicaSet"),
	"batch":                        kinds("Job", "CronJob"),
	"policy":                       kinds("PodDisruptionBudget"),
	"storage.k8s.io":               kinds(agentwire.StorageClassKind, agentwire.CSIDriverKind),
	"rbac.authorization.k8s.io":    kinds("Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding"),
	"apiextensions.k8s.io":         kinds("CustomResourceDefinition"),
	"snapshot.storage.k8s.io":      kinds(agentwire.VolumeSnapshotKind, agentwire.VolumeSnapshotClassKind, agentwire.VolumeSnapshotContentKind),
	"groupsnapshot.storage.k8s.io": kinds(agentwire.VolumeGroupSnapshotKind, agentwire.VolumeGroupSnapshotClassKind, agentwire.VolumeGroupSnapshotContentKind),
	"ceph.rook.io":                 kinds(agentwire.CephClusterKind, agentwire.CephBlockPoolKind, agentwire.CephFilesystemKind, agentwire.CephObjectStoreKind, agentwire.CephObjectStoreUserKind, agentwire.CephBlockPoolRadosNamespaceKind, agentwire.CephFilesystemSubVolumeGroupKind, agentwire.CephClientKind, agentwire.CephRBDMirrorKind, agentwire.CephFilesystemMirrorKind, "CephNFS", agentwire.CephBucketTopicKind, agentwire.CephBucketNotificationKind, agentwire.CephObjectRealmKind, agentwire.CephObjectZoneGroupKind, agentwire.CephObjectZoneKind, agentwire.CephObjectStoreAccountKind, agentwire.CephCOSIDriverKind),
	"objectbucket.io":              kinds(agentwire.ObjectBucketClaimKind, agentwire.ObjectBucketKind),
	"objectstorage.k8s.io":         kinds("BucketClaim", "Bucket", "BucketAccess", "BucketClass", "BucketAccessClass"),
	"csi.ceph.io":                  kinds("Driver", "OperatorConfig", agentwire.CephConnectionKind, agentwire.ClientProfileKind),
}

// scopedReads are the kinds whose on-demand reads the namespace bounds: their
// objects carry a Pod's spec (literal environment values among it), a
// ConfigMap's data or an Event's message. The agent reads them only in the
// namespaces it tracks or holds Ceph-backed claims in, never across every
// namespace, in a Kubernetes system namespace or in its own. The workload
// controllers carry the same pod template, literal values included, and are
// not bounded: OD-P2 (b) bounds these three kinds only, and the snapshot
// wizards' pipeline check and the operator and CSI views list Deployments
// across namespaces (docs/specs/agent-data-scope.md, Out of scope).
var scopedReads = map[string]map[string]struct{}{
	"": kinds("Pod", "ConfigMap", "Event"),
}

// NamespaceScopedRead reports whether an on-demand read of group and kind is
// bounded by namespace (scopedReads).
func NamespaceScopedRead(group, kind string) bool {
	_, ok := scopedReads[group][kind]
	return ok
}

// ExistenceProbe is the list request that asks whether the object of kind
// named name exists in namespace (docs/specs/agent-data-scope.md, criterion
// 16). exact_name lists only that object and the agent answers its identity
// alone, so a Pod, ConfigMap or Event may be probed in a namespace outside the
// agent's read scope, though never in a reserved one or across every
// namespace (ValidateReadScope). An agent older than the field ignores it and
// answers the namespace's whole list, which holds the object when it exists.
func ExistenceProbe(group, version, kind, namespace, name string) *v1.ListResourcesRequest {
	return &v1.ListResourcesRequest{Group: group, ApiVersion: version, Kind: kind, Namespace: namespace, ExactName: name}
}

// ValidateReadScope refuses, before any read, an on-demand read that no
// command may make whatever the agent tracks: a list (list_resources,
// list_resource_page) of a namespace-scoped kind across every namespace or in
// a reserved namespace (scope.ReservedNamespace), and a reclaim policy lookup
// of a claim in a reserved namespace. Every other payload passes. The API
// calls it before dispatch with an empty scope; the agent also bounds those
// reads to the namespaces it tracks and holds Ceph-backed claims in, which
// only it knows. Reclaim policy is a read, not a write: it was bounded by the
// write scope's namespace rule before, which refused it with a write's error.
func ValidateReadScope(cmd *v1.Command, scope CommandScope) error {
	switch payload := cmd.GetPayload().(type) {
	case *v1.Command_ListResourcesRequest:
		return validateListScope(payload.ListResourcesRequest, scope)
	case *v1.Command_ListResourcePageRequest:
		return validateListScope(payload.ListResourcePageRequest, scope)
	case *v1.Command_VolumeReclaimPolicyRequest:
		if namespace := payload.VolumeReclaimPolicyRequest.GetNamespace(); scope.ReservedNamespace(namespace) {
			return fmt.Errorf("claim namespace %q is reserved: %w", namespace, ErrOutsideReadScope)
		}
	}
	return nil
}

func validateListScope(req *v1.ListResourcesRequest, scope CommandScope) error {
	if !NamespaceScopedRead(req.GetGroup(), req.GetKind()) {
		return nil
	}
	switch namespace := req.GetNamespace(); {
	case namespace == "":
		return fmt.Errorf("%s across every namespace: %w", req.GetKind(), ErrOutsideReadScope)
	case scope.ReservedNamespace(namespace):
		return fmt.Errorf("%s in reserved namespace %q: %w", req.GetKind(), namespace, ErrOutsideReadScope)
	}
	return nil
}

// WithoutObjectBucketAuthentication returns obj without spec.authentication
// when obj is an ObjectBucket of objectbucket.io (or one that names no
// apiVersion), which holds the credentials
// of the bucket's owner in some provisioners (docs/specs/agent-data-scope.md,
// criterion 24). It copies the maps it changes and never mutates obj, which
// can be shared with an informer cache or a lister; any other object, and an
// ObjectBucket without the field, comes back as it is with false.
func WithoutObjectBucketAuthentication(obj map[string]interface{}) (map[string]interface{}, bool) {
	if obj["kind"] != agentwire.ObjectBucketKind {
		return obj, false
	}
	if apiVersion, _ := obj["apiVersion"].(string); apiVersion != "" && !strings.HasPrefix(apiVersion, "objectbucket.io/") {
		return obj, false
	}
	spec, ok := obj["spec"].(map[string]interface{})
	if !ok {
		return obj, false
	}
	if _, has := spec["authentication"]; !has {
		return obj, false
	}
	trimmed := make(map[string]interface{}, len(spec))
	for k, v := range spec {
		if k != "authentication" {
			trimmed[k] = v
		}
	}
	out := make(map[string]interface{}, len(obj))
	for k, v := range obj {
		out[k] = v
	}
	out["spec"] = trimmed
	return out, true
}

// topicEndpointProtocols are the spec.endpoint children of a CephBucketTopic
// that carry a uri.
var topicEndpointProtocols = []string{"http", "amqp", "kafka"}

// WithoutBucketTopicUserinfo returns obj with the userinfo removed from
// spec.endpoint.http.uri, spec.endpoint.amqp.uri and spec.endpoint.kafka.uri
// when obj is a CephBucketTopic of ceph.rook.io (or one that names no
// apiVersion), because a broker or webhook URI may carry user:password@
// (docs/specs/object-storage.md, criterion 135). The scheme, host, port, path
// and query stay. A URI that does not parse, or parses without a host (so its
// userinfo could hide in an opaque part), becomes "", never shipped as it is.
// It copies the maps it changes and never mutates obj; any other object, and
// a topic whose URIs carry no userinfo, comes back as it is with false.
func WithoutBucketTopicUserinfo(obj map[string]interface{}) (map[string]interface{}, bool) {
	if obj["kind"] != agentwire.CephBucketTopicKind {
		return obj, false
	}
	if apiVersion, _ := obj["apiVersion"].(string); apiVersion != "" && !strings.HasPrefix(apiVersion, "ceph.rook.io/") {
		return obj, false
	}
	spec, _ := obj["spec"].(map[string]interface{})
	endpoint, _ := spec["endpoint"].(map[string]interface{})
	var newEndpoint map[string]interface{}
	for _, proto := range topicEndpointProtocols {
		cfg, ok := endpoint[proto].(map[string]interface{})
		if !ok {
			continue
		}
		raw, ok := cfg["uri"].(string)
		if !ok {
			continue
		}
		clean, changed := stripURIUserinfo(raw)
		if !changed {
			continue
		}
		if newEndpoint == nil {
			newEndpoint = make(map[string]interface{}, len(endpoint))
			for k, v := range endpoint {
				newEndpoint[k] = v
			}
		}
		newCfg := make(map[string]interface{}, len(cfg))
		for k, v := range cfg {
			newCfg[k] = v
		}
		newCfg["uri"] = clean
		newEndpoint[proto] = newCfg
	}
	if newEndpoint == nil {
		return obj, false
	}
	newSpec := make(map[string]interface{}, len(spec))
	for k, v := range spec {
		newSpec[k] = v
	}
	newSpec["endpoint"] = newEndpoint
	out := make(map[string]interface{}, len(obj))
	for k, v := range obj {
		out[k] = v
	}
	out["spec"] = newSpec
	return out, true
}

// WithoutMultisiteUserinfo removes endpoint credentials before a Rook realm or zone leaves the agent.
func WithoutMultisiteUserinfo(obj map[string]any) (map[string]any, bool) {
	if obj["kind"] != agentwire.CephObjectZoneKind {
		return WithoutRealmPullUserinfo(obj)
	}
	if version, _ := obj["apiVersion"].(string); version != "" && !strings.HasPrefix(version, "ceph.rook.io/") {
		return obj, false
	}
	spec, _ := obj["spec"].(map[string]any)
	values, ok := spec["customEndpoints"].([]any)
	if !ok {
		return obj, false
	}
	var cleaned []any
	for index, value := range values {
		raw, ok := value.(string)
		clean, changed := stripURIUserinfo(raw)
		if cleaned == nil && (changed || !ok || clean == "") {
			cleaned = append(make([]any, 0, len(values)), values[:index]...)
		}
		if cleaned != nil && clean != "" {
			cleaned = append(cleaned, clean)
		}
	}
	if cleaned == nil {
		return obj, false
	}
	newSpec := maps.Clone(spec)
	newSpec["customEndpoints"] = cleaned
	out := maps.Clone(obj)
	out["spec"] = newSpec
	return out, true
}

// WithoutRealmPullUserinfo returns obj with the userinfo removed from spec.pull.endpoint when obj is a
// CephObjectRealm of ceph.rook.io (or one that names no apiVersion), by the same rule as a topic's URIs
// (docs/specs/agent-data-scope.md, the multisite read and the realm's endpoint): a realm row, its detail and
// its Events never carry a credential. It copies the maps it changes and never mutates obj; any other object,
// and a realm whose endpoint carries none, comes back as it is with false.
func WithoutRealmPullUserinfo(obj map[string]interface{}) (map[string]interface{}, bool) {
	if obj["kind"] != agentwire.CephObjectRealmKind {
		return obj, false
	}
	if apiVersion, _ := obj["apiVersion"].(string); apiVersion != "" && !strings.HasPrefix(apiVersion, "ceph.rook.io/") {
		return obj, false
	}
	spec, _ := obj["spec"].(map[string]interface{})
	pull, _ := spec["pull"].(map[string]interface{})
	raw, ok := pull["endpoint"].(string)
	if !ok {
		return obj, false
	}
	clean, changed := stripURIUserinfo(raw)
	if !changed {
		return obj, false
	}
	newPull := make(map[string]interface{}, len(pull))
	for k, v := range pull {
		newPull[k] = v
	}
	newPull["endpoint"] = clean
	newSpec := make(map[string]interface{}, len(spec))
	for k, v := range spec {
		newSpec[k] = v
	}
	newSpec["pull"] = newPull
	out := make(map[string]interface{}, len(obj))
	for k, v := range obj {
		out[k] = v
	}
	out["spec"] = newSpec
	return out, true
}

// StripURIUserinfo is the one rule that removes the userinfo of a topic endpoint
// URI (criterion 135): the agent applies it before the URI leaves the cluster,
// and the API applies the same function wherever it serves one. A URI with no
// host or an opaque part (user:secret@host:80 parses as scheme "user"), or one
// that does not parse, becomes "", never the raw string.
func StripURIUserinfo(raw string) string {
	clean, _ := stripURIUserinfo(raw)
	return clean
}

// stripURIUserinfo removes the userinfo of one URI; false when the URI is
// empty or carries none.
func stripURIUserinfo(raw string) (string, bool) {
	if raw == "" {
		return raw, false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.Opaque != "" {
		return "", true
	}
	if u.User == nil {
		return raw, false
	}
	u.User = nil
	return u.String(), true
}

// CanReadAdminOpsSecret is the one Secret read the agent makes: the Secret Rook
// writes for the admin operations user of store, in the agent's own namespace.
// It admits a read only when the agent namespace is known, the namespace is the
// agent's and the name is exactly rook-ceph-object-user-<store>-<store>-cefiro-admin
// for a store that is a DNS-1123 label of at most 63 characters; every other
// read, the agent's own credentials Secret included, is refused. CanRead still
// admits no Secret kind (docs/specs/rgw-admin-operations.md, criterion 8).
func CanReadAdminOpsSecret(namespace, name, store, agentNamespace string) bool {
	if agentNamespace == "" || namespace != agentNamespace {
		return false
	}
	if !dns1123Label(store) {
		return false
	}
	return name == rgwadmin.AdminSecretName(store)
}

func dns1123Label(v string) bool {
	if v == "" || len(v) > 63 || v[0] == '-' || v[len(v)-1] == '-' {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}
