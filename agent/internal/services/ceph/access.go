package ceph

import (
	"slices"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/capacity"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The Kubernetes reads that give the manager each namespace's connection
// material. Each selects a single object by name (or Rook's daemon label) so
// a watch never streams a whole namespace's Secrets or ConfigMaps.
var (
	cephClusterGVK = schema.GroupVersionKind{Group: rookCephAPIGroup, Version: "v1", Kind: "CephCluster"}
	secretGVK      = schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Secret"}
	configMapGVK   = schema.GroupVersionKind{Group: "", Version: "v1", Kind: "ConfigMap"}
	podGVK         = schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}
)

const (
	monSecretName        = "rook-ceph-mon"
	monEndpointsName     = "rook-ceph-mon-endpoints"
	monSecretSelector    = "metadata.name=" + monSecretName
	monEndpointsSelector = "metadata.name=" + monEndpointsName
	daemonPodSelector    = "rook_cluster"
)

// RequiredAccess is the Kubernetes access the Ceph connection manager and the
// state collector read with, for the pre-flight
// (docs/specs/agent-connection.md, criterion 29): CephClusters in every
// namespace, and per Rook namespace the rook-ceph-mon Secret, the
// rook-ceph-mon-endpoints ConfigMap and the daemon Pods, plus the capacity
// census. The Secret is reviewed by name, as the chart grants it; the watch
// alone needs only watch, and get and list keep the named probe the
// pre-flight always made. All of it is required: without it Ceph stays idle.
// With cephNamespaces (AGENT_CEPH_NAMESPACES, from the chart's
// rbac.cephNamespaces) the Secret is reviewed in each of those namespaces,
// where the chart's Role grants it, instead of in every namespace
// (docs/specs/agent-connection.md, criterion 92).
func RequiredAccess(cephNamespaces []string) []kube.Access {
	secret := kube.ReadAccess(secretGVK, monSecretSelector, false, "get", "list", "watch")
	if len(cephNamespaces) > 0 {
		perNamespace := make([]kube.Access, 0, len(secret)*len(cephNamespaces))
		for _, ns := range cephNamespaces {
			for _, a := range secret {
				a.Namespace = ns
				perNamespace = append(perNamespace, a)
			}
		}
		secret = perNamespace
	}
	return slices.Concat(
		kube.ReadAccess(cephClusterGVK, "", false, "list", "watch"),
		secret,
		kube.ReadAccess(configMapGVK, monEndpointsSelector, false, "list", "watch"),
		kube.ReadAccess(podGVK, "", false, "list", "watch"),
		capacity.StorageAccess(),
	)
}
