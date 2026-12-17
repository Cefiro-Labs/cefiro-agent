package rgwadmin

import (
	"context"
	"errors"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
)

// Kube is the executor's whole view of Kubernetes: live list reads of the
// Rook kinds and one Secret get.
type Kube interface {
	// List reads the live objects of a kind; namespace "" lists every namespace.
	List(ctx context.Context, gvk schema.GroupVersionKind, namespace, fieldSelector string) ([]unstructured.Unstructured, error)
	// GetSecret reads one Secret's data.
	GetSecret(ctx context.Context, namespace, name string) (map[string][]byte, error)
}

var (
	gvkStore     = schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephObjectStore"}
	gvkStoreUser = schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephObjectStoreUser"}
	gvkObjectBkt = schema.GroupVersionKind{Group: "objectbucket.io", Version: "v1alpha1", Kind: "ObjectBucket"}
	// gvkCOSIBucket is the COSI Bucket (cluster-scoped), in the version the agent's full scan lists.
	gvkCOSIBucket = schema.GroupVersionKind{Group: "objectstorage.k8s.io", Version: "v1alpha1", Kind: "Bucket"}
	errNotAList   = errors.New("kubernetes access is not configured")
	errListFailed = errors.New("list failed")
	maxListedKind = int64(5000)
)

type clusterKube struct {
	lister kube.ResourceLister
	typed  kubernetes.Interface
}

// NewKube adapts the agent's resource lister and typed client.
func NewKube(lister kube.ResourceLister, typed kubernetes.Interface) Kube {
	return &clusterKube{lister: lister, typed: typed}
}

func (k *clusterKube) List(ctx context.Context, gvk schema.GroupVersionKind, namespace, fieldSelector string) ([]unstructured.Unstructured, error) {
	if k.lister == nil {
		return nil, errNotAList
	}
	list, err := k.lister.ListResources(ctx, gvk, kube.ListOptions{Namespace: namespace, FieldSelector: fieldSelector, Limit: maxListedKind})
	if err != nil {
		// A kind whose CRD is confirmed absent (a cluster without COSI) holds no object; an unconfirmed absence,
		// like every other failure, fails the list so the caller refuses.
		var missing *kube.CRDNotFoundError
		if errors.As(err, &missing) {
			if confirmer, ok := k.lister.(kube.KindAbsenceConfirmer); ok && kube.ConfirmAbsent(ctx, confirmer, gvk) == nil {
				return nil, nil
			}
		}
		return nil, errListFailed
	}
	return list.Items, nil
}

func (k *clusterKube) GetSecret(ctx context.Context, namespace, name string) (map[string][]byte, error) {
	if k.typed == nil {
		return nil, errNotAList
	}
	var secret *corev1.Secret
	secret, err := k.typed.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, errors.New("secret not readable")
	}
	return secret.Data, nil
}
