package mirroring

import (
	"context"
	"errors"
	"net/http"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

var poolGVR = schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephblockpools"}

const (
	poolAPIVersion = "ceph.rook.io/v1"
	poolKind       = "CephBlockPool"
	fieldManager   = "cefiro-storage-agent"
)

// refusedByServer reports whether err proves the API server did not apply the
// request: a client-error status other than a timeout. Anything else (a
// timeout, a server error, a broken connection) may have been applied.
func refusedByServer(err error) bool {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return false
	}
	code := int(status.Status().Code)
	return code >= 400 && code < 500 && code != http.StatusRequestTimeout
}

func (e *Executor) getPool(ctx context.Context, namespace, name string) (poolState, error) {
	obj, err := e.dynamic.Resource(poolGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return poolState{}, err
	}
	return readPool(obj), nil
}

func (e *Executor) patchPool(ctx context.Context, namespace, name string, patch []byte) error {
	_, err := e.dynamic.Resource(poolGVR).Namespace(namespace).Patch(ctx, name, types.JSONPatchType, patch, metav1.PatchOptions{FieldManager: fieldManager})
	return err
}

// deleteSecretByUID deletes the Secret only if it still has that UID. A Secret
// that is gone, or that has another UID (not the one this pairing made), is
// not an error: there is nothing of ours to delete.
func (e *Executor) deleteSecretByUID(ctx context.Context, namespace, name, uid string) error {
	u := types.UID(uid)
	err := e.kube.CoreV1().Secrets(namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &u}})
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return err
}

func peerSecret(namespace, name string, p poolState, req *v1.MirrorPeeringRequest, token []byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace,
			Labels: map[string]string{
				mirroring.LabelManagedBy:  mirroring.ManagedByValue,
				mirroring.LabelSourceFSID: req.GetSourceFsid(),
			},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: poolAPIVersion, Kind: poolKind, Name: p.Name, UID: types.UID(p.UID)}},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{mirroring.SecretKeyToken: token, mirroring.SecretKeyPool: []byte(req.GetPool())},
	}
}
