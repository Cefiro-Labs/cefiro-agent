package handlers

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func newDeleteReq() *pb.DeleteResourceRequest {
	return &pb.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: "ns", Name: "pvc"}
}

// A delete that left the object in Terminating must report still_exists=true so
// the API skips the optimistic row prune (otherwise the row vanishes then
// reappears on the next scan).
func TestHandleDeleteResource_StillExistsWhenTerminating(t *testing.T) {
	base := new(MockResourceManager)
	base.On("DeleteResource", mock.Anything, mock.Anything, "ns", "pvc").Return(nil)
	base.On("ResourceExists", mock.Anything, mock.Anything, "ns", "pvc").Return(true, nil)

	res := HandleDeleteResource(context.Background(), "cmd1", base, newDeleteReq()).GetDeleteResourceResponse()

	assert.True(t, res.GetStillExists())
	assert.Empty(t, res.GetError())
}

// A FAILED existence read is not proof the object is gone. still_exists=false is
// what makes the API call PruneResourceRow, so it must fail CLOSED: an extra
// non-prune only delays cleanup to the next scan, while a wrong prune deletes
// the row of a live object (a PVC held by pvc-protection).
func TestHandleDeleteResource_UnconfirmedReadDoesNotPrune(t *testing.T) {
	base := new(MockResourceManager)
	base.On("DeleteResource", mock.Anything, mock.Anything, "ns", "pvc").Return(nil)
	base.On("ResourceExists", mock.Anything, mock.Anything, "ns", "pvc").
		Return(false, errors.New("etcdserver: request timed out"))

	res := HandleDeleteResource(context.Background(), "cmd1", base, newDeleteReq()).GetDeleteResourceResponse()

	assert.True(t, res.GetStillExists())
	assert.Empty(t, res.GetError(), "the delete itself succeeded; only the confirmation failed")
	assert.Contains(t, res.GetMessage(), "could not be confirmed")
}

// A delete that actually removed the object reports still_exists=false so the
// API prunes the row immediately.
func TestHandleDeleteResource_GoneAfterDelete(t *testing.T) {
	base := new(MockResourceManager)
	base.On("DeleteResource", mock.Anything, mock.Anything, "ns", "pvc").Return(nil)
	base.On("ResourceExists", mock.Anything, mock.Anything, "ns", "pvc").Return(false, nil)

	res := HandleDeleteResource(context.Background(), "cmd1", base, newDeleteReq()).GetDeleteResourceResponse()

	assert.False(t, res.GetStillExists())
	assert.Empty(t, res.GetError())
}

// A name-only delete cannot force: stripping finalizers by name could hit a
// replacement created after the caller looked. It is refused before any call.
func TestHandleDeleteResource_NameOnlyForceIsRefused(t *testing.T) {
	base := new(MockResourceManager)

	req := newDeleteReq()
	req.Force = true
	result := HandleDeleteResource(context.Background(), "cmd1", base, req)

	assert.Contains(t, result.GetDeleteResourceResponse().GetError(), "guarded delete")
	assert.True(t, result.MutationNotStarted)
	base.AssertNotCalled(t, "DeleteResource", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	base.AssertNotCalled(t, "ResourceExists", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

// A guarded delete whose precondition fails returns the conflict; it never
// falls back to a name-only delete (docs/specs/kubernetes-writes.md,
// criterion 7).
func TestGuardedDeleteNeverFallsBackToLegacy(t *testing.T) {
	base := new(MockResourceManager)
	base.On("DeleteResourceIfUID", mock.Anything, mock.Anything, "ns", "pvc", "observed-uid", "", false).
		Return(k8serrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, "pvc", errors.New("object replaced"))).Once()
	req := &pb.GuardedDeleteResourceRequest{Resource: newDeleteReq(), ExpectedUid: "observed-uid"}
	res := HandleGuardedDeleteResource(context.Background(), "guarded", base, req).GetDeleteResourceResponse()
	assert.NotEmpty(t, res.GetError())
	assert.True(t, res.GetPreconditionFailed())
	base.AssertExpectations(t)
	base.AssertNotCalled(t, "DeleteResource", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

func TestGuardedDeletePreservesPreconditionConflict(t *testing.T) {
	rm := new(MockResourceManager)
	rm.On("DeleteResourceIfUID", mock.Anything, schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}, "ns", "pvc", "observed", "17", false).
		Return(k8serrors.NewConflict(schema.GroupResource{Resource: "PersistentVolumeClaim"}, "pvc", errors.New("object replaced"))).Once()
	result := HandleGuardedDeleteResource(context.Background(), "guarded", rm, &pb.GuardedDeleteResourceRequest{Resource: newDeleteReq(), ExpectedUid: "observed", ExpectedResourceVersion: "17"}).GetDeleteResourceResponse()
	rm.AssertExpectations(t)
	assert.True(t, result.GetPreconditionFailed())
	assert.NotEmpty(t, result.GetError())
	rm.AssertNotCalled(t, "ResourceExists", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

// A guarded delete of a Rook object whose live copy carries the force-deletion
// annotation is refused by the real resource manager before any DELETE. The
// answer is precondition_failed and mutation_not_started: the object changed
// since the inventory recorded it (the API refuses a stored copy that carries
// the annotation before it sends anything, so only an annotation set after the
// last scan reaches the agent), and nothing was deleted. The error text names
// the annotation (docs/specs/rados-namespaces-and-subvolume-groups.md,
// criterion 72).
func TestGuardedDeleteOfAForceAnnotatedRookObjectAnswersPreconditionFailed(t *testing.T) {
	live := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ceph.rook.io/v1", "kind": "CephBlockPoolRadosNamespace",
		"metadata": map[string]interface{}{
			"name": "tenant", "namespace": "rook-ceph", "uid": "u1",
			"annotations": map[string]interface{}{"rook.io/force-deletion": "true"},
		},
	}}
	client := fake.NewSimpleDynamicClient(scheme.Scheme, live)
	mapper := func(schema.GroupVersionKind) (*meta.RESTMapping, error) {
		return &meta.RESTMapping{Resource: schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephblockpoolradosnamespaces"}, Scope: meta.RESTScopeNamespace}, nil
	}
	rm, err := kube.NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), mapper, slog.New(slog.NewTextHandler(io.Discard, nil)))
	assert.NoError(t, err)

	result := HandleGuardedDeleteResource(context.Background(), "annotated", rm, &pb.GuardedDeleteResourceRequest{
		Resource:    &pb.DeleteResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBlockPoolRadosNamespace", Namespace: "rook-ceph", Name: "tenant"},
		ExpectedUid: "u1",
	})
	response := result.GetDeleteResourceResponse()
	assert.True(t, response.GetPreconditionFailed())
	assert.True(t, result.GetMutationNotStarted(), "nothing was sent")
	assert.Contains(t, response.GetError(), "rook.io/force-deletion")
	for _, action := range client.Actions() {
		assert.NotEqual(t, "delete", action.GetVerb(), "the object is not deleted")
	}
}
