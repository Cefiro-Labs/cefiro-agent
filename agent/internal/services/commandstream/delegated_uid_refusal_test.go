package commandstream

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// docs/specs/partition-delegation.md, criterion 31, agent half in CI: the team's merge patch names the recorded UID
// (metadata.uid) and reaches the Kubernetes client with it intact, and the API server's refusal of a replaced object
// (Invalid, or Conflict) comes back as the update response's error with mutation_not_started set, which is what lets
// the API release the reservation as a confirmed rejection. The envtest (delegated_uid_envtest_test.go) proves the same
// against a real API server.
func TestATeamPatchNamingAReplacedUIDIsAConfirmedRefusal(t *testing.T) {
	invalid := k8serrors.NewInvalid(schema.GroupKind{Group: "ceph.rook.io", Kind: "CephBlockPoolRadosNamespace"}, "ns1",
		field.ErrorList{field.Invalid(field.NewPath("metadata", "uid"), "A", "field is immutable")})
	conflict := k8serrors.NewConflict(schema.GroupResource{Group: "ceph.rook.io", Resource: "cephblockpoolradosnamespaces"}, "ns1",
		errors.New("Precondition failed: UID in precondition: A, UID in object meta: B"))
	for name, tc := range map[string]struct {
		group, kind, ns, patch string
		err                    error
		wantInError            string
	}{
		"a RADOS namespace, Invalid":  {"ceph.rook.io", "CephBlockPoolRadosNamespace", "team-a", `{"metadata":{"uid":"A"},"spec":{"mirroring":{"mode":"pool"}}}`, invalid, "metadata.uid"},
		"a bucket claim, Invalid":     {"objectbucket.io", "ObjectBucketClaim", "apps", `{"metadata":{"uid":"A"},"spec":{"bucketPolicy":"{}"}}`, invalid, "metadata.uid"},
		"a RADOS namespace, Conflict": {"ceph.rook.io", "CephBlockPoolRadosNamespace", "team-a", `{"metadata":{"uid":"A"},"spec":{"mirroring":{"mode":"pool"}}}`, conflict, "UID"},
	} {
		t.Run(name, func(t *testing.T) {
			spy := &effectSpy{patchErr: tc.err}
			d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), spy, nil, nil, newRunContext(context.Background())))
			d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
			result := d.dispatch(context.Background(), patchCommand("legacy", tc.group, tc.kind, tc.ns, "merge", tc.patch))

			sent := spy.sent()
			require.Len(t, sent, 1, "the patch reaches the Kubernetes client once")
			assert.Contains(t, sent[0], `"uid":"A"`, "the recorded UID is kept in the patch the client receives")
			response, ok := result.GetPayload().(*v1.CommandResult_UpdateResourceResponse)
			require.True(t, ok, "the answer is the update response: %v", result)
			assert.Contains(t, response.UpdateResourceResponse.GetError(), tc.wantInError)
			assert.True(t, result.GetMutationNotStarted(), "the refusal is a confirmed rejection")
		})
	}
}
