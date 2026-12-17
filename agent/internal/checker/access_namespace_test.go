package checker

import (
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
)

// Spec: docs/specs/agent-connection.md criterion 92. An access declared in a
// namespace is reviewed in that namespace, where the chart's Role grants it,
// and a denial there names the namespace.
func TestCheckAccessReviewsTheDeclaredNamespace(t *testing.T) {
	inRook := kube.Access{Verb: "watch", Resource: "secrets", Name: "rook-ceph-mon", Namespace: "rook-ceph"}
	sar := &roleSAR{}
	_, err := reviewWith(t, sar, []kube.Access{inRook})
	require.NoError(t, err)
	require.Equal(t, []authorizationv1.ResourceAttributes{{Verb: "watch", Resource: "secrets", Name: "rook-ceph-mon", Namespace: "rook-ceph"}}, sar.asked)

	denied := &roleSAR{denied: func(a authorizationv1.ResourceAttributes) bool { return a.Namespace == "rook-ceph" }}
	_, err = reviewWith(t, denied, []kube.Access{inRook})
	require.ErrorContains(t, err, "in namespace 'rook-ceph'")

	// The same access in two namespaces is two reviews.
	other := inRook
	other.Namespace = "ceph-two"
	require.Len(t, mergeAccess([]kube.Access{inRook, other, inRook}), 2)
}
