package checker

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
)

// declaredAccess is what cmd/server passes to New (preflightAccess): the
// access discovery and the Ceph connection manager read with, and the pod
// log reads.
func declaredAccess() []kube.Access {
	return append(append(eventbased.RequiredAccess(), ceph.RequiredAccess(nil)...), kube.PodLogAccess)
}

// roleSAR answers each review from a ClusterRole that lacks the denied
// access, and records what was reviewed.
type roleSAR struct {
	denied func(authorizationv1.ResourceAttributes) bool
	mu     sync.Mutex
	asked  []authorizationv1.ResourceAttributes
}

func (r *roleSAR) answer(review *authorizationv1.SelfSubjectAccessReview) error {
	attrs := *review.Spec.ResourceAttributes
	r.mu.Lock()
	r.asked = append(r.asked, attrs)
	r.mu.Unlock()
	review.Status.Allowed = r.denied == nil || !r.denied(attrs)
	return nil
}

func reviewWith(t *testing.T, sar *roleSAR, access []kube.Access) (string, error) {
	t.Helper()
	var logs bytes.Buffer
	c := New(slog.New(slog.NewTextHandler(&logs, nil)), &fakeK8sClient{a: ssarClient(sar.answer).AuthorizationV1()}, &fakeTM{}, config.APIConfig{}, access...)
	err := c.checkRbacPermissions(t.Context())
	return logs.String(), err
}

func deny(a kube.Access) func(authorizationv1.ResourceAttributes) bool {
	return func(r authorizationv1.ResourceAttributes) bool {
		return r.Verb == a.Verb && r.Group == a.Group && r.Resource == a.Resource && r.Subresource == a.Subresource && r.Name == a.Name
	}
}

// Spec: docs/specs/agent-connection.md, criterion 29. A ClusterRole trimmed
// below any required read (the hand-kept table missed watch on DaemonSets,
// among others) stops the agent at pre-flight with a permanent RBAC error,
// instead of passing and leaving every full scan partial.
func TestTrimmedClusterRoleFailsPreflightForRequiredKind(t *testing.T) {
	_, err := reviewWith(t, &roleSAR{}, declaredAccess())
	require.NoError(t, err, "the full grant passes")

	required := 0
	for _, a := range mergeAccess(declaredAccess()) {
		if a.Optional {
			continue
		}
		required++
		t.Run(accessString(a), func(t *testing.T) {
			_, err := reviewWith(t, &roleSAR{denied: deny(a)}, declaredAccess())
			require.Error(t, err)
			require.False(t, agenterrors.IsTransient(err), "%v", err)
			var denied *permissionDeniedError
			require.ErrorAs(t, err, &denied)
			require.Contains(t, err.Error(), "'"+a.Resource+"'")
		})
	}
	require.Positive(t, required)
	// The hand table's gap: DaemonSets are watched per Rook namespace.
	require.Contains(t, mergeAccess(declaredAccess()), kube.Access{Verb: "watch", Group: "apps", Resource: "daemonsets"})
}

// OD-H5 (b): a denied optional kind (snapshots, group snapshots, csi.ceph.io)
// does not stop the agent; pre-flight passes and warns, naming the access and
// that full scans stay partial until it is granted.
func TestOptionalKindDeniedWarns(t *testing.T) {
	var optional []kube.Access
	for _, a := range mergeAccess(declaredAccess()) {
		if a.Optional {
			optional = append(optional, a)
		}
	}
	require.NotEmpty(t, optional)
	for _, a := range optional {
		t.Run(accessString(a), func(t *testing.T) {
			logs, err := reviewWith(t, &roleSAR{denied: deny(a)}, declaredAccess())
			require.NoError(t, err)
			require.Contains(t, logs, "level=WARN")
			require.Contains(t, logs, accessString(a))
			if a.Degrades == "" {
				require.Contains(t, logs, "partial")
			} else {
				require.Contains(t, logs, a.Degrades)
			}
		})
	}
	logs, err := reviewWith(t, &roleSAR{denied: func(r authorizationv1.ResourceAttributes) bool {
		return strings.HasSuffix(r.Group, "snapshot.storage.k8s.io") || r.Group == "csi.ceph.io"
	}}, declaredAccess())
	require.NoError(t, err, "a role without any snapshot or CSI grant still starts")
	require.Contains(t, logs, "level=WARN")
	logs, _ = reviewWith(t, &roleSAR{}, declaredAccess())
	require.NotContains(t, logs, "level=WARN")
}

// Each declared access is reviewed once, in every namespace, by the name it
// declares; access one component requires and another declares optional is
// required.
func TestPreflightReviewsEachDeclaredAccessOnce(t *testing.T) {
	sar := &roleSAR{}
	_, err := reviewWith(t, sar, declaredAccess())
	require.NoError(t, err)
	seen := map[authorizationv1.ResourceAttributes]bool{}
	for _, attrs := range sar.asked {
		require.Empty(t, attrs.Namespace)
		require.False(t, seen[attrs], "%+v reviewed twice", attrs)
		seen[attrs] = true
	}
	require.Len(t, sar.asked, len(mergeAccess(declaredAccess())))
	require.Contains(t, sar.asked, authorizationv1.ResourceAttributes{Verb: "get", Resource: "secrets", Name: "rook-ceph-mon"})

	shared := kube.Access{Verb: "list", Resource: "pods"}
	optional := shared
	optional.Optional = true
	require.Equal(t, []kube.Access{shared}, mergeAccess([]kube.Access{optional, shared}))
	require.Equal(t, []kube.Access{optional}, mergeAccess([]kube.Access{optional, optional}))
}

// A composition that declares nothing fails closed instead of passing an
// empty review.
func TestPreflightWithoutDeclaredAccessFails(t *testing.T) {
	_, err := reviewWith(t, &roleSAR{}, nil)
	require.Error(t, err)
	require.False(t, agenterrors.IsTransient(err))
}

// P-1H.18: a role without pods/log still starts; pre-flight reviews the
// subresource and warns that pod logs cannot be read, not that scans stay
// partial.
func TestPodLogAccessDeniedWarnsWithoutStoppingTheAgent(t *testing.T) {
	sar := &roleSAR{denied: func(r authorizationv1.ResourceAttributes) bool { return r.Subresource == "log" }}
	logs, err := reviewWith(t, sar, declaredAccess())
	require.NoError(t, err)
	require.Contains(t, sar.asked, authorizationv1.ResourceAttributes{Verb: "get", Resource: "pods", Subresource: "log"})
	require.Contains(t, logs, "level=WARN")
	require.Contains(t, logs, "get pods/log")
	require.Contains(t, logs, "pod logs cannot be read")
	require.NotContains(t, logs, "partial")
}
