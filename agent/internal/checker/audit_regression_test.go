package checker

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	a "k8s.io/api/authorization/v1"
)

// Spec: docs/specs/agent-connection.md, Kubernetes RBAC. The chart grants
// Secret reads by name; pre-flight passes with exactly that grant (get, list
// and watch of rook-ceph-mon in every namespace) and fails without the named
// get.
func TestPreflightAcceptsNameScopedSecretReads(t *testing.T) {
	review := func(allowNamedGet bool) error {
		k := ssarClient(func(r *a.SelfSubjectAccessReview) error {
			p := r.Spec.ResourceAttributes
			r.Status.Allowed = p.Resource != "secrets" ||
				(p.Namespace == "" && p.Name == "rook-ceph-mon" && (p.Verb != "get" || allowNamedGet))
			return nil
		})
		c := New(slog.New(slog.NewTextHandler(io.Discard, nil)), k, nil, config.APIConfig{}, declaredAccess()...)
		return c.checkRbacPermissions(context.Background())
	}
	if err := review(true); err != nil {
		t.Fatalf("name-scoped Secret reads must pass pre-flight: %v", err)
	}
	if err := review(false); err == nil {
		t.Fatal("without get on rook-ceph-mon pre-flight must fail")
	}
}

func TestPreflightRequiresSecretDiscoveryAcrossNamespaces(t *testing.T) {
	k := ssarClient(func(r *a.SelfSubjectAccessReview) error {
		p := r.Spec.ResourceAttributes
		r.Status.Allowed = p.Resource != "secrets" || p.Namespace == "rook"
		return nil
	})
	c := New(slog.New(slog.NewTextHandler(io.Discard, nil)), k, nil, config.APIConfig{}, declaredAccess()...)
	if err := c.checkRbacPermissions(context.Background()); err == nil {
		t.Fatal("restricted secret discovery must fail preflight")
	}
}
