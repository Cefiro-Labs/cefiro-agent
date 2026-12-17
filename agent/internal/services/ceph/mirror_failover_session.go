package ceph

// The Ceph side of the mirroring failover executor
// (docs/specs/mirroring-failover.md, criteria 20 and 22): one connection of its
// own per request, read-only.

import (
	"context"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// OpenMirrorFailover connects to the namespace's cluster for one failover
// request. Every failure is a refusal before any effect (*NotStartedError).
func (a *AdminExecutor) OpenMirrorFailover(ctx context.Context, namespace string) (cephcontract.MirrorFailoverSession, error) {
	if namespace == "" {
		return nil, cephcontract.NotStarted("namespace is required")
	}
	info, ok := a.material.GetConnInfo(namespace)
	if !ok || !info.Ready() {
		return nil, cephcontract.NotStarted("no Ceph connection material for namespace %q", namespace)
	}
	client := a.factory(info)
	if client == nil {
		return nil, cephcontract.NotStarted("no Ceph connection material for namespace %q", namespace)
	}
	reader, ok := client.(cephcontract.MirrorFailoverClient)
	if !ok {
		return nil, cephcontract.NotStarted("this Ceph client cannot read image mirror state")
	}
	if err := connectAdminClient(ctx, client); err != nil {
		return nil, cephcontract.NotStarted("connecting to Ceph: %w", err)
	}
	tell, _ := client.(cephcontract.MonTellClient)
	return &mirrorFailoverSession{client: client, reader: reader, tell: tell}, nil
}

type mirrorFailoverSession struct {
	client CephAdminClient
	reader cephcontract.MirrorFailoverClient
	// tell asks one monitor by name; nil when the client cannot.
	tell cephcontract.MonTellClient
}

func (s *mirrorFailoverSession) FSID(ctx context.Context) (string, error) {
	return liveFSID(ctx, s.client)
}

func (s *mirrorFailoverSession) ImageInfo(ctx context.Context, pool, namespace, image string) (cephcontract.MirrorImageInfo, error) {
	return s.reader.RBDImageMirrorInfo(ctx, pool, namespace, image)
}

func (s *mirrorFailoverSession) Watchers(ctx context.Context, pool, namespace, image string) ([]cephcontract.ImageWatcher, error) {
	return s.reader.RBDImageWatchers(ctx, pool, namespace, image)
}

func (s *mirrorFailoverSession) Close(ctx context.Context) error { return s.client.Close(ctx) }
