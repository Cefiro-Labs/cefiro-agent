package kube

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// RESTMappingFunc defines the function signature needed to map a GVK to a GVR.
// This lets us inject the function directly, easing testing and decoupling.
type RESTMappingFunc func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error)

// ResourceLister is the read port for inventory queries.
type ResourceLister interface {
	ListResources(ctx context.Context, gvk schema.GroupVersionKind, options ListOptions) (*unstructured.UnstructuredList, error)
}

// ResourceObserver adds watches without exposing mutations to discovery. It
// carries the CRD absence check (KindAbsenceConfirmer): every observer reads a
// "kind unknown" answer as "nothing exists" only through ConfirmAbsent, so a
// reader without the check, such as a decorator that forgets to forward it,
// does not compile instead of failing open.
type ResourceObserver interface {
	ResourceLister
	KindAbsenceConfirmer
	WatchResources(ctx context.Context, gvk schema.GroupVersionKind, options ListOptions) (watch.Interface, error)
}

// PodLogReader reads one pod's logs: the read port of the on-demand log
// command (docs/specs/agent-log-access.md).
type PodLogReader interface {
	GetPodLogs(ctx context.Context, namespace, podName string, opts PodLogOptions) (string, bool, error)
}

// CommandResourceManager is the write contract of the command dispatcher and
// handlers: the discovery surface above, the pod log read, and every verb only
// a command uses. Observers depend on ResourceObserver instead.
//
// Every capability a handler needs is a method here. Handlers used to take a
// narrower interface and type-assert the rest at call time "so the mocks don't
// have to implement them", some through anonymous interfaces outside this
// contract. That turned a missing or drifted method into a SILENT
// degradation: a force delete fell through to a normal delete and still
// answered "deleted successfully", and a drifted CreateManifest or
// DeleteResourceIfUID would have compiled and refused every create-only
// install or guarded delete in production. One named contract, taken typed by
// the dispatcher and the handlers, plus the compile-time assertion below
// makes a broken signature a build failure (docs/specs/kubernetes-writes.md,
// criterion 18).
//
// There is no name-only force delete: forcing (grace 0, finalizer removal) is
// reachable only through DeleteResourceIfUID, pinned to the observed UID
// (docs/specs/kubernetes-writes.md).
//
// Keep command capabilities separate from discovery rather than widening the
// observer contract when a command gains a new operation.
type CommandResourceManager interface {
	ResourceObserver
	PodLogReader
	// ApplyManifest applies a (possibly multi-document) YAML manifest idempotently
	// (create-or-update). The whole bundle is validated first via a server-side
	// dry-run: if any document fails pre-flight, NOTHING is applied and no
	// per-object results are returned, only an error. On a clean pre-flight,
	// documents apply in dependency order (Namespaces, then CRDs with an
	// Established barrier, then the rest) and a per-object result is returned.
	// Used for helm-free operator installs.
	ApplyManifest(ctx context.Context, manifest []byte) ([]AppliedResource, error)
	// ApplyEditorManifest is ApplyManifest for the generic editor, under its
	// own field manager (docs/specs/kubernetes-writes.md, criterion 52).
	ApplyEditorManifest(ctx context.Context, manifest []byte) ([]AppliedResource, error)
	// CreateManifest creates every document of a manifest and never updates an
	// existing object (docs/specs/kubernetes-writes.md, criterion 5).
	CreateManifest(ctx context.Context, manifest []byte) ([]AppliedResource, error)
	DeleteResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) error
	// DeleteResourceIfUID deletes only the object of that UID (and
	// resourceVersion, when given); it is the only delete that may force
	// (docs/specs/kubernetes-writes.md, criteria 7 and 8).
	DeleteResourceIfUID(ctx context.Context, gvk schema.GroupVersionKind, namespace, name, uid, version string, force bool) error
	PatchResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType) (*unstructured.Unstructured, error)
	PatchResourceDryRun(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType) (*unstructured.Unstructured, error)
	// PatchEditorResource is PatchResource (PatchResourceDryRun with dryRun)
	// for the generic editor, under its own field manager
	// (docs/specs/kubernetes-writes.md, criterion 29).
	PatchEditorResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType, dryRun bool) (*unstructured.Unstructured, error)
	ResourceExists(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) (bool, error)
}

// Compile-time proof the one real implementation satisfies the contract: a
// drifted signature fails the build instead of degrading a live command.
var _ CommandResourceManager = (*ResourceManager)(nil)
