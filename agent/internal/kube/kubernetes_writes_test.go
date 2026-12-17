package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/csiownership"

	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	kt "k8s.io/client-go/testing"
)

// Properties of docs/specs/kubernetes-writes.md.

type recordedRequest struct {
	method, contentType string
	query               map[string][]string
	body                []byte
}

// recordingAPIServer answers every request the way a permissive apiserver
// would, so the manifest path runs to the end, and records what was sent.
type recordingAPIServer struct {
	mu       sync.Mutex
	requests []recordedRequest
}

func (s *recordingAPIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	s.requests = append(s.requests, recordedRequest{method: r.Method, contentType: r.Header.Get("Content-Type"), query: r.URL.Query(), body: body})
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	var obj map[string]any
	if r.Method == http.MethodGet || json.Unmarshal(body, &obj) != nil || obj == nil {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
		return
	}
	// A created object comes back with the identity the server assigned and
	// the creator's Update ownership, so create-only bundles reach the
	// ownership migration and the CSI ownership patch.
	if metadata, ok := obj["metadata"].(map[string]any); ok && r.Method == http.MethodPost {
		name, _ := metadata["name"].(string)
		metadata["uid"], metadata["resourceVersion"] = "uid-"+name, "1"
		metadata["managedFields"] = []any{map[string]any{"manager": fieldManagerName, "operation": "Update", "apiVersion": obj["apiVersion"], "fieldsType": "FieldsV1", "fieldsV1": map[string]any{}}}
	}
	out, _ := json.Marshal(obj)
	_, _ = w.Write(out)
}

func (s *recordingAPIServer) take() []recordedRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.requests
	s.requests = nil
	return out
}

// anyKindMapper maps every kind, so arbitrary manifests reach the HTTP layer.
func anyKindMapper(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
	scope := meta.RESTScopeNamespace
	switch gvk.Kind {
	case "Namespace", "CustomResourceDefinition", "ClusterRole", "StorageClass", "CSIDriver":
		scope = meta.RESTScopeRoot
	}
	return &meta.RESTMapping{
		GroupVersionKind: gvk,
		Resource:         schema.GroupVersionResource{Group: gvk.Group, Version: gvk.Version, Resource: strings.ToLower(gvk.Kind) + "s"},
		Scope:            scope,
	}, nil
}

// For any manifest, in any mode, the agent never forces Server-Side Apply,
// never replaces (PUT) and never deletes. Apply sends only unforced SSA under
// the field manager of its origin (cefiro-storage-agent for a feature, cefiro-editor
// for the editor), without status or server-owned identity fields.
// Create-only never sends SSA; its only patches, the ownership migration and
// the CSI ownership patch, test the created object's UID and resourceVersion
// first. A manifest that does not decode ends the pre-flight and sends
// nothing.
func FuzzManifestWritesNeverForceOrReplace(f *testing.F) {
	const apply, create, editor = 0, 1, 2
	f.Add("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg\n  namespace: ns\n  uid: old\n  resourceVersion: \"7\"\n  managedFields: []\ndata:\n  k: v\nstatus:\n  phase: managed\n", uint8(apply))
	f.Add("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg\n  namespace: ns\n  uid: old\n  resourceVersion: \"7\"\n  managedFields: []\ndata:\n  k: v\nstatus:\n  phase: managed\n", uint8(editor))
	f.Add("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: rook\n---\napiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: things.example.com\n---\napiVersion: example.com/v1\nkind: Thing\nmetadata:\n  name: t\n", uint8(apply))
	f.Add("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: rook\n---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg\n", uint8(create))
	f.Add("apiVersion: csi.ceph.io/v1\nkind: Driver\nmetadata:\n  name: drv\n  namespace: ns\n  labels:\n    "+csiownership.InstallationLabel+": inst\n---\napiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: sa\n  namespace: ns\n  labels:\n    "+csiownership.InstallationLabel+": inst\n", uint8(create))
	f.Add("apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: ConfigMap\n  metadata:\n    name: a\n    namespace: ns\n", uint8(apply))
	f.Add("", uint8(apply))
	f.Add("not: [yaml", uint8(create))
	// A JSON stream with a syntax error after two objects: the decoder's
	// error is sticky from then on, and the pre-flight must still end
	// (criterion 57).
	f.Add(stickyJSONStream, uint8(apply))
	f.Add(stickyJSONStream, uint8(create))
	f.Add(stickyJSONStream, uint8(editor))

	server := &recordingAPIServer{}
	httpServer := httptest.NewServer(server)
	f.Cleanup(httpServer.Close)
	client, err := dynamic.NewForConfig(&rest.Config{Host: httpServer.URL})
	require.NoError(f, err)
	rm, err := NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), anyKindMapper, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(f, err)

	f.Fuzz(func(t *testing.T, manifest string, mode uint8) {
		server.take()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		createOnly, manager := false, fieldManagerName
		_, decodeErrs := decodeManifestDocuments(context.Background(), []byte(manifest))
		switch mode % 3 {
		case create:
			createOnly = true
			_, _ = rm.CreateManifest(ctx, []byte(manifest))
		case editor:
			manager = editorFieldManagerName
			_, _ = rm.ApplyEditorManifest(ctx, []byte(manifest))
		default:
			_, _ = rm.ApplyManifest(ctx, []byte(manifest))
		}
		requests := server.take()
		if len(decodeErrs) > 0 {
			require.Empty(t, requests, "a manifest that does not decode sends nothing, not even a dry-run")
		}
		for _, req := range requests {
			require.Empty(t, req.query["force"], "force is never sent")
			require.NotContains(t, []string{http.MethodPut, http.MethodDelete}, req.method, "manifests never replace or delete")
			if req.method != http.MethodPatch {
				continue
			}
			if !createOnly {
				require.Equal(t, string(types.ApplyPatchType), req.contentType)
				require.Equal(t, []string{manager}, req.query["fieldManager"])
				var obj map[string]any
				require.NoError(t, json.Unmarshal(req.body, &obj))
				require.NotContains(t, obj, "status")
				metadata, _ := obj["metadata"].(map[string]any)
				for _, key := range []string{"uid", "resourceVersion", "managedFields"} {
					require.NotContains(t, metadata, key)
				}
				continue
			}
			require.Equal(t, string(types.JSONPatchType), req.contentType, "create-only never applies")
			var ops []map[string]any
			require.NoError(t, json.Unmarshal(req.body, &ops))
			require.GreaterOrEqual(t, len(ops), 2)
			require.Equal(t, map[string]any{"op": "test", "path": "/metadata/uid"}, map[string]any{"op": ops[0]["op"], "path": ops[0]["path"]})
			require.Equal(t, map[string]any{"op": "test", "path": "/metadata/resourceVersion"}, map[string]any{"op": ops[1]["op"], "path": ops[1]["path"]})
			require.NotEmpty(t, ops[0]["value"])
			require.NotEmpty(t, ops[1]["value"])
		}
	})
}

// For any guarded delete: an empty expected UID sends nothing; every DELETE
// carries the expected UID, and the expected resourceVersion when one is
// given. A forced delete runs only on the observed, terminating object, pins
// the version it read, and its finalizer patch tests that UID first.
func FuzzGuardedDeleteAlwaysSendsPreconditions(f *testing.F) {
	f.Add("pod", "uid-1", "", "uid-1", "5", false, false)
	f.Add("pod", "uid-1", "5", "uid-1", "5", false, false)
	f.Add("pod", "uid-1", "5", "uid-1", "5", true, true)
	f.Add("pod", "uid-1", "4", "uid-1", "5", true, true)
	f.Add("pod", "uid-old", "", "uid-new", "5", true, true)
	f.Add("pod", "uid-1", "", "uid-1", "5", false, true)
	f.Add("pod", "", "5", "uid-1", "5", true, true)
	f.Add("pod", "uid-1", "", "uid-1", "", true, true)
	f.Fuzz(func(t *testing.T, name, expectedUID, expectedVersion, liveUID, liveVersion string, terminating, force bool) {
		pod := testPod(name, terminating)
		pod.SetUID(types.UID(liveUID))
		pod.SetResourceVersion(liveVersion)
		client := fake.NewSimpleDynamicClient(scheme.Scheme)
		if err := client.Tracker().Add(pod); err != nil {
			t.Skip("the fake tracker cannot hold this object")
		}
		// Kubernetes keeps a finalizer-held object after the delete; the fake
		// tracker would drop it.
		client.PrependReactor("delete", "pods", func(kt.Action) (bool, runtime.Object, error) { return true, nil, nil })
		rm, err := NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), anyKindMapper, slog.New(slog.NewTextHandler(io.Discard, nil)))
		require.NoError(t, err)

		_ = rm.DeleteResourceIfUID(context.Background(), podGVK, "ns", name, expectedUID, expectedVersion, force)

		actions := client.Actions()
		if expectedUID == "" {
			require.Empty(t, actions, "no expected UID, no request")
			return
		}
		observed := liveUID == expectedUID && (expectedVersion == "" || liveVersion == expectedVersion)
		for _, action := range actions {
			switch a := action.(type) {
			case kt.DeleteAction:
				pre := a.GetDeleteOptions().Preconditions
				require.NotNil(t, pre, "a guarded delete always carries preconditions")
				require.NotNil(t, pre.UID)
				require.Equal(t, expectedUID, string(*pre.UID))
				if expectedVersion != "" {
					require.NotNil(t, pre.ResourceVersion)
					require.Equal(t, expectedVersion, *pre.ResourceVersion)
				}
				if force {
					require.True(t, observed && terminating && liveVersion != "", "force acts only on the observed, terminating object")
					require.NotNil(t, pre.ResourceVersion)
					require.Equal(t, liveVersion, *pre.ResourceVersion)
				}
			case kt.PatchAction:
				require.True(t, force, "only a forced delete patches")
				require.Equal(t, types.JSONPatchType, a.GetPatchType())
				var ops []map[string]any
				require.NoError(t, json.Unmarshal(a.GetPatch(), &ops))
				require.Equal(t, "test", ops[0]["op"])
				require.Equal(t, "/metadata/uid", ops[0]["path"])
				require.Equal(t, expectedUID, ops[0]["value"])
			case kt.GetAction:
			default:
				t.Fatalf("unexpected %s", action.GetVerb())
			}
		}
	})
}

// The read ports that discovery, reporting and Ceph connection management
// depend on expose no write method. ConfirmKindAbsent is a read too: a direct
// GET of the kind's CRD. A new method must be added here and to the spec
// deliberately.
func TestReadPortsExposeNoWrites(t *testing.T) {
	methods := func(typ reflect.Type) []string {
		var names []string
		for i := range typ.NumMethod() {
			names = append(names, typ.Method(i).Name)
		}
		return names
	}
	require.Equal(t, []string{"ListResources"}, methods(reflect.TypeFor[ResourceLister]()))
	require.Equal(t, []string{"ConfirmKindAbsent", "ListResources", "WatchResources"}, methods(reflect.TypeFor[ResourceObserver]()))
}

// The command handlers' write contract is one interface the resource manager
// is asserted to implement at compile time: every capability a handler uses is
// a method of it, so a drifted signature fails the build. No handler, nor the
// dispatcher, discovers a resource-manager capability at call time by a type
// assertion to a kube type or to an interface declaring one of its methods:
// such a branch compiled when the method drifted and turned every guarded
// delete or create-only install into a refusal (criterion 18).
func TestCommandHandlersTakeTheCompiledWriteContract(t *testing.T) {
	contract := reflect.TypeFor[CommandResourceManager]()
	var methods []string
	for i := range contract.NumMethod() {
		methods = append(methods, contract.Method(i).Name)
	}
	require.Equal(t, []string{
		"ApplyEditorManifest", "ApplyManifest", "ConfirmKindAbsent", "CreateManifest", "DeleteResource",
		"DeleteResourceIfUID", "GetPodLogs", "ListResources", "PatchEditorResource", "PatchResource",
		"PatchResourceDryRun", "ResourceExists", "WatchResources",
	}, methods)

	// discovers reports whether a type in an assertion or a type switch case
	// names a resource-manager capability: a kube type, or an interface
	// declaring a method of the resource manager, in the contract or not.
	manager := reflect.TypeFor[*ResourceManager]()
	discovers := func(typ ast.Expr) bool {
		if star, ok := typ.(*ast.StarExpr); ok {
			typ = star.X
		}
		switch typ := typ.(type) {
		case *ast.SelectorExpr:
			pkg, ok := typ.X.(*ast.Ident)
			return ok && pkg.Name == "kube"
		case *ast.InterfaceType:
			for _, field := range typ.Methods.List {
				for _, name := range field.Names {
					if _, ok := manager.MethodByName(name.Name); ok {
						return true
					}
				}
			}
		}
		return false
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	var found []string
	for _, dir := range []string{filepath.Join("internal", "handlers"), filepath.Join("internal", "services", "commandstream")} {
		paths, err := filepath.Glob(filepath.Join(root, dir, "*.go"))
		require.NoError(t, err)
		require.NotEmpty(t, paths, dir)
		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			require.NoError(t, err)
			ast.Inspect(file, func(n ast.Node) bool {
				var types []ast.Expr
				switch n := n.(type) {
				case *ast.TypeAssertExpr:
					if n.Type != nil {
						types = append(types, n.Type)
					}
				case *ast.TypeSwitchStmt:
					for _, clause := range n.Body.List {
						types = append(types, clause.(*ast.CaseClause).List...)
					}
				}
				for _, typ := range types {
					if discovers(typ) {
						rel, _ := filepath.Rel(root, path)
						found = append(found, fmt.Sprintf("%s:%d", rel, fset.Position(typ.Pos()).Line))
					}
				}
				return true
			})
		}
	}
	require.Empty(t, found, "take kube.CommandResourceManager (or a read port) typed; never assert a capability at call time")
}

// Only the command handlers call the resource manager's write verbs. Any other
// production package (discovery, reporting, Ceph, mount maintenance) that
// calls one, or takes it as a method value, fails here.
func TestOnlyCommandHandlersCallKubernetesWriteVerbs(t *testing.T) {
	writeVerbs := []string{"ApplyManifest", "ApplyEditorManifest", "CreateManifest", "DeleteResource", "DeleteResourceIfUID", "PatchEditorResource", "PatchResource", "PatchResourceDryRun"}
	allowed := []string{filepath.Join("internal", "handlers"), filepath.Join("internal", "kube")}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	var found []string
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		if slices.Contains(allowed, filepath.Dir(rel)) {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok && slices.Contains(writeVerbs, sel.Sel.Name) {
				found = append(found, rel+": "+sel.Sel.Name)
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
	require.Empty(t, found, "Kubernetes writes must go through a command handler (docs/specs/kubernetes-writes.md)")
}
