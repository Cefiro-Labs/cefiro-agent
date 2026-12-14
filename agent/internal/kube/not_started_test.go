package kube

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	kt "k8s.io/client-go/testing"
)

// notStartedEvidence is what the command handlers read
// (docs/specs/agent-mutation-lifecycle.md, mutation_not_started).
func notStartedEvidence(err error) bool {
	var evidence interface{ MutationNotStarted() bool }
	return errors.As(err, &evidence) && evidence.MutationNotStarted()
}

// A manifest refused before any write (no documents, a decode error, a
// pre-flight that sent only dry-run requests) carries not-started evidence.
// A pre-flight that migrated the agent's own ownership (criterion 51) wrote,
// so its failure does not.
func TestPreflightFailureCarriesNotStartedEvidence(t *testing.T) {
	invalid := k8serrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, "cfg", nil)
	t.Run("no documents", func(t *testing.T) {
		rm, client := newTestResourceManager(t, bundleMapper)
		_, err := rm.ApplyManifest(context.Background(), []byte("# nothing\n"))
		require.Error(t, err)
		require.True(t, notStartedEvidence(err))
		require.Empty(t, client.Actions())
	})
	t.Run("decode error", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, bundleMapper)
		_, err := rm.CreateManifest(context.Background(), []byte("not: [yaml"))
		require.Error(t, err)
		require.True(t, notStartedEvidence(err))
	})
	for name, write := range map[string]func(*ResourceManager) ([]AppliedResource, error){
		"apply": func(rm *ResourceManager) ([]AppliedResource, error) {
			return rm.ApplyManifest(context.Background(), []byte(configMapManifest))
		},
		"create": func(rm *ResourceManager) ([]AppliedResource, error) {
			return rm.CreateManifest(context.Background(), []byte(configMapManifest))
		},
		"editor apply": func(rm *ResourceManager) ([]AppliedResource, error) {
			return rm.ApplyEditorManifest(context.Background(), []byte(configMapManifest))
		},
	} {
		t.Run("dry-run refused, "+name, func(t *testing.T) {
			rm, client := newTestResourceManager(t, bundleMapper)
			refuse := func(kt.Action) (bool, runtime.Object, error) { return true, nil, invalid }
			client.PrependReactor("patch", "configmaps", refuse)
			client.PrependReactor("create", "configmaps", refuse)
			results, err := write(rm)
			require.Nil(t, results)
			require.ErrorContains(t, err, "pre-flight validation failed")
			require.True(t, notStartedEvidence(err))
		})
	}
	t.Run("after an ownership migration", func(t *testing.T) {
		live := configMapObject("live-uid", "7", ownUpdateEntry(`{"f:data":{".":{},"f:a":{}}}`))
		rm, client := newTestResourceManager(t, bundleMapper)
		var migrated atomic.Bool
		client.PrependReactor("get", "configmaps", func(kt.Action) (bool, runtime.Object, error) {
			return true, live.DeepCopy(), nil
		})
		client.PrependReactor("patch", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
			switch patch := action.(kt.PatchActionImpl); {
			case patch.GetPatchType() == types.JSONPatchType:
				migrated.Store(true)
				return true, configMapObject("live-uid", "8"), nil
			case !migrated.Load():
				return true, nil, applyConflict(ownUpdateConflict)
			}
			return true, nil, invalid
		})
		_, err := rm.ApplyManifest(context.Background(), []byte(configMapManifest))
		require.ErrorContains(t, err, "pre-flight validation failed")
		require.True(t, migrated.Load())
		require.False(t, notStartedEvidence(err), "the migration was a write")
	})
}

// strictAPIServer is a kube-apiserver for a structural custom resource whose
// schema has spec.size but not spec.sizee. Like the real one, it prunes an
// unknown field with a warning by default and refuses it as Invalid (422)
// only when the request asks for fieldValidation=Strict.
type strictAPIServer struct{ strict, lenient atomic.Int32 }

func (s *strictAPIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	w.Header().Set("Content-Type", "application/json")
	if strings.Contains(string(body), "sizee") {
		if r.URL.Query().Get("fieldValidation") == "Strict" {
			s.strict.Add(1)
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Invalid","code":422,"message":"strict decoding error: unknown field \"spec.sizee\""}`))
			return
		}
		s.lenient.Add(1)
		w.Header().Set("Warning", `299 - "unknown field \"spec.sizee\""`)
	}
	obj := map[string]any{"apiVersion": "example.com/v1", "kind": "Widget",
		"metadata": map[string]any{"name": "w", "namespace": "ns", "uid": "u", "resourceVersion": "1"}, "spec": map[string]any{"size": 1}}
	if r.Method == http.MethodPost {
		w.WriteHeader(http.StatusCreated)
	}
	out, _ := json.Marshal(obj)
	_, _ = w.Write(out)
}

// Every patch and create asks for fieldValidation=Strict, so a field the
// schema does not declare (a typo, a field an older CRD lacks) is refused as
// Invalid, a rejection the handlers read as not started, instead of being
// pruned while the command reports success (criterion 56).
func TestStrictFieldValidationRefusesUnknownField(t *testing.T) {
	server := &strictAPIServer{}
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	client, err := dynamic.NewForConfig(&rest.Config{Host: httpServer.URL})
	require.NoError(t, err)
	rm, err := NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), anyKindMapper, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	widget := schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}
	typo := []byte(`{"spec":{"sizee":3}}`)

	for name, patchType := range map[string]types.PatchType{"merge": types.MergePatchType, "strategic": types.StrategicMergePatchType} {
		_, err = rm.PatchResource(context.Background(), widget, "ns", "w", typo, patchType)
		require.Truef(t, k8serrors.IsInvalid(err), "%s patch: %v", name, err)
		_, err = rm.PatchResourceDryRun(context.Background(), widget, "ns", "w", typo, patchType)
		require.Truef(t, k8serrors.IsInvalid(err), "%s dry-run patch: %v", name, err)
	}
	_, err = rm.PatchResource(context.Background(), widget, "ns", "w", []byte(`[{"op":"add","path":"/spec/sizee","value":3}]`), types.JSONPatchType)
	require.True(t, k8serrors.IsInvalid(err), "json patch: %v", err)

	results, err := rm.CreateManifest(context.Background(), []byte("apiVersion: example.com/v1\nkind: Widget\nmetadata:\n  name: w\n  namespace: ns\nspec:\n  sizee: 3\n"))
	require.Nil(t, results)
	require.ErrorContains(t, err, "pre-flight validation failed", "the create's dry-run refuses it")
	_, err = rm.createObject(context.Background(), &unstructured.Unstructured{Object: map[string]any{"apiVersion": "example.com/v1", "kind": "Widget",
		"metadata": map[string]any{"name": "w", "namespace": "ns"}, "spec": map[string]any{"sizee": int64(3)}}})
	require.True(t, k8serrors.IsInvalid(err), "create: %v", err)

	require.Zero(t, server.lenient.Load(), "no write with an unknown field was accepted")
	require.Positive(t, server.strict.Load())
}
