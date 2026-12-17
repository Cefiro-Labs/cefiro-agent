//go:build envtest

package commandstream

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// The agent chart's admission policies against a real kube-apiserver
// (docs/specs/agent-connection.md, criteria 96 and 97): the CEL that runs here is
// the CEL the chart renders, from testdata/workload-writes-policy.yaml (kept
// current by tests/unit/test_helm_agent_workload_policy.py). Opt-in, with the
// binaries of setup-envtest:
//
//	KUBEBUILDER_ASSETS=$(setup-envtest use 1.37.x -p path) \
//	  go test -tags envtest -run TestAgentWorkloadPoliciesUnderAKubeAPIServer ./internal/services/commandstream/
func TestAgentWorkloadPoliciesUnderAKubeAPIServer(t *testing.T) {
	require.NotEmpty(t, os.Getenv("KUBEBUILDER_ASSETS"), "set KUBEBUILDER_ASSETS to the kube-apiserver and etcd of setup-envtest")
	env := &envtest.Environment{}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	admin, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)
	agentCfg := rest.CopyConfig(cfg)
	agentCfg.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:cefiro-storage-agent:cefiro-storage-agent", Groups: []string{"system:masters"}}
	agent, err := dynamic.NewForConfig(agentCfg)
	require.NoError(t, err)

	gvr := func(group, version, resource string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: group, Version: version, Resource: resource}
	}
	deployments, namespaces := gvr("apps", "v1", "deployments"), gvr("", "v1", "namespaces")
	secrets, configMaps := gvr("", "v1", "secrets"), gvr("", "v1", "configmaps")
	policies, bindings := gvr("admissionregistration.k8s.io", "v1", "validatingadmissionpolicies"), gvr("admissionregistration.k8s.io", "v1", "validatingadmissionpolicybindings")

	raw, err := os.ReadFile("testdata/workload-writes-policy.yaml")
	require.NoError(t, err)
	decoder := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	var created []*unstructured.Unstructured
	for {
		doc := &unstructured.Unstructured{}
		if err := decoder.Decode(&doc.Object); err != nil {
			break
		}
		if len(doc.Object) == 0 {
			continue
		}
		resource := policies
		if doc.GetKind() == "ValidatingAdmissionPolicyBinding" {
			resource = bindings
		}
		_, err := admin.Resource(resource).Create(ctx, doc, metav1.CreateOptions{})
		require.NoError(t, err, doc.GetName())
		created = append(created, doc)
	}
	require.Len(t, created, 10, "five policies and their bindings")

	object := func(apiVersion, kind, namespace, name string, fields map[string]any) *unstructured.Unstructured {
		o := &unstructured.Unstructured{Object: map[string]any{"apiVersion": apiVersion, "kind": kind, "metadata": map[string]any{"name": name}}}
		if namespace != "" {
			o.SetNamespace(namespace)
		}
		for k, v := range fields {
			o.Object[k] = v
		}
		return o
	}
	for _, ns := range []string{"cefiro-snapshot-system", "rook-ceph", "other"} {
		_, err := admin.Resource(namespaces).Create(ctx, object("v1", "Namespace", "", ns, nil), metav1.CreateOptions{})
		require.NoError(t, err)
	}
	podTemplate := func(image string, args []any, extra map[string]any) map[string]any {
		spec := map[string]any{"containers": []any{map[string]any{"name": "c", "image": image, "args": args}}}
		for k, v := range extra {
			spec[k] = v
		}
		return map[string]any{"selector": map[string]any{"matchLabels": map[string]any{"app": "x"}}, "template": map[string]any{"metadata": map[string]any{"labels": map[string]any{"app": "x"}}, "spec": spec}}
	}
	const bundleImage = "registry.k8s.io/sig-storage/snapshot-controller"
	installer := object("apps/v1", "Deployment", "cefiro-snapshot-system", "snapshot-controller", map[string]any{"spec": podTemplate(bundleImage+":v8.5.0", []any{"--v=2"}, nil)})
	installer.SetLabels(map[string]string{"app.kubernetes.io/managed-by": "cefiro", "cefiro.io/component": "snapshot-support"})
	plain := object("apps/v1", "Deployment", "other", "plain", map[string]any{"spec": podTemplate("busybox", nil, nil)})
	// probe is only ever written while waiting for the bindings, so the waiting never changes the fixtures below.
	probe := object("apps/v1", "Deployment", "other", "probe", map[string]any{"spec": podTemplate("busybox", nil, nil)})
	for _, d := range []*unstructured.Unstructured{installer, plain, probe} {
		_, err := admin.Resource(deployments).Namespace(d.GetNamespace()).Create(ctx, d, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	const finalizer = "ceph.rook.io/disaster-protection"
	secret := object("v1", "Secret", "rook-ceph", "rook-ceph-mon", map[string]any{"stringData": map[string]any{"k": "v"}})
	secret.SetFinalizers([]string{finalizer, "other/f"})
	cm := object("v1", "ConfigMap", "rook-ceph", "rook-ceph-mon-endpoints", map[string]any{"data": map[string]any{"data": "a=1.2.3.4:6789"}})
	cm.SetFinalizers([]string{finalizer})
	_, err = admin.Resource(secrets).Namespace("rook-ceph").Create(ctx, secret, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = admin.Resource(configMaps).Namespace("rook-ceph").Create(ctx, cm, metav1.CreateOptions{})
	require.NoError(t, err)

	// update reads the live object as the agent, changes it, and writes it back as the agent.
	update := func(resource schema.GroupVersionResource, namespace, name string, change func(*unstructured.Unstructured)) error {
		live, err := admin.Resource(resource).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		change(live)
		_, err = agent.Resource(resource).Namespace(namespace).Update(ctx, live, metav1.UpdateOptions{})
		return err
	}
	setContainer := func(o *unstructured.Unstructured, field string, value any) {
		containers, _, _ := unstructured.NestedSlice(o.Object, "spec", "template", "spec", "containers")
		containers[0].(map[string]any)[field] = value
		require.NoError(t, unstructured.SetNestedSlice(o.Object, containers, "spec", "template", "spec", "containers"))
	}
	// The bindings take effect asynchronously: wait until a template change on a plain workload is refused.
	// Each attempt writes a new image: an attempt the policy has not yet caught succeeds and changes the
	// template, so repeating the same image would later be a no-op the policy rightly allows.
	attempt := 0
	require.Eventually(t, func() bool {
		attempt++
		return update(deployments, "other", "probe", func(o *unstructured.Unstructured) { setContainer(o, "image", fmt.Sprintf("evil.io/x:%d", attempt)) }) != nil
	}, 30*time.Second, 250*time.Millisecond, "the workload policy never took effect")

	t.Run("the snapshot controller's upgrade passes", func(t *testing.T) {
		require.NoError(t, update(deployments, "cefiro-snapshot-system", "snapshot-controller", func(o *unstructured.Unstructured) {
			setContainer(o, "image", bundleImage+":v8.6.0")
			setContainer(o, "args", []any{"--v=5", "--feature-gates=CSIVolumeGroupSnapshot=true"})
		}))
	})
	for name, change := range map[string]func(*unstructured.Unstructured){
		"a foreign image": func(o *unstructured.Unstructured) { setContainer(o, "image", "evil.io/x:1") },
		"a look-alike repository": func(o *unstructured.Unstructured) {
			setContainer(o, "image", bundleImage+"x:v8.6.0")
		},
		"a command": func(o *unstructured.Unstructured) { setContainer(o, "command", []any{"/bin/sh"}) },
		"host network": func(o *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(o.Object, true, "spec", "template", "spec", "hostNetwork"))
		},
		// The fields that run code or open the node without touching the ones above (criterion 96).
		"a lifecycle hook": func(o *unstructured.Unstructured) {
			setContainer(o, "lifecycle", map[string]any{"postStart": map[string]any{"exec": map[string]any{"command": []any{"id"}}}})
		},
		"a host port": func(o *unstructured.Unstructured) {
			setContainer(o, "ports", []any{map[string]any{"containerPort": int64(9000), "hostPort": int64(9000)}})
		},
		"a working directory": func(o *unstructured.Unstructured) { setContainer(o, "workingDir", "/host") },
		"another scheduler": func(o *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(o.Object, "evil", "spec", "template", "spec", "schedulerName"))
		},
		"a runtime class": func(o *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(o.Object, "evil", "spec", "template", "spec", "runtimeClassName"))
		},
	} {
		t.Run("the snapshot controller refuses "+name, func(t *testing.T) {
			err := update(deployments, "cefiro-snapshot-system", "snapshot-controller", change)
			require.Error(t, err)
			require.Contains(t, err.Error(), "Cefiro-installed controller")
		})
	}
	t.Run("a plain workload's template stays refused", func(t *testing.T) {
		err := update(deployments, "other", "plain", func(o *unstructured.Unstructured) { setContainer(o, "image", bundleImage+":v8.6.0") })
		require.Error(t, err)
		require.True(t, strings.Contains(err.Error(), "pod template spec unchanged"), err.Error())
	})

	t.Run("the monitors' objects lose only the disaster-protection finalizer", func(t *testing.T) {
		require.Error(t, update(secrets, "rook-ceph", "rook-ceph-mon", func(o *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(o.Object, "ZXZpbA==", "data", "k"))
		}))
		require.Error(t, update(configMaps, "rook-ceph", "rook-ceph-mon-endpoints", func(o *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(o.Object, "a=6.6.6.6:6789", "data", "data"))
		}))
		require.Error(t, update(configMaps, "rook-ceph", "rook-ceph-mon-endpoints", func(o *unstructured.Unstructured) {
			o.SetFinalizers(append(o.GetFinalizers(), "evil/f"))
		}))
		require.NoError(t, update(secrets, "rook-ceph", "rook-ceph-mon", func(o *unstructured.Unstructured) { o.SetFinalizers([]string{"other/f"}) }))
		require.NoError(t, update(configMaps, "rook-ceph", "rook-ceph-mon-endpoints", func(o *unstructured.Unstructured) { o.SetFinalizers(nil) }))
	})
}
