package resourcepolicy

import (
	"errors"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

func listOf(group, kind, namespace string, page bool) *v1.Command {
	req := &v1.ListResourcesRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace}
	if page {
		return &v1.Command{Payload: &v1.Command_ListResourcePageRequest{ListResourcePageRequest: req}}
	}
	return &v1.Command{Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: req}}
}

func reclaimIn(namespace string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_VolumeReclaimPolicyRequest{VolumeReclaimPolicyRequest: &v1.VolumeReclaimPolicyRequest{Namespace: namespace, ClaimName: "c"}}}
}

// Spec: agent-data-scope criterion 13. A list of a Pod, ConfigMap or Event
// across every namespace, in a Kubernetes system namespace or in the agent's
// own, and a reclaim policy lookup of a claim in one of those, are refused as
// reads (ErrOutsideReadScope), whether the list asks for one page or all; the
// same reads elsewhere, and every other kind, pass.
func TestReadScopeRefusesScopedKindsInReservedOrEveryNamespace(t *testing.T) {
	refused := map[string]*v1.Command{}
	for _, kind := range []string{"Pod", "ConfigMap", "Event"} {
		for _, page := range []bool{false, true} {
			name := kind
			if page {
				name += " page"
			}
			refused[name+" everywhere"] = listOf("", kind, "", page)
			refused[name+" in kube-system"] = listOf("", kind, "kube-system", page)
			refused[name+" in kube-public"] = listOf("", kind, "kube-public", page)
			refused[name+" in kube-node-lease"] = listOf("", kind, "kube-node-lease", page)
			refused[name+" in the agent's namespace"] = listOf("", kind, agentNamespace, page)
		}
	}
	refused["reclaim in kube-system"] = reclaimIn("kube-system")
	refused["reclaim in the agent's namespace"] = reclaimIn(agentNamespace)
	for name, cmd := range refused {
		if err := ValidateReadScope(cmd, testScope); !errors.Is(err, ErrOutsideReadScope) {
			t.Errorf("%s: %v, want a read scope refusal", name, err)
		}
		if err := ValidateCommandScope(cmd, testScope); err != nil {
			t.Errorf("%s: a read is no write, yet the write scope refused it: %v", name, err)
		}
	}
	for name, cmd := range map[string]*v1.Command{
		"pods of a namespace":        listOf("", "Pod", "rook-ceph", false),
		"a page of configmaps":       listOf("", "ConfigMap", "apps", true),
		"deployments everywhere":     listOf("apps", "Deployment", "", false),
		"nodes":                      listOf("", "Node", "", false),
		"claims in kube-system":      listOf("", "PersistentVolumeClaim", "kube-system", false),
		"a look-alike Pod kind":      listOf("example.com", "Pod", "", false),
		"reclaim in an app":          reclaimIn("apps"),
		"pod logs are another check": {Payload: &v1.Command_GetLogsRequest{GetLogsRequest: &v1.GetLogsRequest{Namespace: "apps"}}},
	} {
		if err := ValidateReadScope(cmd, testScope); err != nil {
			t.Errorf("%s: refused: %v", name, err)
		}
	}
	// The API's empty scope still refuses the system namespaces.
	if err := ValidateReadScope(listOf("", "Pod", "kube-system", false), CommandScope{}); !errors.Is(err, ErrOutsideReadScope) {
		t.Errorf("the API side admitted kube-system pods: %v", err)
	}
}

// Spec: agent-data-scope criterion 13. Every kind an on-demand read may name
// (CanRead) is classified: the namespace bounds the reads of Pods,
// ConfigMaps and Events, and of no other kind; no read may name a Secret, and
// every namespace-scoped kind is readable at all.
func TestEveryReadableKindHasAReadScope(t *testing.T) {
	want := map[string]bool{"/Pod": true, "/ConfigMap": true, "/Event": true}
	for group, names := range readable {
		for kind := range names {
			key := group + "/" + kind
			if got := NamespaceScopedRead(group, kind); got != want[key] {
				t.Errorf("%s: namespace-scoped read %v, the spec says %v", key, got, want[key])
			}
			if kind == "Secret" {
				t.Errorf("%s is readable", key)
			}
		}
	}
	for group, names := range scopedReads {
		for kind := range names {
			if !CanRead(group, "v1", kind) {
				t.Errorf("%s/%s is namespace-scoped but not readable", group, kind)
			}
		}
	}
}

// Spec: agent-data-scope criterion 16. An existence probe names one object
// of one namespace: the API refuses it, like any read of those kinds, across
// every namespace or in a reserved namespace, and lets it through elsewhere
// for the agent to answer with the object's identity.
func TestExistenceProbeKeepsTheReservedNamespaces(t *testing.T) {
	for _, kind := range []string{"Pod", "ConfigMap", "Event"} {
		for _, namespace := range []string{"", "kube-system", "kube-public", "kube-node-lease", agentNamespace} {
			probe := ExistenceProbe("", "v1", kind, namespace, "x")
			if err := ValidateReadScope(&v1.Command{Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: probe}}, testScope); !errors.Is(err, ErrOutsideReadScope) {
				t.Errorf("%s probe in %q: %v, want a read scope refusal", kind, namespace, err)
			}
		}
		probe := ExistenceProbe("", "v1", kind, "rook-ceph", "rook-ceph-operator-config")
		if probe.GetExactName() != "rook-ceph-operator-config" || probe.GetNamespace() != "rook-ceph" || probe.GetKind() != kind || probe.GetPageSize() != 0 {
			t.Errorf("probe %v", probe)
		}
		if err := ValidateReadScope(&v1.Command{Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: probe}}, testScope); err != nil {
			t.Errorf("%s probe of a namespace refused: %v", kind, err)
		}
	}
}
