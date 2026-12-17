package resourcepolicy

import (
	"errors"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"google.golang.org/protobuf/proto"
)

// Generic writes v2 (docs/specs/kubernetes-writes.md, criteria 43–47).

func scopeOutcome(cmd *v1.Command, scope CommandScope) string {
	if err := ValidateCommandScope(cmd, scope); err != nil {
		if errors.Is(err, ErrOutsideCommandScope) {
			return "outside scope"
		}
		return "invalid"
	}
	return "admitted"
}

// Every legacy payload the API sends, and every one the scope refuses, gets
// the same decision as its generic form, on the agent and on the API; the
// generic form converts back to exactly the legacy payload.
func TestGenericWireFormKeepsEveryLegacyScopeDecision(t *testing.T) {
	cases := apiInventory()
	for name, cmd := range scopeRefusals() {
		cases["refused: "+name] = cmd
	}
	legacy := 0
	for name, cmd := range cases {
		if LegacyPayloadType(cmd) == "" {
			continue
		}
		legacy++
		t.Run(name, func(t *testing.T) {
			cmd.Id, cmd.ManagementResourceType = "id-"+name, "block_pools"
			generic, ok := GenericWireCommand(cmd)
			if !ok {
				if name != "refused: guarded without resource" {
					t.Fatal("a legacy write the API sends has no generic form")
				}
				return
			}
			w, isWrite := KubernetesWrite(generic)
			if !isWrite || w.Legacy || w.Origin != v1.WriteOrigin_WRITE_ORIGIN_FEATURE {
				t.Fatalf("generic form is not a feature write: %T", generic.GetPayload())
			}
			if generic.Id != cmd.Id || generic.ManagementResourceType != cmd.ManagementResourceType {
				t.Fatal("the generic form changed the command's other fields")
			}
			for _, scope := range []CommandScope{testScope, {}} {
				if got, want := scopeOutcome(generic, scope), scopeOutcome(cmd, scope); got != want {
					t.Fatalf("generic form %s, legacy %s (agent namespace %q)", got, want, scope.AgentNamespace)
				}
			}
			if back := LegacyWireCommand(generic); !proto.Equal(back, cmd) {
				t.Fatalf("round trip changed the command:\n%v\n%v", back, cmd)
			}
		})
	}
	if legacy < 40 {
		t.Fatalf("only %d legacy writes checked", legacy)
	}
}

// The generic forms carry each legacy effect: create-only, guarded delete
// with its identity, forced Pod delete, name-only delete.
func TestGenericWireFormExpressesEveryLegacyEffect(t *testing.T) {
	podDelete := &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
		Resource: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "apps", Name: "p", Force: true}, ExpectedUid: "u", ExpectedResourceVersion: "7"}}}
	cases := map[string]struct {
		legacy *v1.Command
		want   Write
	}{
		"apply":           {apply(doc("v1", "ConfigMap", "rook-ceph", "")), Write{Effect: EffectApply}},
		"create":          {create(doc("ceph.rook.io/v1", "CephBlockPool", "rook-ceph", "")), Write{Effect: EffectCreate}},
		"patch":           {patch("", "PersistentVolume", "", "json", `[]`), Write{Effect: EffectPatch}},
		"name-only":       {nameOnlyDelete("", "PersistentVolume", "", false), Write{Effect: EffectDelete}},
		"guarded":         {guardedDelete("ceph.rook.io", "CephCluster", "rook-ceph", false), Write{Effect: EffectDelete, Guarded: true, ExpectedUID: "uid"}},
		"forced pod":      {podDelete, Write{Effect: EffectDelete, Guarded: true, ExpectedUID: "u", ExpectedResourceVersion: "7"}},
		"dry-run preview": {&v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{Kind: "ConfigMap", Name: "x", DryRun: true}}}, Write{Effect: EffectPatch}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			generic, ok := GenericWireCommand(tc.legacy)
			if !ok {
				t.Fatal("no generic form")
			}
			got, _ := KubernetesWrite(generic)
			want, _ := KubernetesWrite(tc.legacy)
			if got.Effect != tc.want.Effect || got.Guarded != tc.want.Guarded || got.ExpectedUID != tc.want.ExpectedUID ||
				got.ExpectedResourceVersion != tc.want.ExpectedResourceVersion || got.Manifest != want.Manifest ||
				got.Delete.GetForce() != want.Delete.GetForce() || got.Patch.GetDryRun() != want.Patch.GetDryRun() {
				t.Fatalf("generic %+v, legacy %+v", got, want)
			}
		})
	}
	// A guarded delete without a UID has no generic form: the legacy payload
	// stays, and the agent refuses it as not started either way.
	if _, ok := GenericWireCommand(&v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
		Resource: &v1.DeleteResourceRequest{Kind: "Pod", Namespace: "apps", Name: "p"}}}}); ok {
		t.Fatal("a guarded delete without a UID became a name-only delete")
	}
	if _, ok := GenericWireCommand(&v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "x"}}}); ok {
		t.Fatal("an editor write was converted")
	}
}

// An editor write never gets the feature scope's powers, and an unknown
// origin is refused.
func TestEditorWritesCannotUseFeatureFields(t *testing.T) {
	generic := func(r *v1.DeleteResourceRequest) *v1.Command {
		return &v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: r}}
	}
	refused := map[string]*v1.Command{
		"editor create-only":            {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("v1", "ConfigMap", "apps", ""), CreateOnly: true}}},
		"editor pinned delete":          generic(&v1.DeleteResourceRequest{Kind: "Pod", Namespace: "apps", Name: "p", ExpectedUid: "u", Force: true}),
		"editor version only":           generic(&v1.DeleteResourceRequest{Kind: "Pod", Namespace: "apps", Name: "p", ExpectedResourceVersion: "1"}),
		"unknown origin":                {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Kind: "ConfigMap", Namespace: "apps", Name: "x", Origin: 7}}},
		"feature delete of a namespace": generic(&v1.DeleteResourceRequest{Kind: "Namespace", Name: "rook-ceph", Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}),
		"feature forced by name":        generic(&v1.DeleteResourceRequest{Kind: "PersistentVolume", Name: "pv", Force: true, Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}),
		"feature forced cluster":        generic(&v1.DeleteResourceRequest{Group: "ceph.rook.io", Kind: "CephCluster", Namespace: "rook-ceph", Name: "c", Force: true, ExpectedUid: "u", Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}),
		"feature secret apply":          {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("v1", "Secret", "apps", ""), Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}}},
	}
	for name, cmd := range refused {
		if err := ValidateCommandScope(cmd, testScope); !errors.Is(err, ErrOutsideCommandScope) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The API's dispatch refuses any generic-writes-v2 field it did not set
// itself: a request body decoded into a payload cannot reach the feature
// scope.
func TestAPIRefusesWireOnlyWriteFields(t *testing.T) {
	for name, cmd := range apiInventory() {
		if err := ValidateAPIWriteFields(cmd); err != nil {
			t.Errorf("inventory %s refused: %v", name, err)
		}
		if generic, ok := GenericWireCommand(cmd); ok {
			if err := ValidateAPIWriteFields(generic); !errors.Is(err, ErrWireOnlyWriteField) {
				t.Errorf("transport form of %s accepted at dispatch: %v", name, err)
			}
		}
	}
	feature := v1.WriteOrigin_WRITE_ORIGIN_FEATURE
	for name, cmd := range map[string]*v1.Command{
		"origin on generic delete": {Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: "PersistentVolume", Name: "pv", Origin: feature}}},
		"uid on generic delete":    {Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: "Pod", Name: "p", ExpectedUid: "u"}}},
		"version on legacy delete": {Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{ExpectedResourceVersion: "1"}}},
		"inner guarded origin":     {Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{Resource: &v1.DeleteResourceRequest{Origin: feature}, ExpectedUid: "u"}}},
		"create-only apply":        {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{CreateOnly: true}}},
		"origin on legacy apply":   {Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Origin: feature}}},
		"origin on legacy create":  {Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Origin: feature}}},
		"origin on patch":          {Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{Origin: feature}}},
		"origin on generic patch":  {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Origin: feature}}},
	} {
		if err := ValidateAPIWriteFields(cmd); !errors.Is(err, ErrWireOnlyWriteField) || !errors.Is(err, ErrOutsideCommandScope) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// For any kind, namespace and force: a legacy delete or patch and its
// generic form get the same scope decision.
func FuzzGenericWireFormMatchesLegacyScope(f *testing.F) {
	for _, seed := range [][2]string{{"", "PersistentVolume"}, {"", "Namespace"}, {"", "Pod"}, {"ceph.rook.io", "CephCluster"}, {"rbac.authorization.k8s.io", "ClusterRole"}} {
		f.Add(seed[0], seed[1], "rook-ceph", `{"metadata":{"finalizers":null}}`, true)
		f.Add(seed[0], seed[1], agentNamespace, `{"spec":{}}`, false)
	}
	f.Fuzz(func(t *testing.T, group, kind, namespace, data string, force bool) {
		for _, legacy := range []*v1.Command{nameOnlyDelete(group, kind, namespace, force), guardedDelete(group, kind, namespace, force), patch(group, kind, namespace, "merge", data)} {
			generic, ok := GenericWireCommand(legacy)
			if !ok {
				t.Fatal("no generic form")
			}
			if got, want := scopeOutcome(generic, testScope), scopeOutcome(legacy, testScope); got != want {
				t.Fatalf("%T %q/%q in %q: generic %s, legacy %s", legacy.GetPayload(), group, kind, namespace, got, want)
			}
		}
	})
}

// The editor's forced or resource-less delete is refused by the write scope
// itself, so the API's dispatch-time check (ValidateCommandScope with an empty
// scope) refuses it too, not only the agent's dispatcher. A feature's forced
// Pod delete, pinned to its identity, and an unforced editor delete stay in
// scope.
func TestEditorForceDeleteRefusedByAPIScope(t *testing.T) {
	generic := func(r *v1.DeleteResourceRequest) *v1.Command {
		return &v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: r}}
	}
	for name, cmd := range map[string]*v1.Command{
		"forced pod":  generic(&v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "apps", Name: "p", Force: true}),
		"no resource": {Payload: &v1.Command_GenericDeleteResourceRequest{}},
	} {
		err := ValidateCommandScope(cmd, CommandScope{})
		if !errors.Is(err, ErrOutsideCommandScope) || !strings.Contains(err.Error(), "generic deletion cannot force finalizer removal") {
			t.Errorf("%s: %v", name, err)
		}
		if w, _ := KubernetesWrite(cmd); ValidateEditorWrite(w) == nil {
			t.Errorf("%s: the editor policy admits it", name)
		}
	}
	for name, cmd := range map[string]*v1.Command{
		"feature forced pod": {Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "apps", Name: "p", Force: true}, ExpectedUid: "u"}}},
		"editor delete": generic(&v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "apps", Name: "p"}),
	} {
		if err := ValidateCommandScope(cmd, CommandScope{}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// Spec: docs/specs/kubernetes-writes.md, criterion 47. The legacy-writes
// label is the full oneof field name of exactly the five legacy write
// payloads, and nothing for any other payload.
func TestLegacyPayloadTypeNamesTheFiveLegacyFields(t *testing.T) {
	oneof := (&v1.Command{}).ProtoReflect().Descriptor().Oneofs().ByName("payload")
	named := map[string]bool{}
	for i := 0; i < oneof.Fields().Len(); i++ {
		field := oneof.Fields().Get(i)
		cmd := &v1.Command{}
		cmd.ProtoReflect().Mutable(field)
		switch got := LegacyPayloadType(cmd); got {
		case "":
		case string(field.Name()):
			named[got] = true
		default:
			t.Fatalf("payload %s is named %q", field.Name(), got)
		}
	}
	want := map[string]bool{"apply_yaml_request": true, "create_yaml_request": true, "update_resource_request": true,
		"delete_resource_request": true, "delete_resource_if_uid_request": true}
	if len(named) != len(want) {
		t.Fatalf("legacy payloads %v, want %v", named, want)
	}
	for name := range want {
		if !named[name] {
			t.Fatalf("legacy payloads %v, want %v", named, want)
		}
	}
	if got := LegacyPayloadType(&v1.Command{Payload: &v1.Command_ApplyYamlRequest{}}); got != "apply_yaml_request" {
		t.Fatalf("a legacy wrapper without its request is %q", got)
	}
}
