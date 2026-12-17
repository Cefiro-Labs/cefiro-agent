package commandpolicy

import (
	"slices"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// fuzzPolicyCommand builds a Kubernetes command from fuzzed parts: the payload
// form, the kind it targets (or the manifest it carries) and the scope a
// server-authored operation gives its ancillary objects.
func fuzzPolicyCommand(form uint8, kind, manifest, scope string) *v1.Command {
	patch := &v1.UpdateResourceRequest{Kind: kind, Name: "target", PatchType: "merge", PatchData: "{}"}
	remove := &v1.DeleteResourceRequest{Kind: kind, Name: "target"}
	cmd := &v1.Command{ManagementResourceType: scope}
	switch form % 9 {
	case 0:
		cmd.Payload = &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: manifest}}
	case 1:
		cmd.Payload = &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: manifest}}
	case 2:
		cmd.Payload = &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: manifest}}
	case 3:
		cmd.Payload = &v1.Command_UpdateResourceRequest{UpdateResourceRequest: patch}
	case 4:
		cmd.Payload = &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: patch}
	case 5:
		cmd.Payload = &v1.Command_DeleteResourceRequest{DeleteResourceRequest: remove}
	case 6:
		cmd.Payload = &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{Resource: remove, ExpectedUid: "uid"}}
	case 7:
		cmd.Payload = &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Kind: kind, Name: "target"}}
	default:
		cmd.Payload = &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: &v1.CephxMountMaintenanceRequest{Action: "start"}}
	}
	return cmd
}

// fuzzModes is an advanced map: bit i of gitops sets ResourceTypes()[i] to
// gitops, every other type imperative.
func fuzzModes(gitops uint16) map[string]string {
	modes := map[string]string{}
	for i, typ := range ResourceTypes() {
		modes[typ] = "imperative"
		if gitops&(1<<i) != 0 {
			modes[typ] = "gitops"
		}
	}
	return modes
}

func allowedUnder(cmd *v1.Command, mode string, modes map[string]string) bool {
	cmd.ManagementMode, cmd.ResourceManagementModes = mode, modes
	return AllowsCommand(cmd)
}

// FuzzAllowsCommandImpliesImperative: a Kubernetes change executes only when
// every resource type it touches is imperative
// (docs/specs/gitops-management-policy.md, criterion 28). For any command:
//   - under gitops, or a mode that is neither imperative nor advanced, it never executes;
//   - under advanced, a map that is not complete and valid never lets it execute;
//   - allowed under an advanced map, it stays allowed when any type is set to
//     imperative, and is refused when any type it touches is set to gitops;
//   - under an advanced map with every type gitops it never executes.
func FuzzAllowsCommandImpliesImperative(f *testing.F) {
	f.Add(uint8(2), "", "kind: List\nitems:\n- kind: PersistentVolumeClaim\n- kind: StorageClass", "volumes", uint16(1<<5))
	f.Add(uint8(2), "", "kind: List\nitems:\n- kind: PersistentVolumeClaim\n- kind: StorageClass", "", uint16(1<<7))
	f.Add(uint8(3), "Deployment", "", "rook_operators", uint16(1<<11))
	f.Add(uint8(3), "StorageClass", "", "rook_operators", uint16(1<<5))
	f.Add(uint8(0), "", "kind: List\nitems:\n- kind: List\n  items:\n  - kind: VolumeGroupSnapshot", "", uint16(1<<8))
	f.Add(uint8(8), "", "", "", uint16(1<<7))
	f.Add(uint8(5), "PersistentVolume", "", "client_invented_type", uint16(0))
	f.Add(uint8(7), "CephCluster", "", "", uint16(1<<2))
	f.Fuzz(func(t *testing.T, form uint8, kind, manifest, scope string, gitops uint16) {
		cmd := fuzzPolicyCommand(form, kind, manifest, scope)
		if allowedUnder(cmd, "gitops", nil) || allowedUnder(cmd, "gitops", fuzzModes(gitops)) {
			t.Fatal("a GitOps policy let a Kubernetes change execute")
		}
		if allowedUnder(cmd, scope, fuzzModes(0)) && scope != "imperative" && scope != "advanced" {
			t.Fatalf("mode %q let a Kubernetes change execute", scope)
		}
		incomplete := fuzzModes(0)
		delete(incomplete, ResourceTypes()[int(gitops)%len(ResourceTypes())])
		if allowedUnder(cmd, "advanced", incomplete) {
			t.Fatal("an incomplete advanced map let a change execute")
		}
		invalid := fuzzModes(0)
		invalid[ResourceTypes()[int(gitops)%len(ResourceTypes())]] = scope
		if scope != "imperative" && scope != "gitops" && allowedUnder(cmd, "advanced", invalid) {
			t.Fatalf("an advanced map holding %q let a change execute", scope)
		}
		if allowedUnder(cmd, "advanced", fuzzModes(1<<len(ResourceTypes())-1)) {
			t.Fatal("an all-gitops advanced map let a change execute")
		}
		legacy := fuzzModes(1<<len(ResourceTypes()) - 1)
		delete(legacy, "object_stores")
		delete(legacy, "object_buckets")
		if allowedUnder(cmd, "advanced", legacy) {
			t.Fatal("an all-gitops ten-key map let a change execute")
		}
		modes := fuzzModes(gitops)
		if !allowedUnder(cmd, "advanced", modes) {
			return
		}
		touched, err := CommandResourceTypes(cmd)
		if err != nil {
			t.Fatalf("an allowed command has no resource types: %v", err)
		}
		for i, typ := range ResourceTypes() {
			relaxed := fuzzModes(gitops &^ (1 << i))
			if !allowedUnder(cmd, "advanced", relaxed) {
				t.Fatalf("setting %s to imperative refused an allowed change", typ)
			}
			stricter := fuzzModes(gitops | 1<<i)
			if slices.Contains(touched, typ) && allowedUnder(cmd, "advanced", stricter) {
				t.Fatalf("the change touches %s, set to gitops, and still executes", typ)
			}
		}
	})
}
