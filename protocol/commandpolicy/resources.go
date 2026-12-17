package commandpolicy

import (
	"fmt"
	"io"
	"slices"
	"strings"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

const AdvancedCapability = "management-policy-v2"

// AdvancedCapabilityV3 (commandpolicy.AdvancedCapabilityV3) marks an agent that applies the twelve-type vocabulary
// (object_stores and object_buckets separate from other_resources).
const AdvancedCapabilityV3 = "management-policy-v3"

// ResourceTypes returns a copy of the public, closed policy vocabulary.
func ResourceTypes() []string {
	return []string{"rook_operators", "csi_operators", "ceph_clusters", "block_pools", "filesystems", "storage_classes", "snapshot_classes", "volumes", "snapshots", "object_stores", "object_buckets", "other_resources"}
}

// legacyResourceTypes is the ten-type vocabulary that predates object_stores
// and object_buckets.
func legacyResourceTypes() []string {
	var out []string
	for _, key := range ResourceTypes() {
		if key != "object_stores" && key != "object_buckets" {
			out = append(out, key)
		}
	}
	return out
}

// NormalizeModes returns the twelve-key form of a valid advanced map: a legacy
// ten-key map copies other_resources into the two new keys. The input is never
// modified. An invalid map is returned as a copy, unchanged.
func NormalizeModes(modes map[string]string) map[string]string {
	out := make(map[string]string, len(ResourceTypes()))
	for k, v := range modes {
		out[k] = v
	}
	if len(modes) == len(legacyResourceTypes()) {
		for _, key := range []string{"object_stores", "object_buckets"} {
			if _, ok := out[key]; !ok {
				if v, ok := modes["other_resources"]; ok {
					out[key] = v
				}
			}
		}
	}
	return out
}

// WireModes (commandpolicy.WireModes) projects a normalized map for the agent's vocabulary: twelve keys
// for an agent that advertised management-policy-v3, ten otherwise.
func WireModes(modes map[string]string, v3 bool) map[string]string {
	n := NormalizeModes(modes)
	if v3 {
		return n
	}
	delete(n, "object_stores")
	delete(n, "object_buckets")
	return n
}

func ValidateModes(mode string, modes map[string]string) error {
	if mode != "advanced" {
		if (mode != "imperative" && mode != "gitops") || len(modes) != 0 {
			return fmt.Errorf("invalid management policy")
		}
		return nil
	}
	keys := ResourceTypes()
	if len(modes) == len(legacyResourceTypes()) {
		keys = legacyResourceTypes()
	} else if len(modes) != len(keys) {
		return fmt.Errorf("advanced mode requires a mode for every resource type")
	}
	for _, key := range keys {
		if modes[key] != "imperative" && modes[key] != "gitops" {
			return fmt.Errorf("invalid mode for %s", key)
		}
	}
	return nil
}

// ResourceType also accepts server-owned inventory kinds and wizard identifiers.
func ResourceType(kind string) string {
	switch strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(kind, "-", ""), "_", "")) {
	case "objectstore", "cephobjectstore", "objectstoreuser", "objectstoreuseradopt", "cephobjectstoreuser", "cephobjectrealm", "cephobjectzonegroup", "cephobjectzone", "cephobjectstoreaccount",
		"objectrealm", "objectzonegroup", "objectzone", "objectrealmadopt", "objectzonegroupadopt", "objectzoneadopt",
		"buckettopic", "cephbuckettopic", "bucketnotification", "cephbucketnotification":
		return "object_stores"
	case "objectbucket", "objectbucketclaim", "bucket", "bucketclaim", "bucketclass", "bucketaccess", "bucketaccessclass", "cephcosidriver":
		return "object_buckets"
	case "rookoperator", "rookoperators":
		return "rook_operators"
	case "csioperator", "csioperators", "csidriver", "operatorconfig", "csioperatorconfig", "clientprofile", "cephconnection", "driver":
		return "csi_operators"
	case "cluster", "cephcluster", "cephclusters":
		return "ceph_clusters"
	case "blockpool", "cephblockpool", "blockpools", "radosnamespace", "cephblockpoolradosnamespace", "rbdmirror", "cephrbdmirror":
		// The rbd-mirror daemons and the rbdmirror wizard belong to the pools they replicate (docs/specs/mirroring.md, criterion 35).
		return "block_pools"
	case "filesystem", "cephfilesystem", "filesystemdatapool", "filesystems", "subvolumegroup", "cephfilesystemsubvolumegroup", "cephfilesystemmirror":
		return "filesystems"
	case "storageclass", "storageclasses":
		return "storage_classes"
	case "volumesnapshotclass", "volumegroupsnapshotclass", "snapshotclasses":
		return "snapshot_classes"
	case "volume", "volumes", "persistentvolume", "persistentvolumeclaim", "volumefromsnapshot", "volumesfromgroupsnapshot",
		"volumereplication", "volumereplicationclass", "networkfence", "networkfenceclass":
		// A claim's replication and the fence of its clients belong to the volumes they protect
		// (docs/specs/mirroring-failover.md, D12).
		return "volumes"
	case "snapshot", "snapshots", "volumesnapshot", "volumesnapshotcontent", "volumegroupsnapshot", "volumegroupsnapshotcontent":
		return "snapshots"
	default:
		return "other_resources"
	}
}

// CommandResourceTypes checks every explicit resource in a command. Ancillary
// objects in a server-authored operation inherit its scope. Generic commands
// never receive such a scope from an HTTP client.
func CommandResourceTypes(cmd *v1.Command) ([]string, error) {
	scope := cmd.GetManagementResourceType()
	if scope != "" && !slices.Contains(ResourceTypes(), scope) {
		return nil, fmt.Errorf("invalid management resource type")
	}
	var types []string
	add := func(kind string) {
		typ := ResourceType(kind)
		if typ == "other_resources" && scope != "" {
			typ = scope
		}
		if !slices.Contains(types, typ) {
			types = append(types, typ)
		}
	}
	if scope != "" {
		types = append(types, scope)
	}
	var manifest string
	switch r := cmd.Payload.(type) {
	case *v1.Command_CephxMountMaintenanceRequest:
		// Node maintenance affects workloads across resource scopes. An ancillary
		// scope must never hide node/pod or volume writes from advanced policies.
		types = []string{"ceph_clusters", "volumes", "other_resources"}
	case *v1.Command_NodeMaintenanceRequest:
		// A node maintenance cordons a node and evicts pods of every
		// namespace: the cluster's scope and the scope of everything else.
		types = []string{"ceph_clusters", "other_resources"}
	case *v1.Command_MirrorPeeringRequest:
		// A pairing writes a Secret and patches the destination pool: the
		// block_pools scope (docs/specs/mirroring.md, D10 and criterion 35), so a
		// pairing runs only where block_pools executes.
		types = []string{"block_pools"}
	case *v1.Command_MirrorFailoverRequest:
		// A failover writes replications, recovered volumes and claims, and a
		// fence, all of them volumes' business (docs/specs/mirroring-failover.md,
		// criterion 35): it runs only where volumes execute.
		types = []string{"volumes"}
	case *v1.Command_ApplyYamlRequest:
		manifest = r.ApplyYamlRequest.GetYaml()
	case *v1.Command_GenericApplyYamlRequest:
		manifest = r.GenericApplyYamlRequest.GetYaml()
	case *v1.Command_CreateYamlRequest:
		manifest = r.CreateYamlRequest.GetYaml()
	case *v1.Command_UpdateResourceRequest:
		add(r.UpdateResourceRequest.GetKind())
	case *v1.Command_GenericUpdateResourceRequest:
		add(r.GenericUpdateResourceRequest.GetKind())
	case *v1.Command_DeleteResourceRequest:
		add(r.DeleteResourceRequest.GetKind())
	case *v1.Command_GenericDeleteResourceRequest:
		add(r.GenericDeleteResourceRequest.GetKind())
	case *v1.Command_DeleteResourceIfUidRequest:
		add(r.DeleteResourceIfUidRequest.GetResource().GetKind())
	case *v1.Command_RestartResourceRequest:
		add(r.RestartResourceRequest.GetKind())
	default:
		return nil, fmt.Errorf("command is not a Kubernetes mutation")
	}
	if err := collectManifestKinds(manifest, add); err != nil {
		return nil, err
	}

	if len(types) == 0 {
		return nil, fmt.Errorf("mutation has no resource type")
	}
	slices.Sort(types)
	return types, nil
}

func AllowsCommand(cmd *v1.Command) bool {
	if cmd.GetManagementMode() == "imperative" {
		return true
	}
	if cmd.GetManagementMode() != "advanced" || ValidateModes("advanced", cmd.GetResourceManagementModes()) != nil {
		return false
	}
	types, err := CommandResourceTypes(cmd)
	if err != nil {
		return false
	}
	modes := NormalizeModes(cmd.ResourceManagementModes)
	for _, typ := range types {
		if modes[typ] != "imperative" {
			return false
		}
	}
	return true
}

func collectManifestKinds(manifest string, add func(string)) error {
	decoder := yaml.NewYAMLOrJSONDecoder(strings.NewReader(manifest), 4096)

	for {
		var obj map[string]any
		err := decoder.Decode(&obj)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if len(obj) != 0 {
			if err := visitManifestKinds(obj, 0, add); err != nil {
				return err
			}
		}
	}
	return nil
}

func visitManifestKinds(obj map[string]any, depth int, add func(string)) error {
	if depth > 10 {
		return fmt.Errorf("manifest nesting exceeds policy limit")
	}
	kind, _ := obj["kind"].(string)
	if kind == "List" {
		return visitManifestList(obj, depth, add)
	} else {
		if kind == "" {
			return fmt.Errorf("manifest kind is required")
		}
		add(kind)
	}
	return nil
}

func visitManifestList(obj map[string]any, depth int, add func(string)) error {
	items, ok := obj["items"].([]any)
	if !ok || len(items) == 0 {
		return fmt.Errorf("empty or invalid manifest List")
	}
	for _, item := range items {
		child, ok := item.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid manifest item")
		}
		if err := visitManifestKinds(child, depth+1, add); err != nil {
			return err
		}
	}
	return nil
}
