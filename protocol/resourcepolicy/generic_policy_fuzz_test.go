package resourcepolicy

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
)

// Properties of docs/specs/kubernetes-writes.md: what a generic write may
// never touch, for any input.

// neverGeneric lists the kinds with dedicated APIs: generic apply, patch and
// delete never admit them.
var neverGeneric = [][2]string{
	{"ceph.rook.io", "CephCluster"},
	{"", "PersistentVolume"},
	{"snapshot.storage.k8s.io", "VolumeSnapshotContent"},
	{"groupsnapshot.storage.k8s.io", "VolumeGroupSnapshotContent"},
	// The object storage routes hold the purge, dependents and pool gates
	// (docs/specs/object-storage.md, criterion 112).
	{"ceph.rook.io", "CephObjectStore"},
	{"objectbucket.io", "ObjectBucketClaim"},
	// The block pool and filesystem routes hold the mirroring, force-annotation,
	// data pool and pool name gates (docs/specs/rados-namespaces-and-subvolume-groups.md,
	// criterion 116).
	{"ceph.rook.io", "CephBlockPool"},
	{"ceph.rook.io", "CephFilesystem"},
}

// isNeverGeneric reports whether a kind has a dedicated API, in any case.
func isNeverGeneric(group, kind string) bool {
	for _, gk := range neverGeneric {
		if gk[0] == group && strings.EqualFold(gk[1], kind) {
			return true
		}
	}
	return false
}

// neverGenericDelete adds the kinds whose deletion cascades or detaches
// volumes.
func neverGenericDelete(group, kind string) bool {
	return isNeverGeneric(group, kind) ||
		group == "" && strings.EqualFold(kind, "Namespace") ||
		group == "apiextensions.k8s.io" && strings.EqualFold(kind, "CustomResourceDefinition") ||
		group == "csi.ceph.io" ||
		group == "storage.k8s.io" && (strings.EqualFold(kind, "CSIDriver") || strings.EqualFold(kind, "StorageClass")) ||
		group == "snapshot.storage.k8s.io" && strings.EqualFold(kind, "VolumeSnapshotClass")
}

func apiVersion(group string) string {
	if group == "" {
		return "v1"
	}
	return group + "/v1"
}

// For any group and kind: generic deletion refuses every protected kind, and
// generic patch and apply refuse every kind with a dedicated API.
func FuzzGenericWritesNeverAdmitManagedKinds(f *testing.F) {
	for _, gk := range neverGeneric {
		f.Add(gk[0], gk[1])
	}
	for _, gk := range [][2]string{{"", "Namespace"}, {"apiextensions.k8s.io", "CustomResourceDefinition"}, {"csi.ceph.io", "ClientProfile"}, {"storage.k8s.io", "CSIDriver"}, {"", "Pod"}, {"apps", "Deployment"}, {"ceph.rook.io", "cephcluster"}, {"", "persistentvolume"}, {"", "namespace"}, {"storage.k8s.io", "csidriver"}, {"storage.k8s.io", "StorageClass"}, {"storage.k8s.io", "storageclass"}, {"snapshot.storage.k8s.io", "VolumeSnapshotClass"}, {"snapshot.storage.k8s.io", "volumesnapshotclass"}, {"snapshot.storage.k8s.io", "volumesnapshotcontent"}, {"ceph.rook.io", "cephfilesystem"}} {
		f.Add(gk[0], gk[1])
	}
	// Criterion 90: spellings of a class that the cluster cannot resolve.
	for _, gk := range [][2]string{{"", "storageclass"}, {"Snapshot.Storage.K8s.io", "VolumeSnapshotClass"}, {"snapshot.storage.k8s.io ", "VolumeSnapshotClass"}, {"csi.ceph.io", ""}, {"", "Namespace "}} {
		f.Add(gk[0], gk[1])
	}
	f.Fuzz(func(t *testing.T, group, kind string) {
		// A target of no one exact spelling is refused as such by every validator; the managed-kind
		// properties below judge the targets that have one.
		if validateGroupKind(group, kind) != nil {
			if !errors.Is(ValidateGenericDeletion(group, kind), ErrInvalidTarget) || !errors.Is(ValidateGenericMutation(group, kind), ErrInvalidTarget) ||
				!errors.Is(ValidateGenericPatch(group, kind, "merge", `{"spec":{}}`), ErrInvalidTarget) {
				t.Fatalf("a target of no exact spelling was not refused as such: %q/%q", group, kind)
			}
			return
		}
		if neverGenericDelete(group, kind) && !errors.Is(ValidateGenericDeletion(group, kind), ErrManagedMutation) {
			t.Fatalf("generic deletion admitted %q/%q", group, kind)
		}
		if isNeverGeneric(group, kind) && !RequiresManagedMutation(group, kind) {
			t.Fatalf("%q/%q has a dedicated API, but the generic policy does not require it", group, kind)
		}
		if !RequiresManagedMutation(group, kind) {
			return
		}
		if !errors.Is(ValidateGenericPatch(group, kind, "merge", `{"spec":{}}`), ErrManagedMutation) {
			t.Fatalf("generic patch admitted %q/%q", group, kind)
		}
		doc, _ := json.Marshal(map[string]any{"apiVersion": apiVersion(group), "kind": kind, "metadata": map[string]any{"name": "x"}})
		if !errors.Is(ValidateGenericManifest(string(doc)), ErrManagedMutation) {
			t.Fatalf("generic apply admitted %q/%q", group, kind)
		}
	})
}

// For any bundle, a managed kind or a document declaring finalizers is
// refused wherever it appears: any position, nested in any depth of List (a
// GitOps plan expands Lists). A manifest with a List is never dispatched to an
// agent either (criterion 58).
func FuzzGenericManifestRefusesManagedDocumentsAnywhere(f *testing.F) {
	f.Add("ConfigMap", uint8(0), uint8(0), uint8(0), false)
	f.Add("Deployment", uint8(1), uint8(2), uint8(3), false)
	f.Add("Pod", uint8(2), uint8(1), uint8(1), true)
	f.Add("Secret", uint8(3), uint8(4), uint8(0), true)
	f.Fuzz(func(t *testing.T, benignKind string, protected, depth, position uint8, finalizers bool) {
		benign := map[string]any{"apiVersion": "v1", "kind": benignKind, "metadata": map[string]any{"name": "ok"}}
		var bad map[string]any
		if finalizers {
			bad = map[string]any{"apiVersion": "v1", "kind": benignKind, "metadata": map[string]any{"name": "f", "finalizers": []any{}}}
		} else {
			gk := neverGeneric[int(protected)%len(neverGeneric)]
			bad = map[string]any{"apiVersion": apiVersion(gk[0]), "kind": gk[1], "metadata": map[string]any{"name": "m"}}
		}
		for range depth % 4 {
			bad = map[string]any{"apiVersion": "v1", "kind": "List", "items": []any{benign, bad}}
		}
		docs := make([]string, 0, 4)
		for i := range 4 {
			doc := benign
			if i == int(position%4) {
				doc = bad
			}
			raw, _ := json.Marshal(doc)
			docs = append(docs, string(raw))
		}
		manifest := strings.Join(docs, "\n---\n")
		if err := ValidateGenericManifest(manifest); err == nil {
			t.Fatalf("generic apply admitted a managed document: %v", docs)
		}
		// A List is refused as one, unless the stream does not decode.
		if err := RefuseListManifest(manifest); depth%4 > 0 && (err == nil || !errors.Is(err, ErrListManifest) && !strings.HasPrefix(err.Error(), "invalid manifest")) {
			t.Fatalf("a List would be dispatched: %v: %v", docs, err)
		}
	})
}

// finalizerPath is what removing or replacing could strip finalizers from.
func finalizerPath(path string) bool {
	return path == "" || path == "/metadata" || path == "/metadata/finalizers" || strings.HasPrefix(path, "/metadata/finalizers/")
}

// For any JSON patch operation, an operation other than test that writes the
// finalizers (or a parent of them), or moves them away, is refused. For any
// merge or strategic patch, touching metadata.finalizers, replacing metadata,
// or using a strategic directive on the root or metadata is refused.
func FuzzGenericPatchNeverTouchesFinalizers(f *testing.F) {
	f.Add("remove", "/metadata/finalizers", "", "finalizers", "")
	f.Add("remove", "/metadata/finalizers/0", "", "labels", "")
	f.Add("move", "/metadata/labels/x", "/metadata/finalizers/0", "labels", "")
	f.Add("replace", "/metadata", "", "$patch", "")
	f.Add("add", "/spec/replicas", "", "labels", "$retainKeys")
	f.Add("test", "/metadata/finalizers", "", "annotations", "")
	f.Fuzz(func(t *testing.T, op, path, from, metadataKey, rootKey string) {
		ops, _ := json.Marshal([]map[string]any{{"op": "test", "path": "/metadata/uid", "value": "u"}, {"op": op, "path": path, "from": from, "value": nil}})
		jsonErr := ValidateGenericPatch("", "Pod", "json", string(ops))
		if op != "test" && (finalizerPath(path) || op == "move" && finalizerPath(from)) && jsonErr == nil {
			t.Fatalf("JSON patch %s %q from %q admitted", op, path, from)
		}

		for _, patchType := range []string{"merge", "strategic"} {
			patch, _ := json.Marshal(map[string]any{rootKey: map[string]any{}, "metadata": map[string]any{metadataKey: nil}})
			err := ValidateGenericPatch("", "Pod", patchType, string(patch))
			touches := metadataKey == "finalizers" || strings.HasPrefix(metadataKey, "$") || strings.HasPrefix(rootKey, "$")
			if touches && err == nil {
				t.Fatalf("%s patch %s admitted", patchType, patch)
			}
		}
	})
}

// kubernetesProtectedPointer reports whether Kubernetes' JSON Patch library
// (gopkg.in/evanphx/json-patch.v4), resolving pointer, addresses the whole
// document, metadata, the finalizers or one of them. It splits on "/",
// drops the first segment without checking that it is empty and unescapes
// "~1" and "~0" in each of the others; a pointer with no "/" is the whole
// document.
func kubernetesProtectedPointer(pointer string) bool {
	segments := strings.Split(pointer, "/")
	if len(segments) < 2 {
		return true
	}
	segments = segments[1:]
	for i, segment := range segments {
		segments[i] = strings.ReplaceAll(strings.ReplaceAll(segment, "~1", "/"), "~0", "~")
	}
	return segments[0] == "metadata" && (len(segments) == 1 || segments[1] == "finalizers")
}

// kubernetesPatchTouchesFinalizers is the oracle of the finalizer rule: the
// patch as Kubernetes reads it removes, replaces or moves the finalizers or
// metadata. A JSON patch is read by Kubernetes' JSON Patch library (exact
// member names, the last of two equal members); an operation other than test
// whose path, or a move whose from, is protected touches them. A merge or
// strategic patch is read as encoding/json reads an object (exact names, the
// last of two equal members); a metadata that is not an object, metadata
// finalizers and a strategic directive on the root or metadata touch them.
// A patch Kubernetes cannot decode touches nothing.
func kubernetesPatchTouchesFinalizers(patchType, data string) bool {
	if patchType == "json" {
		ops, err := jsonpatch.DecodePatch([]byte(data))
		if err != nil {
			return false
		}
		for _, op := range ops {
			if op.Kind() == "test" {
				continue
			}
			path, _ := op.Path()
			from, fromErr := op.From()
			if kubernetesProtectedPointer(path) || op.Kind() == "move" && fromErr == nil && kubernetesProtectedPointer(from) {
				return true
			}
		}
		return false
	}
	var patch map[string]json.RawMessage
	if json.Unmarshal([]byte(data), &patch) != nil {
		return false
	}
	for key := range patch {
		if strings.HasPrefix(key, "$") {
			return true
		}
	}
	raw, present := patch["metadata"]
	if !present {
		return false
	}
	var metadata map[string]json.RawMessage
	if json.Unmarshal(raw, &metadata) != nil || metadata == nil {
		return true
	}
	for key := range metadata {
		if key == "finalizers" || strings.HasPrefix(key, "$") {
			return true
		}
	}
	return false
}

// For any patch bytes, read as Kubernetes reads them: a JSON patch any of
// whose operations other than test removes, replaces or moves the finalizers
// or metadata is refused by the generic policy and by the write scope of a
// legacy patch outside the two recovery kinds (criteria 13 and 36), whatever
// its spelling: case-variant or repeated members, unrooted pointers, escapes.
// The oracle is Kubernetes' own decoder, never the guards' (criterion 49).
func FuzzRawPatchBytesNeverTouchFinalizers(f *testing.F) {
	for _, data := range ambiguousPatches {
		f.Add(data)
	}
	for _, data := range []string{
		`[{"op":"remove","path":"/metadata/finalizers"}]`,
		`[{"op":"remove","path":"/metadata/finalizers","PATH":"/spec/x"}]`,
		`[{"op":"replace","path":"/metadata","value":{"name":"x"}}]`,
		`[{"op":"move","from":"/metadata/finalizers/0","path":"/spec/kept"}]`,
		`[{"op":"remove","path":"/meta~0data/finalizers"}]`,
		`[{"op":"add","path":"/metadata/finalizers/-","value":"extra"}]`,
		`[{"op":"test","path":"/metadata/finalizers","value":["protect"]},{"op":"add","path":"/metadata/labels/a","value":"b"}]`,
		`[{"op":"copy","from":"/metadata/finalizers","path":"/spec/saved"}]`,
		`[{"op":"replace","path":"","value":{}}]`,
		`[{"op":"remove","path":"/metadata/labels/a"}]`,
	} {
		f.Add(data)
	}
	f.Fuzz(func(t *testing.T, data string) {
		if !kubernetesPatchTouchesFinalizers("json", data) {
			return
		}
		if ValidateGenericPatch("", "Pod", "json", data) == nil {
			t.Fatalf("generic policy admitted %s, which Kubernetes reads as touching the finalizers or metadata", data)
		}
		if ValidateCommandScope(patch("", "ConfigMap", "rook-ceph", "json", data), testScope) == nil {
			t.Fatalf("write scope admitted the legacy patch %s, which Kubernetes reads as touching the finalizers or metadata", data)
		}
	})
}

// finalizedObject is what the finalizer guard protects: an object whose
// finalizers a patch must never change.
const finalizedObject = `{"metadata":{"name":"x","uid":"u","finalizers":["protect"],"labels":{"a":"b"}},"spec":{"a":{"b":1},"list":[1,2]}}`

// For any patch bytes: when the generic policy admits a patch, Kubernetes'
// own JSON Patch and merge patch libraries, applied to those very bytes,
// leave metadata.finalizers unchanged (criterion 49). The property is stated
// against the library the apiserver runs, not against the guard's reading.
func FuzzGenericPatchNeverStripsFinalizersInKubernetes(f *testing.F) {
	for _, data := range ambiguousPatches {
		f.Add(data, false)
	}
	for _, data := range []string{
		`[{"op":"add","path":"/metadata/labels/c","value":"d"}]`,
		`[{"op":"copy","from":"/metadata/finalizers","path":"/spec/saved"}]`,
		`[{"op":"test","path":"/metadata/finalizers/0","value":"protect"},{"op":"replace","path":"/spec/a/b","value":2}]`,
		`[{"value":3,"path":"/spec/a/b","op":"replace"}]`,
		`[{"op":"move","from":"/spec/list/0","path":"/spec/first"}]`,
		`[{"op":"remove","path":"/metadata/finalizers"},{"op":"add","path":"/metadata/finalizer\u017f","value":["protect"]}]`,
	} {
		f.Add(data, false)
	}
	for _, data := range []string{`{"metadata":{"labels":{"c":"d"}}}`, `{"metadata":{"finalizers":null},"metadata":{}}`, `{"spec":{"a":null}}`, `{"metadata":{"finalizers":null,"finalizer\u017f":["protect"]}}`} {
		f.Add(data, true)
	}
	f.Fuzz(func(t *testing.T, data string, merge bool) {
		patchType := "json"
		if merge {
			patchType = "merge"
		}
		if ValidateGenericPatch("", "ConfigMap", patchType, data) != nil {
			return
		}
		if ops, _ := DecodeJSONPatch(data); strings.Count(EncodeJSONPatch(ops), `"op":"copy"`) > 8 {
			return // each copy may double the object
		}
		var after []byte
		var err error
		if merge {
			after, err = jsonpatch.MergePatch([]byte(finalizedObject), []byte(data))
		} else {
			var decoded jsonpatch.Patch
			if decoded, err = jsonpatch.DecodePatch([]byte(data)); err == nil {
				after, err = decoded.Apply([]byte(finalizedObject))
			}
		}
		if err != nil {
			return // Kubernetes refuses the patch: nothing changes.
		}
		// Read by exact member name, as the apiserver decodes objects: a Go
		// struct field would also match a case-folded member such as
		// "finalizer\u017f" (U+017F folds to s) and miss the real finalizers
		// being gone.
		var object map[string]any
		if json.Unmarshal(after, &object) != nil {
			t.Fatalf("admitted %s patch %s left an unreadable object: %s", patchType, data, after)
		}
		metadata, _ := object["metadata"].(map[string]any)
		if !reflect.DeepEqual(metadata["finalizers"], []any{"protect"}) {
			t.Fatalf("admitted %s patch %s changed the finalizers: %s", patchType, data, after)
		}
	})
}

// A List is read without case: a lowercase "list" must still be walked, so a
// managed kind inside it is refused like a bare one.
func TestGenericManifestWalksALowercaseList(t *testing.T) {
	manifest := "apiVersion: v1\nkind: list\nitems:\n- apiVersion: ceph.rook.io/v1\n  kind: CephCluster\n  metadata: {name: x, namespace: rook-ceph}\n"
	if err := ValidateGenericManifest(manifest); err == nil {
		t.Fatal("a managed kind inside a lowercase list was admitted")
	}
}
