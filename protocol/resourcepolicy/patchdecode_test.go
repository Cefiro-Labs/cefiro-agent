package resourcepolicy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

// Strict patch decoding (docs/specs/kubernetes-writes.md, criterion 49).

func TestStrictPatchDecoderRefusesAmbiguousPatches(t *testing.T) {
	for name, data := range map[string]string{
		"case-variant op":         `[{"Op":"remove","path":"/a"}]`,
		"case-variant path":       `[{"op":"remove","PATH":"/a"}]`,
		"case-variant from":       `[{"op":"move","From":"/a","path":"/b"}]`,
		"case-variant value":      `[{"op":"add","path":"/a","Value":1}]`,
		"variant beside the real": `[{"op":"remove","path":"/a","Op":"test"}]`,
		"unknown member":          `[{"op":"remove","path":"/a","comment":"x"}]`,
		"repeated member":         `[{"op":"remove","path":"/a","path":"/b"}]`,
		"repeated through escape": `[{"op":"test","\u006fp":"remove","path":"/a","value":1}]`,
		"repeated inside a value": `[{"op":"add","path":"/a","value":{"b":1,"b":2}}]`,
		"op outside RFC 6902":     `[{"op":"Add","path":"/a","value":1}]`,
		"op not a string":         `[{"op":null,"path":"/a"}]`,
		"missing op":              `[{"path":"/a"}]`,
		"missing path":            `[{"op":"remove"}]`,
		"path not a string":       `[{"op":"remove","path":null}]`,
		"missing value":           `[{"op":"replace","path":"/a"}]`,
		"missing from":            `[{"op":"copy","path":"/a"}]`,
		"unrooted path":           `[{"op":"remove","path":"a/b"}]`,
		"unrooted from":           `[{"op":"move","from":"x/a","path":"/b"}]`,
		"unrooted unused from":    `[{"op":"remove","from":"x/a","path":"/b"}]`,
		"invalid escape":          `[{"op":"remove","path":"/a~2"}]`,
		"trailing tilde":          `[{"op":"remove","path":"/a~"}]`,
		"operation not an object": `["remove"]`,
		"patch not an array":      `{"op":"remove","path":"/a"}`,
		"null patch":              `null`,
		"trailing data":           `[] []`,
		"invalid UTF-8":           "[{\"op\":\"add\",\"path\":\"/a\",\"value\":\"\xff\"}]",
		"too deep":                `[{"op":"add","path":"/a","value":` + strings.Repeat("[", maxPatchDepth+1) + strings.Repeat("]", maxPatchDepth+1) + `}]`,
	} {
		t.Run(name, func(t *testing.T) {
			if ops, err := DecodeJSONPatch(data); !errors.Is(err, ErrInvalidPatch) {
				t.Fatalf("decoded %s as %+v (%v)", data, ops, err)
			}
			if _, err := CanonicalPatch("json", data); !errors.Is(err, ErrInvalidPatch) {
				t.Fatalf("canonicalized %s (%v)", data, err)
			}
		})
	}
	for name, data := range map[string]string{
		"repeated member":       `{"spec":{},"spec":null}`,
		"empty member name":     `{"":0,"spec":{"quota":"20Gi"}}`,
		"empty name null":       `{"":null,"spec":{"quota":"20Gi"}}`,
		"empty deep name":       `{"spec":{"":1}}`,
		"repeated deep member":  `{"spec":{"a":[{"b":1,"b":2}]}}`,
		"repeated through esc.": `{"spec":1,"\u0073pec":2}`,
		"array":                 `[]`,
		"null":                  `null`,
		"scalar":                `"x"`,
		"trailing data":         `{} {}`,
		"empty":                 ``,
	} {
		t.Run("object "+name, func(t *testing.T) {
			if _, err := DecodePatchObject(data); !errors.Is(err, ErrInvalidPatch) {
				t.Fatalf("decoded %s (%v)", data, err)
			}
			for _, patchType := range []string{"merge", "strategic", ""} {
				if _, err := CanonicalPatch(patchType, data); !errors.Is(err, ErrInvalidPatch) {
					t.Fatalf("canonicalized %s patch %s (%v)", patchType, data, err)
				}
			}
		})
	}
	if _, err := CanonicalPatch("yaml", `{}`); !errors.Is(err, ErrInvalidPatch) {
		t.Fatalf("unknown patch type canonicalized: %v", err)
	}
}

// The canonical form is compact, keeps only the members each operation uses
// in the order op, from, path, value, keeps object members in order and number
// literals verbatim, and is its own canonical form.
func TestCanonicalPatchEncoding(t *testing.T) {
	for _, tc := range []struct{ patchType, data, want string }{
		{"json", ` [ {"value" : {"z":1, "a":[1.50, -0, 1e3]}, "path":"/spec/x", "op":"add"} ] `, `[{"op":"add","path":"/spec/x","value":{"z":1,"a":[1.50,-0,1e3]}}]`},
		{"json", `[{"op":"remove","path":"/a","value":"ignored","from":"/ignored"}]`, `[{"op":"remove","path":"/a"}]`},
		{"json", `[{"path":"/b","from":"","op":"copy"}]`, `[{"op":"copy","from":"","path":"/b"}]`},
		{"json", `[{"op":"replace","path":"","value":{}}]`, `[{"op":"replace","path":"","value":{}}]`},
		{"json", `[{"op":"test","path":"/a~1b~0c","value":null}]`, `[{"op":"test","path":"/a~1b~0c","value":null}]`},
		{"json", `[{"op":"add","path":"/\u0061","value":"\u0041<&>"}]`, `[{"op":"add","path":"/a","value":"A\u003c\u0026\u003e"}]`},
		{"json", `[]`, `[]`},
		{"merge", "{ \"spec\" : { \"b\" : null , \"a\" : [ ] } }\n", `{"spec":{"b":null,"a":[]}}`},
		{"strategic", `{"metadata":{"$deleteFromPrimitiveList/finalizers":["x"]}}`, `{"metadata":{"$deleteFromPrimitiveList/finalizers":["x"]}}`},
		{"", `{}`, `{}`},
	} {
		t.Run(tc.data, func(t *testing.T) {
			got, err := CanonicalPatch(tc.patchType, tc.data)
			if err != nil || got != tc.want {
				t.Fatalf("canonical %s = %s (%v), want %s", tc.data, got, err, tc.want)
			}
			if again, err := CanonicalPatch(tc.patchType, got); err != nil || again != got {
				t.Fatalf("canonical form is not stable: %s -> %s (%v)", got, again, err)
			}
		})
	}
}

// patchTargets are documents the differential property applies patches to,
// encoded as Kubernetes encodes objects (encoding/json).
var patchTargets = func() [][]byte {
	var out [][]byte
	for _, doc := range []any{
		map[string]any{
			"metadata": map[string]any{"name": "x", "finalizers": []any{"a", "b"}, "labels": map[string]any{"k": "v", "a/b": "slash", "~c": "tilde"}},
			"spec":     map[string]any{"a": map[string]any{"b": []any{1, 2, map[string]any{"c": nil}}}, "html": "<&>", "n": 1.5, "": map[string]any{"": true}},
		},
		[]any{1, map[string]any{"a": []any{"x"}}},
	} {
		raw, err := json.Marshal(doc)
		if err != nil {
			panic(err)
		}
		out = append(out, raw)
	}
	return out
}()

func sameJSON(a, b []byte) bool {
	decode := func(raw []byte) (any, error) {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var v any
		return v, dec.Decode(&v)
	}
	va, errA := decode(a)
	vb, errB := decode(b)
	return errA == nil && errB == nil && reflect.DeepEqual(va, vb)
}

// For any bytes: whatever DecodeJSONPatch accepts, Kubernetes' JSON Patch
// library (gopkg.in/evanphx/json-patch.v4, what kube-apiserver runs) decodes
// too and reads the same operations: the same op, path and from, with every
// pointer "" or "/"-rooted. The canonical re-encoding is stable and, applied
// by that library, gives the same document as the original bytes whenever the
// original applies; it can only differ where the library compares a test
// value byte for byte and the original spelled an equal value differently.
func FuzzJSONPatchDecoderMatchesEvanphx(f *testing.F) {
	for _, data := range ambiguousPatches {
		f.Add(data)
	}
	for _, data := range []string{
		`[{"op":"remove","PATH":"/metadata/labels/k"}]`,
		`[{"op":"add","Path":"/spec/x","value":1}]`,
		`[{"OP":"remove","path":"/spec/a"}]`,
		`[{"op":"move","FROM":"/spec/a","path":"/spec/b"}]`,
		`[{"op":"move","from":"/spec/a","path":"/spec/z"}]`,
		`[{"op":"copy","from":"/metadata/labels","path":"/spec/copied"}]`,
		`[{"op":"test","path":"/spec/html","value":"<&>"},{"op":"remove","path":"/spec/html"}]`,
		`[{"op":"test","path":"/spec/n","value":1.5},{"op":"replace","path":"/spec/n","value":2}]`,
		`[{"op":"test","path":"/spec/html","value":"\u003c\u0026\u003e"}]`,
		`[{"op":"add","path":"/metadata/labels/a~1b","value":"x"},{"op":"remove","path":"/metadata/labels/~0c"}]`,
		`[{"op":"replace","path":"","value":{"kind":"Other"}}]`,
		`[{"op":"add","path":"/1/a/-","value":"y"},{"op":"remove","path":"/0"}]`,
		`[{"op":"remove","path":"/spec//"}]`,
		`[{"op":"add","path":"/spec/a/b/-1","value":0}]`,
		`[{"value":{"z":1,"a":2},"path":"/spec/obj","op":"add","from":"/ignored"}]`,
		`[]`,
	} {
		f.Add(data)
	}
	f.Fuzz(func(t *testing.T, data string) {
		ops, err := DecodeJSONPatch(data)
		if err != nil {
			return
		}
		library, err := jsonpatch.DecodePatch([]byte(data))
		if err != nil {
			t.Fatalf("accepted %s, which Kubernetes cannot decode: %v", data, err)
		}
		if len(library) != len(ops) {
			t.Fatalf("accepted %d operations in %s, Kubernetes reads %d", len(ops), data, len(library))
		}
		copies, tests := 0, false
		for i, op := range ops {
			if kind := library[i].Kind(); kind != op.Op {
				t.Fatalf("operation %d of %s: decoded op %q, Kubernetes reads %q", i, data, op.Op, kind)
			}
			if path, err := library[i].Path(); err != nil || path != op.Path {
				t.Fatalf("operation %d of %s: decoded path %q, Kubernetes reads %q (%v)", i, data, op.Path, path, err)
			}
			if op.Op == "move" || op.Op == "copy" {
				if from, err := library[i].From(); err != nil || from != op.From {
					t.Fatalf("operation %d of %s: decoded from %q, Kubernetes reads %q (%v)", i, data, op.From, from, err)
				}
			}
			for _, pointer := range []string{op.Path, op.From} {
				if pointer != "" && pointer[0] != '/' {
					t.Fatalf("operation %d of %s: accepted unrooted pointer %q", i, data, pointer)
				}
			}
			if op.Op == "copy" {
				copies++
			}
			tests = tests || op.Op == "test"
		}
		canonical := EncodeJSONPatch(ops)
		again, err := DecodeJSONPatch(canonical)
		if err != nil || !reflect.DeepEqual(again, ops) || EncodeJSONPatch(again) != canonical {
			t.Fatalf("canonical form %s of %s does not decode to the same operations (%v)", canonical, data, err)
		}
		if copies > 8 {
			return // each copy may double the document
		}
		canonicalLibrary, err := jsonpatch.DecodePatch([]byte(canonical))
		if err != nil {
			t.Fatalf("Kubernetes cannot decode canonical %s: %v", canonical, err)
		}
		for _, target := range patchTargets {
			original, originalErr := library.Apply(target)
			reencoded, reencodedErr := canonicalLibrary.Apply(target)
			switch {
			case originalErr == nil && reencodedErr != nil:
				t.Fatalf("%s applies, its canonical form %s does not: %v", data, canonical, reencodedErr)
			case originalErr == nil && !sameJSON(original, reencoded):
				t.Fatalf("%s and its canonical form %s differ: %s vs %s", data, canonical, original, reencoded)
			case originalErr != nil && reencodedErr == nil && !tests:
				t.Fatalf("%s fails (%v), its canonical form %s applies", data, originalErr, canonical)
			}
		}
	})
}

// podObject is a strategic merge target: lists with merge keys (containers,
// env, volumes) and a primitive list (finalizers).
const podObject = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p","finalizers":["a","b"],"labels":{"k":"v","html":"<&>"}},"spec":{"containers":[{"name":"c","image":"i","env":[{"name":"E","value":"1"}]}],"volumes":[{"name":"v","emptyDir":{}}],"priority":1}}`

// applyOrError turns a library panic into an error, as the apiserver does.
func applyOrError(apply func() ([]byte, error)) (out []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return apply()
}

// For any bytes: whatever DecodePatchObject accepts, its canonical
// re-encoding is stable and, applied by Kubernetes' merge patch library
// (gopkg.in/evanphx/json-patch.v4) and its strategic merge patch library
// (k8s.io/apimachinery strategicpatch), gives the same object as the
// original bytes, and fails where they fail (criterion 50).
func FuzzPatchObjectCanonicalFormMatchesKubernetes(f *testing.F) {
	for _, data := range []string{
		`{"metadata":{"labels":{"c":"d"}}}`,
		"{ \"metadata\" : { \"labels\" : { \"k\" : null } } }",
		`{"\u006detadata":{"labels":{"html":"\u003c\u0026\u003e"}}}`,
		`{"spec":{"priority":1.50,"containers":[{"name":"c","image":"j"}]}}`,
		`{"spec":{"containers":[{"name":"d","image":"k"}],"$setElementOrder/containers":[{"name":"d"},{"name":"c"}]}}`,
		`{"spec":{"containers":[{"name":"c","$patch":"delete"}]}}`,
		`{"metadata":{"$deleteFromPrimitiveList/finalizers":["a"]}}`,
		`{"metadata":{"finalizers":null},"spec":{"volumes":[{"name":"w","emptyDir":{}}]}}`,
		`{"$patch":"replace","kind":"Pod","apiVersion":"v1","metadata":{"name":"p"}}`,
		`{"spec":{"$retainKeys":["containers"],"containers":[]}}`,
		`{"spec":{"a":{"b":{"c":null}},"n":1e3,"z":-0}}`,
		`{"spec":{"hostNetwork":false,"enableServiceLinks":true}}`,
		`{"":{"":[{"":1}]}}`,
		`{}`,
	} {
		f.Add(data, false)
		f.Add(data, true)
	}
	f.Fuzz(func(t *testing.T, data string, strategic bool) {
		patchType, apply := "merge", func(target, patch []byte) ([]byte, error) { return jsonpatch.MergePatch(target, patch) }
		targets := [][]byte{patchTargets[0], []byte(podObject)}
		if strategic {
			patchType, apply = "strategic", func(target, patch []byte) ([]byte, error) {
				return strategicpatch.StrategicMergePatch(target, patch, corev1.Pod{})
			}
			targets = [][]byte{[]byte(podObject)}
		}
		if _, err := DecodePatchObject(data); err != nil {
			return
		}
		canonical, err := CanonicalPatch(patchType, data)
		if err != nil {
			t.Fatalf("decoded %s, cannot canonicalize it: %v", data, err)
		}
		if again, err := CanonicalPatch(patchType, canonical); err != nil || again != canonical {
			t.Fatalf("canonical form %s of %s is not stable: %s (%v)", canonical, data, again, err)
		}
		for _, target := range targets {
			original, originalErr := applyOrError(func() ([]byte, error) { return apply(target, []byte(data)) })
			reencoded, reencodedErr := applyOrError(func() ([]byte, error) { return apply(target, []byte(canonical)) })
			switch {
			case (originalErr == nil) != (reencodedErr == nil):
				t.Fatalf("%s patch %s (%v) and its canonical form %s (%v) do not both apply", patchType, data, originalErr, canonical, reencodedErr)
			case originalErr == nil && !sameJSON(original, reencoded):
				t.Fatalf("%s patch %s and its canonical form %s differ: %s vs %s", patchType, data, canonical, original, reencoded)
			}
		}
	})
}
