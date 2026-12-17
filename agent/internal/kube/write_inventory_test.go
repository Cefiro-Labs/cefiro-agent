package kube

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

// listedPackage is what `go list -json` reports of one package.
type listedPackage struct {
	ImportPath string
	Dir        string
	GoFiles    []string
	CgoFiles   []string
	Export     string
	Module     *struct{ Path string }
}

// clientWriteAllowed is where the agent may call a Kubernetes client's write
// verb, and which (docs/specs/kubernetes-writes.md, criterion 18 and "Writes
// outside this spec"): the resource manager and the command handlers, which
// make every write a command asks for; mount maintenance and node
// maintenance (its journal, the node's cordon and the drain's evictions) and
// mirror peering (its peer Secret and the pool patch) and mirror failover (its
// replications, recovered volumes and fences), each its own spec; the
// operator-install probe's SelfSubjectAccessReviews, which persist nothing;
// and the kubelet scraper's TokenRequest for its own ServiceAccount.
var clientWriteAllowed = map[string]func(receiverPkg, verb string) bool{
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube":             func(string, string) bool { return true },
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers":         func(string, string) bool { return true },
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/mountmaintenance": func(string, string) bool { return true },
	// Node maintenance writes its journal ConfigMap (create, update), the
	// node's cordon (patch) and the drain's evictions, and nothing else.
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/nodemaintenance": func(receiverPkg, verb string) bool {
		switch receiverPkg {
		case "k8s.io/client-go/kubernetes/typed/core/v1":
			return verb == "Create" || verb == "Update" || verb == "Patch"
		case "k8s.io/client-go/kubernetes/typed/policy/v1":
			return verb == "Evict"
		}
		return false
	},
	// Mirror peering writes the peer Secret of a pairing (create, and delete by
	// UID) and patches the destination pool (docs/specs/mirroring.md, criteria
	// 24, 25 and 30), and nothing else.
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/mirroring": func(receiverPkg, verb string) bool {
		switch receiverPkg {
		case "k8s.io/client-go/kubernetes/typed/core/v1":
			return verb == "Create" || verb == "Delete"
		case "k8s.io/client-go/dynamic":
			return verb == "Patch"
		}
		return false
	},
	// Mirror failover writes the replications, replication classes, client
	// profile mappings and fences of its own request, the PersistentVolume and
	// claim of a recovery (docs/specs/mirroring-failover.md, criterion 36), and
	// nothing else.
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/failover": func(receiverPkg, verb string) bool {
		switch receiverPkg {
		case "k8s.io/client-go/kubernetes/typed/core/v1":
			return verb == "Create"
		case "k8s.io/client-go/dynamic":
			return verb == "Create" || verb == "Update" || verb == "Patch" || verb == "Delete"
		}
		return false
	},
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/checker": func(receiverPkg, verb string) bool {
		return receiverPkg == "k8s.io/client-go/kubernetes/typed/authorization/v1" && verb == "Create"
	},
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kubelet": func(receiverPkg, verb string) bool {
		return receiverPkg == "k8s.io/client-go/kubernetes/typed/core/v1" && verb == "CreateToken"
	},
}

// cgoPackages need cgo to build: the go-ceph adapter and the entrypoint that
// wires it. Only they may be checked partially, and only with cgo disabled.
var cgoPackages = map[string]bool{"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph/native": true, "github.com/Cefiro-Labs/cefiro-storage-agent/agent/cmd/server": true}

// kubernetesClientPackage reports whether path holds a Kubernetes API client:
// client-go's typed, generic, dynamic, metadata, scale and REST clients, any
// generated clientset (the apiextensions one included), and
// controller-runtime's client, which the agent module already requires.
func kubernetesClientPackage(path string) bool {
	for _, prefix := range []string{
		"k8s.io/client-go/kubernetes", "k8s.io/client-go/gentype", "k8s.io/client-go/dynamic",
		"k8s.io/client-go/metadata", "k8s.io/client-go/scale", "k8s.io/client-go/rest",
		"sigs.k8s.io/controller-runtime/pkg/client",
	} {
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			return true
		}
	}
	return strings.Contains(path, "/pkg/client/clientset/")
}

// clientWriteVerb reports whether fn is a write of a Kubernetes API client:
// Create*, Update*, Patch*, Apply*, Delete*, Evict* and Bind (CreateToken,
// UpdateStatus, ApplyStatus, DeleteCollection, DeleteAllOf and the evictions
// included, but not the Evictions getter nor controller-runtime's option
// setters ApplyTo* and ApplyOptions), and the REST client's Post, Put, Patch,
// Delete and arbitrary Verb.
func clientWriteVerb(fn *types.Func) bool {
	if fn.Pkg() == nil || !kubernetesClientPackage(fn.Pkg().Path()) {
		return false
	}
	name := fn.Name()
	if strings.HasPrefix(name, "ApplyTo") || name == "ApplyOptions" {
		return false
	}
	if fn.Pkg().Path() == "k8s.io/client-go/rest" && (name == "Post" || name == "Put" || name == "Verb") {
		return true
	}
	if name == "Bind" {
		return true
	}
	if name == "Evictions" {
		return false
	}
	for _, prefix := range []string{"Create", "Update", "Patch", "Apply", "Delete", "Evict"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// agentPackages lists every package of the agent module and its
// dependencies, with the compiler's export data. The integration tag adds the
// live probe, an agent binary of its own.
func agentPackages(t *testing.T) []listedPackage {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	goTool, err := exec.LookPath("go")
	if err != nil {
		goTool = filepath.Join(build.Default.GOROOT, "bin", "go")
	}
	cmd := exec.Command(goTool, "list", "-e", "-export", "-deps", "-tags=integration", "-json=ImportPath,Dir,GoFiles,CgoFiles,Export,Module", "./...")
	cmd.Dir = root
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, stderr.String())
	}
	var pkgs []listedPackage
	for dec := json.NewDecoder(bytes.NewReader(out)); ; {
		var pkg listedPackage
		if err := dec.Decode(&pkg); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("go list output: %v", err)
		}
		pkgs = append(pkgs, pkg)
	}
	return pkgs
}

// Only the allowed packages call a Kubernetes client's write verbs
// (docs/specs/kubernetes-writes.md, criterion 18). Every production package
// of the agent is type-checked, so a write is recognised by the client method
// it resolves to, whatever the receiver is called: a Create, Patch or Delete
// through the clients health, nodefs, logtail or discovery hold fails here,
// and so does taking one as a method value. Packages that cannot be built in
// this configuration (cgo disabled: cgoPackages) are checked as far as their
// imports allow and named in the log; with cgo, as in CI, and for every other
// package, a type error fails the test.
//
// It compiles the export data of the whole module (seconds with a warm build
// cache, minutes cold), so -short skips it and the agent's CI test command
// gives the run an explicit timeout (agent/Dockerfile).
func TestOnlyAllowedPackagesCallClientGoWriteVerbs(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles the agent module's export data; run without -short")
	}
	pkgs := agentPackages(t)
	exports := map[string]string{}
	for _, pkg := range pkgs {
		if pkg.Export != "" {
			exports[pkg.ImportPath] = pkg.Export
		}
	}
	fset := token.NewFileSet()
	imp := importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		file, ok := exports[path]
		if !ok {
			return nil, fmt.Errorf("no export data for %s", path)
		}
		return os.Open(file)
	})
	cgoDisabled := !build.Default.CgoEnabled
	var found, allowed []string
	checked := 0
	for _, pkg := range pkgs {
		files := append(slices.Clone(pkg.GoFiles), pkg.CgoFiles...)
		if pkg.Module == nil || pkg.Module.Path != "github.com/Cefiro-Labs/cefiro-storage-agent/agent" || len(files) == 0 {
			continue
		}
		var syntax []*ast.File
		for _, name := range files {
			file, err := parser.ParseFile(fset, filepath.Join(pkg.Dir, name), nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			syntax = append(syntax, file)
		}
		var typeErrs []error
		info := &types.Info{Selections: map[*ast.SelectorExpr]*types.Selection{}}
		conf := types.Config{Importer: imp, FakeImportC: true, Error: func(err error) { typeErrs = append(typeErrs, err) }}
		_, _ = conf.Check(pkg.ImportPath, fset, syntax, info)
		if len(typeErrs) > 0 {
			if !cgoDisabled || !cgoPackages[pkg.ImportPath] {
				t.Fatalf("%s does not type-check: %v", pkg.ImportPath, typeErrs[0])
			}
			t.Logf("%s checked partially, it does not build with cgo disabled: %v", pkg.ImportPath, typeErrs[0])
		}
		checked++
		for sel, selection := range info.Selections {
			fn, ok := selection.Obj().(*types.Func)
			if !ok || !clientWriteVerb(fn) {
				continue
			}
			use := fmt.Sprintf("%s: %s.%s", fset.Position(sel.Pos()), fn.Pkg().Path(), fn.Name())
			if rule, ok := clientWriteAllowed[pkg.ImportPath]; ok && rule(fn.Pkg().Path(), fn.Name()) {
				allowed = append(allowed, use)
				continue
			}
			found = append(found, use)
		}
	}
	sort.Strings(found)
	sort.Strings(allowed)
	if testing.Verbose() {
		t.Logf("allowed client writes:\n%s", strings.Join(allowed, "\n"))
	}
	if checked < 20 {
		t.Fatalf("only %d agent packages were checked; the listing is incomplete", checked)
	}
	if len(found) > 0 {
		t.Fatalf("Kubernetes client writes outside the allowed packages (docs/specs/kubernetes-writes.md, criterion 18):\n%s", strings.Join(found, "\n"))
	}
}
