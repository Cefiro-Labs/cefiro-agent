package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/connection"

	"github.com/stretchr/testify/require"
)

// tokenAndStreamCapabilities are the methods of the token manager's contract
// and of the connection monitor's stream ports.
var tokenAndStreamCapabilities = []string{
	"CachedToken", "CredentialsRejected", "DownSince", "GetToken", "IsHealthy", "IsTransportHealthy",
	"LastDownErr", "OnSustainedCredentialRejection", "RejectToken", "StopContext",
}

// Spec: agent-connection.md criteria 17, 19, 22 and 46. The token manager's
// consumers take its roles typed (auth.TokenSource, auth.TokenStatus, and
// auth.TokenManagerInterface for the owner), and the connection monitor takes
// the stream services through connection.CommandStreamHealth and
// connection.ReportStreamHealth, so the compiler checks every capability they
// call. No agent package finds one at run time with a type assertion or a type
// switch, to an auth, connection or streamutil type or to an interface that
// declares one of those methods: such a branch still compiled when a method
// was renamed or a wrapper lacked it, and silently dropped token rejection,
// readiness's credentials_rejected, the credential exit or the monitor's
// restart rule.
func TestNoTokenOrStreamCapabilityIsFoundByTypeAssertion(t *testing.T) {
	var declared []string
	for _, port := range []reflect.Type{
		reflect.TypeFor[auth.TokenManagerInterface](),
		reflect.TypeFor[connection.CommandStreamHealth](),
		reflect.TypeFor[connection.ReportStreamHealth](),
	} {
		for i := range port.NumMethod() {
			declared = append(declared, port.Method(i).Name)
		}
	}
	slices.Sort(declared)
	require.Equal(t, tokenAndStreamCapabilities, slices.Compact(declared))

	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	var found []string
	for _, top := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(dir string, entry fs.DirEntry, err error) error {
			if err != nil || !entry.IsDir() {
				return err
			}
			if entry.Name() == "testdata" {
				return filepath.SkipDir
			}
			found = append(found, capabilityAssertions(t, root, dir)...)
			return nil
		})
		require.NoError(t, err)
	}
	require.Empty(t, found, "take the declared port typed; never find a token or stream capability at run time")
}

// capabilityAssertions lists the type assertions and type switch cases of
// dir's production files that name a token or stream capability.
func capabilityAssertions(t *testing.T, root, dir string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	require.NoError(t, err)
	fset := token.NewFileSet()
	var files []*ast.File
	interfaces := map[string]*ast.InterfaceType{}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		files = append(files, file)
		ast.Inspect(file, func(n ast.Node) bool {
			if spec, ok := n.(*ast.TypeSpec); ok {
				if iface, ok := spec.Type.(*ast.InterfaceType); ok {
					interfaces[spec.Name.Name] = iface
				}
			}
			return true
		})
	}
	var names func(typ ast.Expr, seen map[string]bool) bool
	declares := func(iface *ast.InterfaceType, seen map[string]bool) bool {
		for _, field := range iface.Methods.List {
			if len(field.Names) == 0 && names(field.Type, seen) {
				return true
			}
			for _, name := range field.Names {
				if slices.Contains(tokenAndStreamCapabilities, name.Name) {
					return true
				}
			}
		}
		return false
	}
	// names reports whether typ is an auth, connection or streamutil type, or
	// an interface (a literal or one this package declares) with a capability.
	names = func(typ ast.Expr, seen map[string]bool) bool {
		if star, ok := typ.(*ast.StarExpr); ok {
			typ = star.X
		}
		switch typ := typ.(type) {
		case *ast.SelectorExpr:
			pkg, ok := typ.X.(*ast.Ident)
			return ok && slices.Contains([]string{"auth", "connection", "streamutil"}, pkg.Name)
		case *ast.Ident:
			iface, ok := interfaces[typ.Name]
			if !ok || seen[typ.Name] {
				return false
			}
			seen[typ.Name] = true
			return declares(iface, seen)
		case *ast.InterfaceType:
			return declares(typ, seen)
		}
		return false
	}
	var found []string
	for _, file := range files {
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
				if names(typ, map[string]bool{}) {
					position := fset.Position(typ.Pos())
					rel, _ := filepath.Rel(root, position.Filename)
					found = append(found, fmt.Sprintf("%s:%d", rel, position.Line))
				}
			}
			return true
		})
	}
	return found
}
