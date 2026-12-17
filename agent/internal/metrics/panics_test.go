package metrics_test

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

// panicSinks are the calls that count a recovered panic in
// cefiro_storage_agent_panics_total: ErrorHandler.HandlePanic (agent/internal/errors),
// which also logs it with its stack, and metrics.CountPanic for packages
// without an error handler.
var panicSinks = map[string]bool{"HandlePanic": true, "CountPanic": true}

// Spec: docs/specs/agent-metrics.md criterion 10. Every recover() in the
// agent's production code is made by a function that also counts the panic.
// A recover that only logs, or only turns the panic into an error, is how most
// recovered panics never reached the counter.
func TestEveryRecoverSiteCountsPanic(t *testing.T) {
	root := filepath.Join("..", "..") // the agent module
	fset := token.NewFileSet()
	sites := 0
	var uncounted []string
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name := entry.Name(); path != root && (name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			var body *ast.BlockStmt
			switch fn := n.(type) {
			case *ast.FuncDecl:
				body = fn.Body
			case *ast.FuncLit:
				body = fn.Body
			default:
				return true
			}
			if body == nil {
				return true
			}
			recovers, counted := recoverSites(body)
			sites += len(recovers)
			if !counted {
				for _, pos := range recovers {
					uncounted = append(uncounted, fset.Position(pos).String())
				}
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, sites, 20, "the walk found too few recover() calls; is the root still the agent module?")
	assert.Empty(t, uncounted, "these recover() calls count no panic: call HandlePanic, or metrics.CountPanic where the package has no error handler, in the same function")
}

// recoverSites returns the recover() calls a function body makes itself (a
// nested function literal is its own function) and whether that body calls a
// panic sink.
func recoverSites(body *ast.BlockStmt) (recovers []token.Pos, counted bool) {
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.CallExpr:
			switch fun := x.Fun.(type) {
			case *ast.Ident:
				if fun.Name == "recover" && len(x.Args) == 0 {
					recovers = append(recovers, x.Pos())
				}
				counted = counted || panicSinks[fun.Name]
			case *ast.SelectorExpr:
				counted = counted || panicSinks[fun.Sel.Name]
			}
		}
		return true
	})
	return recovers, counted
}

// Spec: docs/specs/agent-metrics.md criterion 10. CountPanic (packages without
// an error handler) and the error handler's HandlePanic add to one family.
func TestCountPanicSharesTheErrorHandlerCounter(t *testing.T) {
	eh := agenterrors.NewErrorHandler(slog.New(slog.NewTextHandler(io.Discard, nil)))
	g := metricstest.Default(t)
	labels := []string{"component", "shared_counter_test", "operation", "op"}
	before := g.Counter("cefiro_storage_agent_panics_total", labels...)

	ctx := context.Background()
	func() {
		defer eh.RecoverPanic(ctx, "shared_counter_test", "op")
		panic("boom")
	}()
	metrics.CountPanic("shared_counter_test", "op")

	assert.Equal(t, before+2, g.Counter("cefiro_storage_agent_panics_total", labels...))
	assert.Len(t, g.Series("cefiro_storage_agent_panics_total", labels...), 1, "one series, not two families with the same name")
}
