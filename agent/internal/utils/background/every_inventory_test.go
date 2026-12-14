package background_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tickerExceptions are the functions of the agent's production code that may
// still create a time.Ticker of their own, keyed "<path from agent/>:<func>",
// each with the reason it is not a background.Every loop. Every other periodic
// loop runs on background.Every, which recovers and counts a panicking tick.
var tickerExceptions = map[string]string{
	"internal/discover/discoverers/eventbased/service.go:ensureScanTickers":    "the full-scan ticker is one select case of fullScanLoop, beside the event-triggered and trailing-edge scans; each scan runs under runRecovered",
	"internal/health/health_service.go:loop":                                   "Run recovers around the whole loop on purpose: the liveness probe sees a dead loop by its tick age",
	"internal/export/exporter.go:run":                                          "also wakes when a batch fills; each round of deliveries runs under background.Recover",
	"internal/scraper/storage.go:runFlusher":                                   "also flushes on demand and once more at stop",
	"internal/services/ceph/auto_collector.go:run":                             "also serves collect nudges; each collection runs under background.Recover",
	"internal/services/ceph/auto_collector.go:walkSnapshotsLoop":               "also wakes on nudges and snapshot removals; each round runs under background.Recover",
	"internal/services/commandstream/receive_watchdog.go:watchReceiveProgress": "ends itself when its stream generation recovers or is replaced",
	"internal/services/connection/monitor_reboot.go:monitorLoop":               "skips a tick queued behind a stop, and its panics go to the error handler",
	"cmd/server/runner.go:waitForConnectionLoss":                               "keeps state across ticks (when the failure began, the last notice)",
}

// Spec: agent-metrics.md criterion 12. A periodic loop with a ticker of its
// own is how a tick that panics used to end the agent (nodefs, the kubelet
// prober, the Ceph connectivity checker) or stop its loop for good; a new one
// fails here unless it is listed above with its reason.
func TestNoHandRolledTickers(t *testing.T) {
	root := filepath.Join("..", "..", "..") // the agent module
	fset := token.NewFileSet()
	var found []string
	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if name := entry.Name(); name == "testdata" || strings.HasPrefix(name, ".") {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			if strings.HasPrefix(rel, "internal/utils/background/") {
				return nil
			}
			file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "time" && (sel.Sel.Name == "NewTicker" || sel.Sel.Name == "Tick") {
						found = append(found, rel+":"+fn.Name.Name)
					}
					return true
				})
			}
			return nil
		})
		require.NoError(t, err)
	}
	require.NotEmpty(t, found, "the walk found no ticker at all; is the root still the agent module?")
	var unlisted []string
	for _, site := range found {
		if _, ok := tickerExceptions[site]; !ok {
			unlisted = append(unlisted, site)
		}
	}
	assert.Empty(t, unlisted, "these functions create a ticker of their own: run the loop on background.Every (background.Recover inside a loop with other channels), or list the function in tickerExceptions with the reason")
	var stale []string
	for site := range tickerExceptions {
		if !slices.Contains(found, site) {
			stale = append(stale, site)
		}
	}
	assert.Empty(t, stale, "these tickerExceptions entries name no ticker any more: drop them")
}
