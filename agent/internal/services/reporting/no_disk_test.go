package reporting

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// fileSystemImports are the packages through which Go code reaches files.
var fileSystemImports = []string{"os", "io/fs", "io/ioutil", "path/filepath", "syscall", "golang.org/x/sys/unix"}

// Every report waits only in memory (docs/specs/agent-kinds-and-outbox.md,
// criteria 7, 12, 13, 18 and 24): no file of the reporting package imports a
// file-system package, so nothing it queues is written to disk, read back
// after a restart or quarantined there. The startup refusal of a state
// directory (TestStateDirectoryIsRefusedAtStartup) only proves no directory
// is configured; this proves the package has no writer to give one to.
func TestReportingKeepsNothingOnDisk(t *testing.T) {
	sources, err := filepath.Glob("*.go")
	require.NoError(t, err)
	files := token.NewFileSet()
	checked := 0
	for _, name := range sources {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(files, name, nil, parser.ImportsOnly)
		require.NoError(t, err)
		checked++
		for _, spec := range file.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			require.NoError(t, err)
			require.False(t, slices.Contains(fileSystemImports, path), "%s imports %s: a report must not reach the disk", name, path)
		}
	}
	require.NotZero(t, checked, "no reporting source was checked")
}
