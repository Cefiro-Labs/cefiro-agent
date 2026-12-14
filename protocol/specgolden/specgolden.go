// Package specgolden keeps the testdata goldens that tie a spec's table to the
// code it copies, for the tests of both modules. A Go test derives the table
// from the code and checks it with Check, so a stale golden fails in Go. A
// Python test compares the golden with the table in docs/specs, so a stale
// table fails in Python: tests/unit/test_spec_tables_<spec>.py, one file per
// spec (tests/unit/spec_tables.py holds the rule and the comparison), and
// tests/unit/test_agent_spec_tables.py for the agent's older tables. The
// comparison lives in Python for both modules: the agent's CI image holds
// only api/ and agent/, not docs/, and an edit to a spec's table is then
// checked without the API's Go job. A golden no table copies yet is still
// pinned in Go: its change shows in review as a diff of the file.
//
// After a change to the code a table copies, regenerate the golden from the
// module directory with `go test ./path/to/package/ -run '^TestName$'
// -update` (the flag after the package: before it, go test reads the package
// as the flag's value), then make the spec's table match it.
package specgolden

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite the spec-table goldens under testdata/ instead of checking them")

// Check encodes table as indented JSON (map keys sorted) and compares it with
// testdata/name in the test's package directory. With -update it writes the
// golden first.
func Check(t testing.TB, name string, table any) {
	t.Helper()
	if err := compare("testdata", name, table, *update); err != nil {
		t.Fatalf("%v\n%s", err, hint(t.Name()))
	}
}

// hint says how to regenerate the golden of a test and what follows, with a
// command that runs from the module directory: go test runs a test in its
// package directory, so the package is read from there.
func hint(test string) string {
	module, pkg := "the test's package directory", "."
	if dir, err := os.Getwd(); err == nil {
		for root := dir; ; root = filepath.Dir(root) {
			if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
				if rel, err := filepath.Rel(root, dir); err == nil && rel != "." {
					module, pkg = filepath.Base(root)+"/", "./"+filepath.ToSlash(rel)+"/"
				}
				break
			}
			if root == filepath.Dir(root) {
				break
			}
		}
	}
	return fmt.Sprintf("regenerate it from %s with: go test %s -run '^%s$' -update\n"+
		"then make the spec table that copies it match, if one does: "+
		"tests/unit/test_spec_tables_<spec>.py (or test_agent_spec_tables.py) compares them",
		module, pkg, test)
}

func compare(dir, name string, table any, rewrite bool) error {
	got, err := json.MarshalIndent(table, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", name, err)
	}
	got = append(got, '\n')
	path := filepath.Join(dir, name)
	if rewrite {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			return err
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if bytes.Equal(want, got) {
		return nil
	}
	return fmt.Errorf("%s is stale; the code now derives a different table:\n%s", path, lineDiff(string(want), string(got)))
}

// diffLine is a line of the golden, of the derived table or of both.
type diffLine struct {
	mark byte // ' ' in both, '-' only in the golden, '+' only derived
	text string
}

// contextValues bounds the values entryContext gives beside a changed line.
const contextValues = 8

// lineDiff lists, in order, the lines only the golden has (-) and the lines
// only the code derives (+), from a longest-common-subsequence alignment.
// Above each run of them come the unchanged lines that say where it is
// (entryContext): a changed permit reads the same on every route, so the
// diff has to show which route it is.
func lineDiff(want, got string) string {
	a, b := strings.Split(want, "\n"), strings.Split(got, "\n")
	// The alignment below is quadratic in memory, so it runs only on the lines
	// between the common head and tail: a golden of thousands of lines with
	// one changed entry costs a small matrix, not hundreds of MiB.
	head := 0
	for head < len(a) && head < len(b) && a[head] == b[head] {
		head++
	}
	tail := 0
	for tail < len(a)-head && tail < len(b)-head && a[len(a)-1-tail] == b[len(b)-1-tail] {
		tail++
	}
	var lines []diffLine
	for _, text := range a[:head] {
		lines = append(lines, diffLine{' ', text})
	}
	lines = append(lines, alignLines(a[head:len(a)-tail], b[head:len(b)-tail])...)
	for _, text := range a[len(a)-tail:] {
		lines = append(lines, diffLine{' ', text})
	}
	var out []string
	for i, line := range lines {
		if line.mark == ' ' {
			continue
		}
		for _, text := range entryContext(lines, i) {
			out = append(out, "  "+text)
		}
		out = append(out, string(line.mark)+" "+line.text)
	}
	return strings.Join(out, "\n")
}

// alignLines is the longest-common-subsequence alignment of a and b.
func alignLines(a, b []string) []diffLine {
	// common[i][j] is the length of the longest common subsequence of a[i:] and b[j:].
	common := make([][]int, len(a)+1)
	for i := range common {
		common[i] = make([]int, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				common[i][j] = common[i+1][j+1] + 1
			} else {
				common[i][j] = max(common[i+1][j], common[i][j+1])
			}
		}
	}
	var lines []diffLine
	for i, j := 0, 0; i < len(a) || j < len(b); {
		switch {
		case i < len(a) && j < len(b) && a[i] == b[j]:
			lines = append(lines, diffLine{' ', a[i]})
			i, j = i+1, j+1
		case j < len(b) && (i == len(a) || common[i][j+1] >= common[i+1][j]):
			lines = append(lines, diffLine{'+', b[j]})
			j++
		default:
			lines = append(lines, diffLine{'-', a[i]})
			i++
		}
	}
	return lines
}

// entryContext returns the unchanged lines above the changed line at i that
// name its entry in the indented JSON, outermost first: the line that opens
// each block around it (`"CephCluster": {`), and the values beside it in its
// own block (`"pattern": "/api/v1/x",`), the nearest contextValues at most.
// A block a bare bracket opens names nothing and is left out, and so is
// another entry beside the line: an entry that is added or removed whole
// names itself. The walk ends at a changed line, so only the first line of a
// run has context.
func entryContext(lines []diffLine, i int) []string {
	indent := func(text string) int { return len(text) - len(strings.TrimLeft(text, " ")) }
	depth, beside := indent(lines[i].text), true
	var above []string
	for j := i - 1; j >= 0 && lines[j].mark == ' '; j-- {
		text := lines[j].text
		trimmed := strings.TrimSpace(text)
		opens := strings.HasSuffix(trimmed, "{") || strings.HasSuffix(trimmed, "[")
		closes := strings.HasPrefix(trimmed, "}") || strings.HasPrefix(trimmed, "]")
		switch d := indent(text); {
		case d > depth: // inside a block beside the line, or beside one around it
		case d < depth:
			if trimmed != "{" && trimmed != "[" {
				above = append(above, text)
			}
			depth, beside = d, false
		case beside && !opens && !closes && len(above) < contextValues:
			above = append(above, text)
		}
	}
	slices.Reverse(above)
	return above
}
