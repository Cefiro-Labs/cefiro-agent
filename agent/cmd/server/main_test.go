package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The repo-root VERSION supplies the product major for automatic CI versions
// and the fallback for local Docker builds. Pin its shape: a bare semver
// MAJOR.MINOR.PATCH, no leading "v", no suffix.
// "1.0" or "v1.0.0" would ship a version string the UI shows verbatim and that
// no longer sorts as semver.
func TestVersionFileIsBareSemver(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "VERSION"))
	if err != nil {
		t.Fatalf("reading repo-root VERSION: %v", err)
	}
	got := strings.TrimSpace(string(raw))
	if !regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`).MatchString(got) {
		t.Errorf("VERSION = %q, want bare semver MAJOR.MINOR.PATCH", got)
	}
}
