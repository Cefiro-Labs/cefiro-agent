package health

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReadInt(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value")
	v, ok := readInt(path)
	assert.False(t, ok, "missing file")
	assert.Equal(t, int64(0), v)

	requireWrite(t, path, "  42\n")
	v, ok = readInt(path)
	assert.True(t, ok)
	assert.Equal(t, int64(42), v)

	requireWrite(t, path, "not-a-number")
	_, ok = readInt(path)
	assert.False(t, ok)
}

func TestCgroupStatField(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "memory.stat")
	assert.Equal(t, int64(0), cgroupStatField(path, "inactive_file"))

	requireWrite(t, path, "inactive_file 1024\ntotal 2048\n")
	assert.Equal(t, int64(1024), cgroupStatField(path, "inactive_file"))
	assert.Equal(t, int64(0), cgroupStatField(path, "missing"))

	requireWrite(t, path, "inactive_file notint")
	assert.Equal(t, int64(0), cgroupStatField(path, "inactive_file"))
}

func TestCgroupMemoryUsage_NoCgroupFiles(t *testing.T) {
	t.Parallel()
	assert.Equal(t, int64(0), cgroupMemoryUsage(fixtureCgroupFiles(t.TempDir())))
}

func requireWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
