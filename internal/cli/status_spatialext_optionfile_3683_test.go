package cli

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

// TestDuckDBExtensionDirFromTheOptionFile (#3683): duckdb-extension-dir in
// dbtrail.cnf reaches the probe that doctor and status print, as the
// generated option reference says it does.
func TestDuckDBExtensionDirFromTheOptionFile(t *testing.T) {
	unset(t, duckdbext.DirEnv)
	dir := t.TempDir()
	p := filepath.Join(t.TempDir(), "dbtrail.cnf")
	if err := os.WriteFile(p, []byte("[dbtrail]\nduckdb-extension-dir = "+dir+"/\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	defer LoadOptionFileForTest(p)()
	got, from, err := duckdbext.BaseDir()
	if err != nil || got != dir || from != duckdbext.FromEnv {
		t.Fatalf("BaseDir() = %q, %q, %v; want %q from %s", got, from, err, dir, duckdbext.DirEnv)
	}
	r := statusExtensions()
	if len(r) != 1 || r[0].State != duckdbext.StateMissing || filepath.Dir(filepath.Dir(filepath.Dir(r[0].Path))) != dir {
		t.Fatalf("status probe = %+v", r)
	}
}
