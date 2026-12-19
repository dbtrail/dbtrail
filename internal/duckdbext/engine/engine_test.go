package engine

import (
	"database/sql"
	"errors"
	"os"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

// TestIdentifyIsTheLinkedEngine: the version is a release tag and the
// platform is DuckDB's name for this GOOS/GOARCH, read from the engine itself.
func TestIdentifyIsTheLinkedEngine(t *testing.T) {
	e := Identify()
	if e.Err != nil {
		t.Fatal(e.Err)
	}
	if !regexp.MustCompile(`^v\d+\.\d+\.\d+$`).MatchString(e.Version) {
		t.Errorf("Version = %q, want a release tag like v1.5.6", e.Version)
	}
	want := map[string]string{"linux": "linux_", "darwin": "osx_"}[runtime.GOOS]
	if want != "" && e.Platform != want+runtime.GOARCH {
		t.Errorf("Platform = %q on %s/%s, want %s%s", e.Platform, runtime.GOOS, runtime.GOARCH, want, runtime.GOARCH)
	}
	if again := Identify(); again != e {
		t.Errorf("a second call answered %+v, not the first %+v", again, e)
	}
}

// TestIdentifyFailures: an engine that cannot be asked, or that answers
// nothing, is an Engine carrying the reason, and a probe with it is "not
// checked" with that reason.
func TestIdentifyFailures(t *testing.T) {
	prev := query
	t.Cleanup(func() { query = prev })
	t.Setenv(duckdbext.DirEnv, t.TempDir())
	for _, c := range []struct {
		name string
		q    func() (string, string, error)
		has  string
	}{
		{"open fails", func() (string, string, error) { return "", "", errors.New("open an in-memory DuckDB: boom") }, "boom"},
		{"empty version", func() (string, string, error) { return "", "linux_arm64", nil }, "empty version"},
		{"empty platform", func() (string, string, error) { return "v1.5.6", "", nil }, "empty version"},
	} {
		t.Run(c.name, func(t *testing.T) {
			query = c.q
			e := identify()
			if e.Err == nil || !strings.Contains(e.Err.Error(), c.has) {
				t.Fatalf("identify() = %+v, want an error with %q", e, c.has)
			}
			r := duckdbext.Probe("spatial", duckdbext.Options{Engine: e})
			if r.State != duckdbext.StateUnknown || r.Path != "" || !strings.Contains(r.Reason, c.has) {
				t.Fatalf("Probe = %+v", r)
			}
		})
	}
}

// loadError runs LOAD spatial on a fresh engine with autoinstall and
// autoload off (nothing is downloaded), after the given statements.
func loadError(t *testing.T, setup ...string) error {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, s := range append([]string{"SET autoinstall_known_extensions = false", "SET autoload_known_extensions = false"}, setup...) {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	_, err = db.Exec("LOAD spatial")
	if err == nil {
		t.Fatal("LOAD spatial succeeded from an empty folder")
	}
	return err
}

// TestPathIsWhereDuckDBLooks pins the seam with an override: with
// extension_directory set to BaseDir(), DuckDB's own LOAD names exactly
// Path() as the file it did not find.
func TestPathIsWhereDuckDBLooks(t *testing.T) {
	base := t.TempDir()
	t.Setenv(duckdbext.DirEnv, base+"/") // a trailing slash, cleaned on our side
	o := duckdbext.Options{Engine: Identify()}
	want, err := duckdbext.Path("spatial", o)
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := duckdbext.BaseDir("")
	if err != nil || b != base {
		t.Fatalf("BaseDir() = %q, %v; want %q", b, err, base)
	}
	if err := loadError(t, "SET extension_directory = '"+b+"'"); !strings.Contains(err.Error(), `"`+want+`"`) {
		t.Fatalf("DuckDB looked somewhere else than %s:\n%v", want, err)
	}
}

// TestDefaultPathIsWhereDuckDBLooks pins the default: with no override and
// nothing set in the session, DuckDB looks under $HOME exactly where Path()
// says.
func TestDefaultPathIsWhereDuckDBLooks(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv(duckdbext.DirEnv, "")
	os.Unsetenv(duckdbext.DirEnv)
	want, err := duckdbext.Path("spatial", duckdbext.Options{Engine: Identify()})
	if err != nil {
		t.Fatal(err)
	}
	if err := loadError(t); !strings.Contains(err.Error(), `"`+want+`"`) {
		t.Fatalf("DuckDB looked somewhere else than %s:\n%v", want, err)
	}
}
