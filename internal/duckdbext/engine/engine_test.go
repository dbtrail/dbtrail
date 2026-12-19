package engine

import (
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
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

// TestTheProgramNamesItsEngine: install-server.sh learns which DuckDB a
// release links by finding "github.com/duckdb/duckdb-go-bindings<TAB>v0.N.P"
// in the installed program, with no network, and reading v0.10506.0 as
// v1.5.6. A Go program built with go build carries its modules' versions as
// that text (a go test binary does not, so this builds one): a small
// program that links this engine, as the released ones do, must carry text
// that maps to the version the engine itself reports.
func TestTheProgramNamesItsEngine(t *testing.T) {
	prog := filepath.Join(t.TempDir(), "printengine")
	build := exec.Command("go", "build", "-o", prog, "./testdata/printengine")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	out, err := exec.Command(prog).Output()
	if err != nil {
		t.Fatal(err)
	}
	reported := strings.TrimSpace(string(out))
	b, err := os.ReadFile(prog)
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile("github\\.com/duckdb/duckdb-go-bindings\tv0\\.([0-9]*)\\.[0-9]*").FindSubmatch(b)
	if m == nil {
		t.Fatalf("a program built with this engine carries no duckdb-go-bindings version as text, so the installer cannot learn its DuckDB")
	}
	minor, err := strconv.Atoi(string(m[1]))
	if err != nil {
		t.Fatal(err)
	}
	got := "v" + strconv.Itoa(minor/10000) + "." + strconv.Itoa(minor/100%100) + "." + strconv.Itoa(minor%100)
	if got != reported || reported != Identify().Version {
		t.Errorf("the program says %q, read as DuckDB %s; it reports %s, and this test's engine %s", m[0], got, reported, Identify().Version)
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
	// The home folder is what this test is about: no shared folder, even on
	// a machine that has a /var/lib/dbtrail-duckdb.
	sharedPrev := duckdbext.SetSystemDir("")
	t.Cleanup(func() { duckdbext.SetSystemDir(sharedPrev) })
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

// TestLoadsAnInstalledFile is for a machine install-server.sh set up: with
// DBTRAIL_SPATIAL_LOAD_DIR naming the folder it wrote, taken as the shared
// folder (the path DBTrail's programs take there, not an override), the
// probe says found there and DuckDB's own LOAD, with downloads off, takes
// the file and runs a spatial function. Skipped when the variable is not set.
func TestLoadsAnInstalledFile(t *testing.T) {
	dir := os.Getenv("DBTRAIL_SPATIAL_LOAD_DIR")
	if dir == "" {
		t.Skip("DBTRAIL_SPATIAL_LOAD_DIR is not set")
	}
	t.Setenv(duckdbext.DirEnv, "")
	prev := duckdbext.SetSystemDir(dir)
	t.Cleanup(func() { duckdbext.SetSystemDir(prev) })
	r := duckdbext.Probe("spatial", duckdbext.Options{Engine: Identify()})
	if r.State != duckdbext.StateFound {
		t.Fatalf("probe: %s", r.Summary())
	}
	if !strings.HasPrefix(r.From, duckdbext.FromSystem+" ") {
		t.Fatalf("found it from %q, not from the shared folder", r.From)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, s := range []string{"SET autoinstall_known_extensions = false", "SET autoload_known_extensions = false",
		"SET extension_directory = '" + strings.ReplaceAll(dir, "'", "''") + "'", "LOAD spatial"} {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	var got string
	if err := db.QueryRow("SELECT ST_AsText(ST_Point(1, 2))").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "POINT (1 2)" {
		t.Fatalf("ST_AsText(ST_Point(1, 2)) = %q", got)
	}
	t.Logf("%s; loaded from %s: %s", r.Summary(), r.From, got)
}
