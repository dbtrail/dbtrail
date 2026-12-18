package duckdbext

import (
	"database/sql"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// fakeEngine makes the package see a build with this version and platform.
func fakeEngine(t *testing.T, version, platform string) {
	t.Helper()
	prev := engineIdentity
	engineIdentity = func() (string, string, error) { return version, platform, nil }
	t.Cleanup(func() { engineIdentity = prev })
}

// extFile writes a file of size bytes whose last 512 are a footer laid out as
// the official spatial build for DuckDB 1.5.6 lays it out (measured).
func extFile(t *testing.T, path string, size int, magicV, platform, engine, abi string) {
	t.Helper()
	if size < footerSize {
		t.Fatalf("extFile: size %d below the footer", size)
	}
	b := make([]byte, size)
	footer := b[size-footerSize:]
	put := func(off int, s string) { copy(footer[off:off+fieldSize], s) }
	put(offABI, abi)
	put(offExtVersion, "04270fe")
	put(offEngine, engine)
	put(offPlatform, platform)
	put(offMagic, magicV)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestEngineIdentityIsTheLinkedOne: the version is a release tag and the
// platform is DuckDB's name for this GOOS/GOARCH, read from the engine itself.
func TestEngineIdentityIsTheLinkedOne(t *testing.T) {
	v, err := Version()
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^v\d+\.\d+\.\d+$`).MatchString(v) {
		t.Errorf("Version() = %q, want a release tag like v1.5.6", v)
	}
	p, err := Platform()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"linux": "linux_", "darwin": "osx_"}[runtime.GOOS]
	if want != "" && p != want+runtime.GOARCH {
		t.Errorf("Platform() = %q on %s/%s, want %s%s", p, runtime.GOOS, runtime.GOARCH, want, runtime.GOARCH)
	}
}

// TestPathIsWhereDuckDBLooks is the seam test: with extension_directory set
// to BaseDir(), DuckDB's own LOAD names exactly Path() as the file it did not
// find. Autoinstall is off so nothing is downloaded.
func TestPathIsWhereDuckDBLooks(t *testing.T) {
	base := t.TempDir()
	t.Setenv(DirEnv, base+"/") // a trailing slash, cleaned on our side
	want, err := Path("spatial")
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := BaseDir()
	if err != nil {
		t.Fatal(err)
	}
	if b != base {
		t.Fatalf("BaseDir() = %q, want %q", b, base)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, s := range []string{"SET autoinstall_known_extensions = false", "SET autoload_known_extensions = false", "SET extension_directory = '" + b + "'"} {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	_, err = db.Exec("LOAD spatial")
	if err == nil {
		t.Fatal("LOAD spatial succeeded from an empty folder")
	}
	if !strings.Contains(err.Error(), `"`+want+`"`) {
		t.Fatalf("DuckDB looked somewhere else than %s:\n%v", want, err)
	}
}

func TestBaseDir(t *testing.T) {
	home := t.TempDir()
	file := filepath.Join(home, "afile")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, env, home string
		unsetEnv        bool
		want, from      string
		errHas          string
	}{
		{name: "no override uses HOME", unsetEnv: true, home: home, want: filepath.Join(home, ".duckdb", "extensions"), from: FromHome},
		{name: "empty override is no override", env: "", home: home, want: filepath.Join(home, ".duckdb", "extensions"), from: FromHome},
		{name: "blank override is no override", env: "  \t", home: home, want: filepath.Join(home, ".duckdb", "extensions"), from: FromHome},
		{name: "trailing slash cleaned", env: "/opt/dbtrail/ext/", home: home, want: "/opt/dbtrail/ext", from: FromEnv},
		{name: "double slash and dot cleaned", env: " /opt//dbtrail/./ext ", home: home, want: "/opt/dbtrail/ext", from: FromEnv},
		{name: "relative refused", env: "ext", home: home, from: FromEnv, errHas: "relative"},
		{name: "dot relative refused", env: "./ext", home: home, from: FromEnv, errHas: "relative"},
		{name: "tilde refused", env: "~/ext", home: home, from: FromEnv, errHas: "~ is not expanded"},
		{name: "two lines refused", env: "/a\n/b", home: home, from: FromEnv, errHas: "more than one line"},
		{name: "no HOME", unsetEnv: true, home: "", from: FromHome, errHas: "HOME is not set"},
		{name: "HOME does not exist", unsetEnv: true, home: filepath.Join(home, "gone"), from: FromHome, errHas: "cannot be used"},
		{name: "HOME is a file", unsetEnv: true, home: file, from: FromHome, errHas: "is not a folder"},
		{name: "override wins over a broken HOME", env: "/srv/ext", home: "", want: "/srv/ext", from: FromEnv},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("HOME", c.home)
			t.Setenv(DirEnv, c.env)
			if c.unsetEnv {
				os.Unsetenv(DirEnv)
			}
			got, from, err := BaseDir()
			if from != c.from {
				t.Errorf("from = %q, want %q", from, c.from)
			}
			if c.errHas != "" {
				if err == nil || !strings.Contains(err.Error(), c.errHas) {
					t.Fatalf("BaseDir() = %q, %v; want an error with %q", got, err, c.errHas)
				}
				if !strings.Contains(err.Error(), DirEnv) {
					t.Errorf("the error does not name %s: %v", DirEnv, err)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("BaseDir() = %q, %v; want %q", got, err, c.want)
			}
		})
	}
}

func TestDirAndPath(t *testing.T) {
	fakeEngine(t, "v1.5.6", "linux_arm64")
	t.Setenv(DirEnv, "/srv/ext/")
	d, err := Dir()
	if err != nil || d != "/srv/ext/v1.5.6/linux_arm64" {
		t.Fatalf("Dir() = %q, %v", d, err)
	}
	p, err := Path("spatial")
	if err != nil || p != "/srv/ext/v1.5.6/linux_arm64/spatial.duckdb_extension" {
		t.Fatalf("Path() = %q, %v", p, err)
	}
	for _, bad := range []string{"", "Spatial", "SPATIAL", " spatial", "spatial ", "../spatial", "a/b", "spatial.duckdb_extension", "spa\ntial"} {
		if p, err := Path(bad); err == nil {
			t.Errorf("Path(%q) = %q, want a refusal", bad, p)
		}
		if r := Probe(bad); r.State != StateUnknown || r.Path != "" || r.Reason == "" {
			t.Errorf("Probe(%q) = %+v, want unknown with a reason and no path", bad, r)
		}
	}
}

func TestProbe(t *testing.T) {
	fakeEngine(t, "v1.5.6", "linux_arm64")
	base := t.TempDir()
	t.Setenv(DirEnv, base)
	dir := filepath.Join(base, "v1.5.6", "linux_arm64")
	path := filepath.Join(dir, "spatial.duckdb_extension")
	reset := func(t *testing.T) {
		t.Helper()
		_ = os.Chmod(dir, 0o755)
		if err := os.RemoveAll(base); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	good := func(t *testing.T) { extFile(t, path, 4096, "4", "linux_arm64", "v1.5.6", "CPP") }

	cases := []struct {
		name       string
		setup      func(t *testing.T)
		state      State
		reasonHas  string
		root       bool // skipped as root: permissions do not apply
		wantFooter bool
	}{
		{name: "missing", setup: func(t *testing.T) {}, state: StateMissing},
		{name: "folder missing too", setup: func(t *testing.T) { os.RemoveAll(base) }, state: StateMissing},
		{name: "found", setup: good, state: StateFound, wantFooter: true},
		{name: "exactly 512 bytes", setup: func(t *testing.T) { extFile(t, path, 512, "4", "linux_arm64", "v1.5.6", "CPP") }, state: StateFound, wantFooter: true},
		{name: "a folder", setup: func(t *testing.T) { os.MkdirAll(path, 0o755) }, state: StateUnusable, reasonHas: "folder"},
		{name: "zero bytes", setup: func(t *testing.T) { os.WriteFile(path, nil, 0o644) }, state: StateUnusable, reasonHas: "0 bytes"},
		{name: "511 bytes", setup: func(t *testing.T) { os.WriteFile(path, make([]byte, 511), 0o644) }, state: StateUnusable, reasonHas: "511 bytes"},
		{name: "no footer", setup: func(t *testing.T) { os.WriteFile(path, make([]byte, 2048), 0o644) }, state: StateUnusable, reasonHas: "no DuckDB extension footer"},
		{name: "magic 5", setup: func(t *testing.T) { extFile(t, path, 1024, "5", "linux_arm64", "v1.5.6", "CPP") }, state: StateUnusable, reasonHas: "footer"},
		{name: "other platform", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_amd64", "v1.5.6", "CPP") }, state: StateUnusable, reasonHas: "built for linux_amd64 and this build is linux_arm64", wantFooter: true},
		{name: "other engine version", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.5.5", "CPP") }, state: StateUnusable, reasonHas: "DuckDB v1.5.5 and this build runs v1.5.6", wantFooter: true},
		{name: "no ABI is compared like CPP", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.5.5", "") }, state: StateUnusable, reasonHas: "v1.5.5", wantFooter: true},
		{name: "C API extension, version not compared", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.2.0", "C_STRUCT") }, state: StateFound, reasonHas: "not compared", wantFooter: true},
		{name: "link to a good file", setup: func(t *testing.T) {
			real := filepath.Join(t.TempDir(), "real.duckdb_extension")
			extFile(t, real, 1024, "4", "linux_arm64", "v1.5.6", "CPP")
			if err := os.Symlink(real, path); err != nil {
				t.Fatal(err)
			}
		}, state: StateFound, wantFooter: true},
		{name: "link to nothing", setup: func(t *testing.T) {
			if err := os.Symlink(filepath.Join(base, "nowhere"), path); err != nil {
				t.Fatal(err)
			}
		}, state: StateMissing, reasonHas: "does not exist"},
		{name: "file not readable", root: true, setup: func(t *testing.T) { good(t); os.Chmod(path, 0o000) }, state: StateUnreadable, reasonHas: "permission denied"},
		{name: "folder not searchable", root: true, setup: func(t *testing.T) { good(t); os.Chmod(dir, 0o000) }, state: StateUnreadable, reasonHas: "permission denied"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.root && os.Geteuid() == 0 {
				t.Skip("root reads files whatever their mode")
			}
			reset(t)
			c.setup(t)
			t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
			r := Probe("spatial")
			if r.State != c.state {
				t.Fatalf("state = %q, want %q (%+v)", r.State, c.state, r)
			}
			if r.Path != path || r.From != FromEnv || r.Name != "spatial" {
				t.Errorf("path/from/name = %q/%q/%q", r.Path, r.From, r.Name)
			}
			if c.reasonHas != "" && !strings.Contains(r.Reason, c.reasonHas) {
				t.Errorf("reason %q lacks %q", r.Reason, c.reasonHas)
			}
			if c.reasonHas == "" && r.Reason != "" {
				t.Errorf("unexpected reason %q", r.Reason)
			}
			if c.wantFooter && (r.Platform == "" || r.EngineVersion == "") {
				t.Errorf("footer not reported: %+v", r)
			}
			if s := r.Summary(); !strings.Contains(s, path) || !strings.Contains(s, "folder from "+DirEnv) {
				t.Errorf("summary %q does not say where it looked and why there", s)
			}
		})
	}
}

// TestProbeUnknown: a folder that cannot be decided is a state with its
// reason, not an error and not a path.
func TestProbeUnknown(t *testing.T) {
	fakeEngine(t, "v1.5.6", "linux_arm64")
	t.Setenv(DirEnv, "relative/ext")
	r := Probe("spatial")
	if r.State != StateUnknown || r.Path != "" || r.From != FromEnv || !strings.Contains(r.Reason, "relative") {
		t.Fatalf("Probe = %+v", r)
	}
	if s := r.Summary(); !strings.HasPrefix(s, "not checked: ") || !strings.Contains(s, "relative") {
		t.Fatalf("summary %q", s)
	}
	os.Unsetenv(DirEnv)
	t.Setenv("HOME", "")
	if r := Probe("spatial"); r.State != StateUnknown || r.From != FromHome || !strings.Contains(r.Reason, "HOME is not set") {
		t.Fatalf("no HOME: %+v", r)
	}
}

// TestSummaryWording pins each state's sentence.
func TestSummaryWording(t *testing.T) {
	p := "/h/.duckdb/extensions/v1.5.6/linux_arm64/spatial.duckdb_extension"
	for _, c := range []struct {
		r    Result
		want string
	}{
		{Result{State: StateFound, Path: p, From: FromHome}, "found at " + p + " (folder from HOME)"},
		{Result{State: StateMissing, Path: p, From: FromHome}, "not installed: looked for " + p + " (folder from HOME)"},
		{Result{State: StateMissing, Path: p, From: FromHome, Reason: "it is a link to /x, which does not exist"}, "not installed: looked for " + p + " (folder from HOME); it is a link to /x, which does not exist"},
		{Result{State: StateUnreadable, Path: p, From: FromHome, Reason: "permission denied"}, p + " (folder from HOME) cannot be read: permission denied"},
		{Result{State: StateUnusable, Path: p, From: FromHome, Reason: "it is a folder, not a file"}, p + " (folder from HOME) cannot be loaded: it is a folder, not a file"},
		{Result{State: StateUnknown, From: FromHome, Reason: "HOME is not set"}, "not checked: HOME is not set"},
	} {
		if got := c.r.Summary(); got != c.want {
			t.Errorf("Summary(%s) = %q\nwant %q", c.r.State, got, c.want)
		}
	}
}
