package duckdbext

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// arm is the engine these tests stand for unless they say otherwise.
var arm = Engine{Version: "v1.5.6", Platform: "linux_arm64"}

// writeFooter writes a file of size bytes whose last 512 are footer.
func writeFooter(t *testing.T, path string, size int64, footer []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(footer, size-int64(len(footer))); err != nil {
		t.Fatal(err)
	}
}

// footer builds a 512-byte footer with these fields, laid out like the
// official builds in testdata/.
func footer(magicV, platform, engine, abi string) []byte {
	b := make([]byte, footerSize)
	put := func(off int, s string) { copy(b[off:off+fieldSize], s) }
	put(offABI, abi)
	put(offExtVersion, "04270fe")
	put(offEngine, engine)
	put(offPlatform, platform)
	put(offMagic, magicV)
	return b
}

func extFile(t *testing.T, path string, size int64, magicV, platform, engine, abi string) {
	t.Helper()
	writeFooter(t, path, size, footer(magicV, platform, engine, abi))
}

// TestRealFootersMatchTheOffsets reads the last 512 bytes of the official
// spatial extension for DuckDB 1.5.6 (testdata/, both platforms), so the
// offsets are tied to DuckDB's files rather than to this package's own
// footer builder.
func TestRealFootersMatchTheOffsets(t *testing.T) {
	for _, p := range []string{"linux_arm64", "linux_amd64"} {
		b, err := os.ReadFile(filepath.Join("testdata", "spatial-v1.5.6-"+p+".footer"))
		if err != nil {
			t.Fatal(err)
		}
		if len(b) != footerSize {
			t.Fatalf("%s: %d bytes", p, len(b))
		}
		var r Result
		judgeFooter(&r, b, Engine{Version: "v1.5.6", Platform: p})
		if r.State != StateFound || r.Platform != p || r.EngineVersion != "v1.5.6" || r.Reason != "" {
			t.Errorf("%s on its own platform: %+v", p, r)
		}
		r = Result{}
		judgeFooter(&r, b, Engine{Version: "v1.5.7", Platform: p})
		if r.State != StateUnusable || !strings.Contains(r.Reason, "built for DuckDB v1.5.6 and this build runs v1.5.7") {
			t.Errorf("%s on another version: %+v", p, r)
		}
	}
	b, _ := os.ReadFile(filepath.Join("testdata", "spatial-v1.5.6-linux_amd64.footer"))
	var r Result
	judgeFooter(&r, b, arm)
	if r.State != StateUnusable || r.Reason != "it was built for linux_amd64 and this build is linux_arm64" {
		t.Errorf("amd64 file on arm64: %+v", r)
	}
}

// TestPureGo: this package and the packages that print its result link no
// DuckDB; only duckdbext/engine does.
func TestPureGo(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("no go tool on PATH")
	}
	for _, pkg := range []string{".", "../status", "../doctor"} {
		out, err := exec.Command("go", "list", "-deps", pkg).CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps %s: %v\n%s", pkg, err, out)
		}
		if strings.Contains(string(out), "github.com/duckdb/duckdb-go") {
			t.Errorf("%s links DuckDB; keep the engine call in internal/duckdbext/engine", pkg)
		}
	}
}

func TestBaseDir(t *testing.T) {
	home := t.TempDir()
	file := filepath.Join(home, "afile")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	const cnf = "line 4 of /etc/dbtrail/dbtrail.cnf (duckdb-extension-dir)"
	cases := []struct {
		name, env, home, origin string
		unsetEnv                bool
		want, from              string
		errHas                  string
	}{
		{name: "no override uses HOME", unsetEnv: true, home: home, want: filepath.Join(home, ".duckdb", "extensions"), from: FromHome},
		{name: "empty override is no override", env: "", home: home, want: filepath.Join(home, ".duckdb", "extensions"), from: FromHome},
		{name: "blank override refused", env: "  \t", home: home, from: envOrigin, errHas: "only spaces"},
		{name: "trailing slash cleaned", env: "/opt/dbtrail/ext/", home: home, want: "/opt/dbtrail/ext", from: envOrigin},
		{name: "double slash and dot cleaned", env: " /opt//dbtrail/./ext ", home: home, want: "/opt/dbtrail/ext", from: envOrigin},
		{name: "relative refused", env: "ext", home: home, from: envOrigin, errHas: "relative"},
		{name: "dot relative refused", env: "./ext", home: home, from: envOrigin, errHas: "relative"},
		{name: "tilde refused", env: "~/ext", home: home, from: envOrigin, errHas: "~ is not expanded"},
		{name: "two lines refused", env: "/a\n/b", home: home, from: envOrigin, errHas: "more than one line"},
		{name: "empty line of the option file refused", env: "", origin: cnf, home: home, from: cnf, errHas: cnf + " is empty"},
		{name: "blank line of the option file refused", env: "   ", origin: cnf, home: home, from: cnf, errHas: cnf + " holds only spaces"},
		{name: "relative from the option file names its line", env: "ext", origin: cnf, home: home, from: cnf, errHas: cnf + ` is "ext", a relative path`},
		{name: "no HOME", unsetEnv: true, home: "", from: FromHome, errHas: "HOME is not set"},
		{name: "HOME does not exist", unsetEnv: true, home: filepath.Join(home, "gone"), from: FromHome, errHas: "gone cannot be used (no such file or directory)"},
		{name: "HOME is a file", unsetEnv: true, home: file, from: FromHome, errHas: "is not a folder"},
		{name: "override wins over a broken HOME", env: "/srv/ext", home: "", want: "/srv/ext", from: envOrigin},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("HOME", c.home)
			t.Setenv(DirEnv, c.env)
			if c.unsetEnv {
				os.Unsetenv(DirEnv)
			}
			got, from, err := BaseDir(c.origin)
			if from != c.from {
				t.Errorf("from = %q, want %q", from, c.from)
			}
			if c.errHas != "" {
				if err == nil || !strings.Contains(err.Error(), c.errHas) {
					t.Fatalf("BaseDir() = %q, %v; want an error with %q", got, err, c.errHas)
				}
				if strings.Count(err.Error(), c.home+"/gone") > 1 {
					t.Errorf("the error repeats the path: %v", err)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("BaseDir() = %q, %v; want %q", got, err, c.want)
			}
		})
	}
}

// TestBaseDirRefusesAMovedHome: once duckdbutil has pointed HOME at its
// temporary folder, that folder is refused with both names, not reported as
// where extensions live; another HOME is unaffected.
func TestBaseDirRefusesAMovedHome(t *testing.T) {
	t.Cleanup(func() { NoteHomeMoved("", "") })
	t.Setenv(DirEnv, "")
	os.Unsetenv(DirEnv)
	tmp := t.TempDir()
	NoteHomeMoved("/home/gone", tmp)
	t.Setenv("HOME", tmp+"/")
	_, from, err := BaseDir("")
	if err == nil || from != FromHome || !strings.Contains(err.Error(), "moved by this process to the temporary folder") || !strings.Contains(err.Error(), `"/home/gone"`) {
		t.Fatalf("BaseDir() with the moved HOME: %q, %v", from, err)
	}
	// HOME was not set at all when it was moved: say so, not `because ""`.
	NoteHomeMoved("", tmp)
	if _, _, err := BaseDir(""); err == nil || !strings.Contains(err.Error(), "because HOME was not set,") || strings.Contains(err.Error(), `""`) {
		t.Fatalf("BaseDir() with a HOME moved from nothing: %v", err)
	}
	other := t.TempDir()
	t.Setenv("HOME", other)
	if d, _, err := BaseDir(""); err != nil || d != filepath.Join(other, ".duckdb", "extensions") {
		t.Fatalf("another HOME: %q, %v", d, err)
	}
}

// TestProbeEmptyDir goes through Probe, not BaseDir: the origin must reach
// BaseDir as the caller gave it, or an empty variable with no origin would be
// refused as if a line of dbtrail.cnf had set it.
func TestProbeEmptyDir(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv(DirEnv, "")
	if r := Probe("spatial", Options{Engine: arm}); r.State != StateMissing || r.From != FromHome || !strings.HasPrefix(r.Path, home+"/") {
		t.Fatalf("an empty variable, no origin: %+v", r)
	}
	const cnf = "line 7 of /etc/dbtrail/dbtrail.cnf (duckdb-extension-dir)"
	if r := Probe("spatial", Options{Engine: arm, DirOrigin: cnf}); r.State != StateUnknown || r.From != cnf || r.Path != "" || !strings.HasPrefix(r.Reason, cnf+" is empty") {
		t.Fatalf("an empty line of the file: %+v", r)
	}
}

func TestDirAndPath(t *testing.T) {
	t.Setenv(DirEnv, "/srv/ext/")
	o := Options{Engine: arm}
	d, err := Dir(o)
	if err != nil || d != "/srv/ext/v1.5.6/linux_arm64" {
		t.Fatalf("Dir() = %q, %v", d, err)
	}
	p, err := Path("spatial", o)
	if err != nil || p != "/srv/ext/v1.5.6/linux_arm64/spatial.duckdb_extension" {
		t.Fatalf("Path() = %q, %v", p, err)
	}
	for _, bad := range []string{"", "Spatial", "SPATIAL", " spatial", "spatial ", "../spatial", "a/b", "spatial.duckdb_extension", "spa\ntial"} {
		if p, err := Path(bad, o); err == nil {
			t.Errorf("Path(%q) = %q, want a refusal", bad, p)
		}
		if r := Probe(bad, o); r.State != StateUnknown || r.Path != "" || r.Reason == "" {
			t.Errorf("Probe(%q) = %+v, want unknown with a reason and no path", bad, r)
		}
	}
}

func TestProbe(t *testing.T) {
	base := t.TempDir()
	t.Setenv(DirEnv, base)
	o := Options{Engine: arm}
	dir := filepath.Join(base, "v1.5.6", "linux_arm64")
	path := filepath.Join(dir, "spatial.duckdb_extension")
	reset := func(t *testing.T) {
		t.Helper()
		_ = os.Chmod(dir, 0o755)
		_ = os.Chmod(filepath.Join(base, "v1.5.6"), 0o755)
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
		reason     string // exact, "" for none
		reasonHas  string
		root       bool // skipped as root: permissions do not apply
		wantFooter bool
	}{
		{name: "missing", setup: func(t *testing.T) {}, state: StateMissing},
		{name: "own folder missing", setup: func(t *testing.T) { os.RemoveAll(base) }, state: StateMissing, reason: "the folder " + base + " does not exist"},
		{name: "own folder is a link to nothing", setup: func(t *testing.T) {
			os.RemoveAll(base)
			if err := os.Symlink(base+"-gone", base); err != nil {
				t.Fatal(err)
			}
		}, state: StateMissing, reason: "the folder " + base + " is a link to " + base + "-gone, which does not exist"},
		{name: "found", setup: good, state: StateFound, wantFooter: true},
		{name: "exactly 512 bytes", setup: func(t *testing.T) { extFile(t, path, 512, "4", "linux_arm64", "v1.5.6", "CPP") }, state: StateFound, wantFooter: true},
		{name: "sparse 3 GiB file, only the tail is read", setup: func(t *testing.T) { extFile(t, path, 3<<30, "4", "linux_arm64", "v1.5.6", "CPP") }, state: StateFound, wantFooter: true},
		{name: "a folder", setup: func(t *testing.T) { os.MkdirAll(path, 0o755) }, state: StateUnusable, reason: "it is a folder, not a file"},
		{name: "a path part is a file", setup: func(t *testing.T) {
			os.RemoveAll(dir)
			os.WriteFile(dir, []byte("x"), 0o644)
		}, state: StateUnusable, reason: "a part of this path is a file, not a folder: " + dir},
		{name: "zero bytes", setup: func(t *testing.T) { os.WriteFile(path, nil, 0o644) }, state: StateUnusable, reasonHas: "0 bytes"},
		{name: "511 bytes", setup: func(t *testing.T) { os.WriteFile(path, make([]byte, 511), 0o644) }, state: StateUnusable, reasonHas: "511 bytes"},
		{name: "no footer", setup: func(t *testing.T) { os.WriteFile(path, make([]byte, 2048), 0o644) }, state: StateUnusable, reason: "it has no DuckDB extension footer"},
		{name: "magic 5", setup: func(t *testing.T) { extFile(t, path, 1024, "5", "linux_arm64", "v1.5.6", "CPP") }, state: StateUnusable, reasonHas: "footer"},
		{name: "other platform", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_amd64", "v1.5.6", "CPP") }, state: StateUnusable, reason: "it was built for linux_amd64 and this build is linux_arm64", wantFooter: true},
		{name: "other engine version", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.5.5", "CPP") }, state: StateUnusable, reason: "it was built for DuckDB v1.5.5 and this build runs v1.5.6", wantFooter: true},
		{name: "no ABI is compared like CPP", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.5.5", "") }, state: StateUnusable, reasonHas: "v1.5.5", wantFooter: true},
		{name: "unstable C API needs the exact version", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.5.5", "C_STRUCT_UNSTABLE") }, state: StateUnusable, reasonHas: "v1.5.5", wantFooter: true},
		{name: "unstable C API on the exact version", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.5.6", "C_STRUCT_UNSTABLE") }, state: StateFound, wantFooter: true},
		{name: "C API extension, version not compared", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.2.0", "C_STRUCT") }, state: StateFound, reasonHas: "not compared", wantFooter: true},
		{name: "unknown ABI", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.5.6", "RUST") }, state: StateUnusable, reason: `its footer names an extension type DuckDB does not know ("RUST")`, wantFooter: true},
		{name: "control bytes in a field are not printed", setup: func(t *testing.T) { extFile(t, path, 1024, "4", "linux_arm64", "v1.5.6\x1b[31m\n", "CPP") }, state: StateUnusable, reasonHas: "v1.5.6?[31m?", wantFooter: true},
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
		}, state: StateMissing, reason: "it is a link to " + filepath.Join(base, "nowhere") + ", which does not exist"},
		{name: "file not readable", root: true, setup: func(t *testing.T) { good(t); os.Chmod(path, 0o000) }, state: StateUnreadable, reason: "this user may not read the file (permission denied)"},
		{name: "folder not searchable", root: true, setup: func(t *testing.T) { good(t); os.Chmod(dir, 0o000) }, state: StateUnreadable, reason: "the folder " + dir + " does not let this user in (permission denied)"},
		{name: "a higher folder not searchable", root: true, setup: func(t *testing.T) { good(t); os.Chmod(filepath.Join(base, "v1.5.6"), 0o000) }, state: StateUnreadable, reason: "the folder " + filepath.Join(base, "v1.5.6") + " does not let this user in (permission denied)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.root && os.Geteuid() == 0 {
				t.Skip("root reads files whatever their mode")
			}
			reset(t)
			c.setup(t)
			t.Cleanup(func() { reset(t) })
			r := Probe("spatial", o)
			if r.State != c.state {
				t.Fatalf("state = %q, want %q (%+v)", r.State, c.state, r)
			}
			if r.Path != path || r.From != envOrigin || r.Name != "spatial" {
				t.Errorf("path/from/name = %q/%q/%q", r.Path, r.From, r.Name)
			}
			switch {
			case c.reasonHas != "":
				if !strings.Contains(r.Reason, c.reasonHas) {
					t.Errorf("reason %q lacks %q", r.Reason, c.reasonHas)
				}
			case r.Reason != c.reason:
				t.Errorf("reason %q, want %q", r.Reason, c.reason)
			}
			if c.wantFooter && (r.Platform == "" || r.EngineVersion == "") {
				t.Errorf("footer not reported: %+v", r)
			}
			if strings.ContainsAny(r.Reason+r.Platform+r.EngineVersion, "\x1b\n") {
				t.Errorf("a control byte reached the text: %q", r.Reason)
			}
			if s := r.Summary(); !strings.Contains(s, path) || !strings.HasSuffix(s, "; folder from "+envOrigin) {
				t.Errorf("summary %q does not say where it looked and why there", s)
			}
		})
	}
}

// TestProbeUnknown: a folder that cannot be decided is a state with its
// reason, not an error and not a path, and the reason names where a bad
// value came from.
func TestProbeUnknown(t *testing.T) {
	const cnf = "line 2 of /tmp/x/dbtrail.cnf (duckdb-extension-dir)"
	t.Setenv(DirEnv, "relative/ext")
	r := Probe("spatial", Options{Engine: arm, DirOrigin: cnf})
	if r.State != StateUnknown || r.Path != "" || r.From != cnf || !strings.Contains(r.Reason, cnf+` is "relative/ext", a relative path`) {
		t.Fatalf("Probe = %+v", r)
	}
	if s := r.Summary(); s != "not checked: "+r.Reason {
		t.Fatalf("summary %q", s)
	}
	t.Setenv(DirEnv, "")
	os.Unsetenv(DirEnv)
	t.Setenv("HOME", "")
	if r := Probe("spatial", Options{Engine: arm}); r.State != StateUnknown || r.From != FromHome || !strings.Contains(r.Reason, "HOME is not set") {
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
		{Result{State: StateFound, Path: p, From: FromHome}, "found at " + p + "; folder from HOME"},
		{Result{State: StateMissing, Path: p, From: FromHome}, "not installed: looked for " + p + "; folder from HOME"},
		{Result{State: StateMissing, Path: p, From: envOrigin, Reason: "the folder /srv/ext does not exist"}, "not installed: looked for " + p + "; the folder /srv/ext does not exist; folder from " + envOrigin},
		{Result{State: StateUnreadable, Path: p, From: FromHome, Reason: "this user may not read the file (permission denied)"}, p + " cannot be read: this user may not read the file (permission denied); folder from HOME"},
		{Result{State: StateUnusable, Path: p, From: FromHome, Reason: "it is a folder, not a file"}, p + " cannot be loaded: it is a folder, not a file; folder from HOME"},
		{Result{State: StateUnknown, From: FromHome, Reason: "HOME is not set"}, "not checked: HOME is not set"},
	} {
		if got := c.r.Summary(); got != c.want {
			t.Errorf("Summary(%s) = %q\nwant %q", c.r.State, got, c.want)
		}
	}
}
