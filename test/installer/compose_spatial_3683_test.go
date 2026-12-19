package installer

import (
	"bytes"
	"crypto/rand"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

// #3683, step 3b: with Docker Compose, the duckdb-spatial service downloads
// DuckDB's spatial extension into the dbtrail-duckdb volume, which bintrail,
// router and pg-router mount read-only at /var/lib/dbtrail-duckdb, the
// folder DBTrail's programs look in (duckdbext.SystemDir). The service runs
// the console image as root, reads the DuckDB version from the program in
// that image, and keeps the file only when its SHA-256 is one of the lines
// it carries, the same lines as install-server.sh's. Nothing waits for it,
// and every run ends with exit code 0 and one last line that starts with
// "spatial extension: ", which install.sh reads.
//
// The service's script is tested as a script: taken out of
// docker-compose.yml, its $$ turned back into $, and run with sh, with
// stand-ins for wget, uname and chown and a stand-in DBTrail program.

const (
	spatialService = "duckdb-spatial"
	spatialVolume  = "dbtrail-duckdb"
	// The stand-in program's duckdb-go-bindings version and the DuckDB
	// version it stands for, which no real fingerprint line names.
	fakeBindings = "v0.90909.0"
	fakeEngine   = "v9.9.9"
	spatialLast  = "spatial extension: "
	spatialAgain = "To try again: docker compose up duckdb-spatial"
	spatialRuns  = "DBTrail runs without it."
)

type composeSpatialDoc struct {
	Services map[string]struct {
		Image       string         `yaml:"image"`
		User        string         `yaml:"user"`
		Command     []string       `yaml:"command"`
		Environment map[string]any `yaml:"environment"`
		Volumes     []string       `yaml:"volumes"`
		DependsOn   any            `yaml:"depends_on"`
		Restart     string         `yaml:"restart"`
	} `yaml:"services"`
	Volumes map[string]any `yaml:"volumes"`
}

func readComposeSpatial(t *testing.T) (composeSpatialDoc, string) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "docker-compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc composeSpatialDoc
	if err := yaml.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	return doc, string(b)
}

// spatialScript is the duckdb-spatial service's script as compose hands it
// to sh: one command string, with each $$ turned into $.
func spatialScript(t *testing.T) string {
	t.Helper()
	doc, _ := readComposeSpatial(t)
	svc, ok := doc.Services[spatialService]
	if !ok {
		t.Fatalf("docker-compose.yml has no %s service", spatialService)
	}
	if len(svc.Command) != 1 {
		t.Fatalf("the %s service's command is %d strings, want the one script", spatialService, len(svc.Command))
	}
	return strings.ReplaceAll(svc.Command[0], "$$", "$")
}

// replaceOnce replaces the one line of script that is old.
func replaceOnce(t *testing.T, script, old, new string) string {
	t.Helper()
	if n := strings.Count(script, old+"\n"); n != 1 {
		t.Fatalf("the %s script has %q %d times, want once", spatialService, old, n)
	}
	return strings.Replace(script, old+"\n", new+"\n", 1)
}

// spatialEnv is one run of the script.
type spatialEnv struct {
	arch     string // what uname -m says; x86_64 unless set
	bindings string // the program's duckdb-go-bindings version; fakeBindings unless set
	noBind   bool   // a program with no duckdb-go-bindings line
	body     []byte // what wget serves
	wgetExit string // wget fails with this exit code
	max      string // the script's size cap, when not its own
	skip     bool   // DBTRAIL_SKIP_SPATIAL=1
	chownBad bool   // chown fails
	prep     func(vol string)
}

type spatialRun struct {
	out, vol, wgetLog string
	exit              int
}

// lastLine is the run's final "spatial extension: " line, failing the test
// when there is not exactly one, or when it is not the last line printed.
func (r spatialRun) lastLine(t *testing.T) string {
	t.Helper()
	var marked []string
	lines := strings.Split(strings.TrimRight(r.out, "\n"), "\n")
	for _, l := range lines {
		if strings.HasPrefix(l, spatialLast) {
			marked = append(marked, l)
		}
	}
	if len(marked) != 1 {
		t.Fatalf("%d lines start with %q, want exactly one:\n%s", len(marked), spatialLast, r.out)
	}
	if lines[len(lines)-1] != marked[0] {
		t.Fatalf("the %q line is not the last one printed:\n%s", spatialLast, r.out)
	}
	return marked[0]
}

// fakeExtension is a stand-in extension file and its gzip.
func fakeExtension(t *testing.T) (raw, gz []byte) {
	t.Helper()
	raw = make([]byte, 4096)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	return raw, gzipped(t, raw)
}

// runSpatial runs the service's script with want as the SHA-256 the script
// has for fakeEngine on linux_amd64 and linux_arm64.
func runSpatial(t *testing.T, want string, e spatialEnv) spatialRun {
	t.Helper()
	tmp := t.TempDir()
	bin := filepath.Join(tmp, "bin")
	vol := filepath.Join(tmp, "vol")
	for _, d := range []string{bin, vol} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if e.prep != nil {
		e.prep(vol)
	}
	prog := filepath.Join(tmp, "bintrail-console")
	bindings := e.bindings
	if bindings == "" {
		bindings = fakeBindings
	}
	body := "\x7fELF stand-in\x00path\tgithub.com/dbtrail/dbtrail/cmd/bintrail-console\ndep\tgithub.com/duckdb/duckdb-go-bindings\t" + bindings + "\th1:x=\n"
	if e.noBind {
		body = "\x7fELF stand-in\x00path\tgithub.com/dbtrail/dbtrail/cmd/bintrail-console\n"
	}
	if err := os.WriteFile(prog, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	served := filepath.Join(tmp, "served")
	if err := os.WriteFile(served, e.body, 0o644); err != nil {
		t.Fatal(err)
	}
	wgetLog := filepath.Join(tmp, "wget.log")
	stubs := map[string]string{
		"wget": `#!/bin/sh
for a in "$@"; do url=$a; done
echo "$url" >> "$WGET_LOG"
if [ -n "$WGET_EXIT" ]; then echo "wget: unable to resolve host address" >&2; exit "$WGET_EXIT"; fi
cat "$WGET_BODY"
`,
		"uname": `#!/bin/sh
echo "$STUB_ARCH"
`,
		"chown": `#!/bin/sh
[ -n "$CHOWN_FAIL" ] && { echo "chown: changing ownership: Operation not permitted" >&2; exit 1; }
exit 0
`,
	}
	for name, s := range stubs {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(s), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	script := spatialScript(t)
	script = replaceOnce(t, script, "top="+duckdbext.SystemDir, "top="+vol)
	script = replaceOnce(t, script, "prog=/usr/local/bin/bintrail-console", "prog="+prog)
	// The size cap, when the test sets one, and the stand-in's SHA-256
	// lines beside the real ones.
	newMax := "max=268435456"
	if e.max != "" {
		newMax = "max=" + e.max
	}
	script = replaceOnce(t, script, "max=268435456", newMax+"\nSPATIAL_SHA_v9_9_9_linux_amd64="+want+"\nSPATIAL_SHA_v9_9_9_linux_arm64="+want)
	arch := e.arch
	if arch == "" {
		arch = "x86_64"
	}
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = []string{
		"PATH=" + bin + ":/usr/bin:/bin",
		"HOME=" + tmp,
		"WGET_LOG=" + wgetLog,
		"WGET_BODY=" + served,
		"WGET_EXIT=" + e.wgetExit,
		"STUB_ARCH=" + arch,
	}
	if e.skip {
		cmd.Env = append(cmd.Env, "DBTRAIL_SKIP_SPATIAL=1")
	}
	if e.chownBad {
		cmd.Env = append(cmd.Env, "CHOWN_FAIL=1")
	}
	out, err := cmd.CombinedOutput()
	r := spatialRun{out: string(out), vol: vol, wgetLog: wgetLog}
	if ee, ok := err.(*exec.ExitError); ok {
		r.exit = ee.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	t.Logf("the service printed:\n%s", out)
	return r
}

func (r spatialRun) wgetCalls(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile(r.wgetLog)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Fields(string(b))
}

// volumeLeftovers lists what a run left in the volume besides folders and the
// extension files: temporary files above all.
func volumeLeftovers(t *testing.T, vol string) []string {
	t.Helper()
	var out []string
	filepath.WalkDir(vol, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			t.Fatal(err)
		}
		if d.IsDir() || d.Name() == "spatial.duckdb_extension" {
			return nil
		}
		out = append(out, strings.TrimPrefix(p, vol))
		return nil
	})
	return out
}

func extPath(vol, engine, plat string) string {
	return filepath.Join(vol, engine, plat, "spatial.duckdb_extension")
}

func TestComposeSpatial_addsTheExtension(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{body: gz})
	if r.exit != 0 {
		t.Fatalf("exit %d", r.exit)
	}
	if got, want := r.lastLine(t), spatialLast+"DuckDB v9.9.9's build for linux_amd64 added, from https://extensions.duckdb.org, checked against its SHA-256."; got != want {
		t.Errorf("last line:\n got %s\nwant %s", got, want)
	}
	if calls := r.wgetCalls(t); !slices.Equal(calls, []string{"https://extensions.duckdb.org/v9.9.9/linux_amd64/spatial.duckdb_extension.gz"}) {
		t.Errorf("wget was asked for %v", calls)
	}
	p := extPath(r.vol, fakeEngine, "linux_amd64")
	b, err := os.ReadFile(p)
	if err != nil || !bytes.Equal(b, raw) {
		t.Fatalf("the extension is not in place, unpacked (%v)", err)
	}
	for path, mode := range map[string]fs.FileMode{p: 0o644, filepath.Dir(p): 0o755 | fs.ModeDir, filepath.Dir(filepath.Dir(p)): 0o755 | fs.ModeDir} {
		fi, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode() != mode {
			t.Errorf("%s is %v, want %v", path, fi.Mode(), mode)
		}
	}
	if l := volumeLeftovers(t, r.vol); len(l) != 0 {
		t.Errorf("left behind: %v", l)
	}
}

func TestComposeSpatial_arm64(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{arch: "aarch64", body: gz})
	if _, err := os.Stat(extPath(r.vol, fakeEngine, "linux_arm64")); err != nil {
		t.Fatalf("no linux_arm64 build: %v", err)
	}
	if calls := r.wgetCalls(t); !slices.Equal(calls, []string{"https://extensions.duckdb.org/v9.9.9/linux_arm64/spatial.duckdb_extension.gz"}) {
		t.Errorf("wget was asked for %v", calls)
	}
}

func TestComposeSpatial_alreadyInPlaceIsNotDownloaded(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{body: gz, prep: func(vol string) {
		p := extPath(vol, fakeEngine, "linux_amd64")
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, raw, 0o644)
	}})
	if got, want := r.lastLine(t), spatialLast+"DuckDB v9.9.9's build for linux_amd64 is already in place, checked against its SHA-256; not downloaded again."; got != want {
		t.Errorf("last line:\n got %s\nwant %s", got, want)
	}
	if calls := r.wgetCalls(t); len(calls) != 0 {
		t.Errorf("wget was asked for %v; a restart must need no network", calls)
	}
}

func TestComposeSpatial_anotherFileInPlaceIsReplaced(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{body: gz, prep: func(vol string) {
		p := extPath(vol, fakeEngine, "linux_amd64")
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, []byte("an older build"), 0o644)
	}})
	if !strings.HasSuffix(r.lastLine(t), " added, from https://extensions.duckdb.org, checked against its SHA-256.") {
		t.Errorf("not added")
	}
	if b, _ := os.ReadFile(extPath(r.vol, fakeEngine, "linux_amd64")); !bytes.Equal(b, raw) {
		t.Error("the file was not replaced")
	}
	if !strings.Contains(r.out, "removed the file in ") {
		t.Errorf("the removal is not said:\n%s", r.out)
	}
	// With no network, the file that is not the build goes all the same:
	// what stays in the volume is a checked file or nothing.
	r = runSpatial(t, sha(raw), spatialEnv{wgetExit: "4", prep: func(vol string) {
		p := extPath(vol, fakeEngine, "linux_amd64")
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, []byte("an older build"), 0o644)
	}})
	if !strings.HasPrefix(r.lastLine(t), spatialLast+"warning: could not download ") {
		t.Errorf("no warning")
	}
	if _, err := os.Lstat(extPath(r.vol, fakeEngine, "linux_amd64")); err == nil {
		t.Error("an unchecked file was left in place")
	}
}

// Every way it can fail: a warning as the last line, exit code 0, nothing
// installed and nothing left behind.
func TestComposeSpatial_failuresWarnAndLeaveNothing(t *testing.T) {
	raw, gz := fakeExtension(t)
	other, otherGz := fakeExtension(t)
	zeros := gzipped(t, make([]byte, 8192))
	url := "https://extensions.duckdb.org/v9.9.9/linux_amd64/spatial.duckdb_extension.gz"
	for _, tc := range []struct {
		name   string
		env    spatialEnv
		want   string
		noWget bool
	}{
		{name: "another build", env: spatialEnv{body: otherGz},
			want: "the file at " + url + " is not the build of DuckDB's spatial extension this docker-compose.yml has the SHA-256 of (its SHA-256, unpacked, is " + sha(other) + "; that one is " + sha(raw) + "), so it was not added. DuckDB may have published a new build for v9.9.9; the docker-compose.yml of a newer release may know it. " + spatialRuns},
		{name: "no fingerprint for the version", env: spatialEnv{bindings: "v0.90910.0", body: gz}, noWget: true,
			want: "this image's DBTrail links DuckDB v9.9.10, and this docker-compose.yml has no SHA-256 of DuckDB's spatial extension for it, so it was not added. The docker-compose.yml of the release you run has it (docs/docker.md, Upgrading the stack). " + spatialRuns},
		{name: "no network", env: spatialEnv{wgetExit: "4"},
			want: "could not download " + url + " (wget's words are in: docker compose logs duckdb-spatial; no network from the container, a proxy in the way, or a connection cut short), so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
		{name: "an HTTP error", env: spatialEnv{wgetExit: "8"},
			want: "DuckDB's extension repository answered " + url + " with an error (wget's words are in: docker compose logs duckdb-spatial), so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
		{name: "a proxy's page", env: spatialEnv{body: []byte("<html>blocked</html>")},
			want: "the answer from " + url + " is not a gzip file (a proxy's page, most likely), so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
		{name: "too large", env: spatialEnv{body: gz, max: "1024"},
			want: "the file at " + url + " is larger than 0 MB, which is not DuckDB's spatial extension, so it was not added. " + spatialRuns},
		{name: "unpacks too large", env: spatialEnv{body: zeros, max: "4096"},
			want: url + " unpacks to more than 0 MB, which is not DuckDB's spatial extension, so it was not added. " + spatialRuns},
		{name: "cut short", env: spatialEnv{body: gz[:len(gz)/2]},
			want: url + " is not a whole gzip file (cut short, or damaged), so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
		{name: "another machine", env: spatialEnv{arch: "s390x", body: gz}, noWget: true,
			want: "DuckDB publishes no build of DuckDB's spatial extension for this machine (s390x), so it was not added. " + spatialRuns},
		{name: "no version in the program", env: spatialEnv{noBind: true, body: gz}, noWget: true,
			want: "could not tell which DuckDB this image's DBTrail links (read: \"\"), so DuckDB's spatial extension was not added. " + spatialRuns},
		{name: "the volume cannot be put in order", env: spatialEnv{chownBad: true, body: gz}, noWget: true,
			want: "could not put the volume dbtrail-duckdb in order (the words are in: docker compose logs duckdb-spatial), so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := runSpatial(t, sha(raw), tc.env)
			if r.exit != 0 {
				t.Errorf("exit %d: the service must always end with 0", r.exit)
			}
			if got, want := r.lastLine(t), spatialLast+"warning: "+tc.want; got != want {
				t.Errorf("last line:\n got %s\nwant %s", got, want)
			}
			if tc.noWget && len(r.wgetCalls(t)) != 0 {
				t.Errorf("wget was asked for %v", r.wgetCalls(t))
			}
			if _, err := os.Stat(extPath(r.vol, fakeEngine, "linux_amd64")); err == nil {
				t.Error("an extension was put in place")
			}
			if l := volumeLeftovers(t, r.vol); len(l) != 0 {
				t.Errorf("left behind: %v", l)
			}
		})
	}
}

func TestComposeSpatial_skip(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{skip: true, body: gz, prep: func(vol string) {
		os.MkdirAll(filepath.Join(vol, "v1.0.0"), 0o755)
	}})
	if got := r.lastLine(t); got != spatialLast+"not added: DBTRAIL_SKIP_SPATIAL=1 is set." {
		t.Errorf("last line: %s", got)
	}
	if len(r.wgetCalls(t)) != 0 {
		t.Error("wget was called")
	}
	if _, err := os.Stat(filepath.Join(r.vol, "v1.0.0")); err != nil {
		t.Error("a skipped run changed the volume")
	}
}

// Builds for other DuckDB versions go, but only once the version is known:
// a run that could not read it may be looking at a program that needs one
// of them.
func TestComposeSpatial_prunesOnlyWhenTheVersionIsKnown(t *testing.T) {
	raw, gz := fakeExtension(t)
	old := func(vol string) {
		p := extPath(vol, "v1.0.0", "linux_amd64")
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, []byte("old"), 0o644)
	}
	r := runSpatial(t, sha(raw), spatialEnv{body: gz, prep: old})
	if _, err := os.Stat(filepath.Join(r.vol, "v1.0.0")); err == nil {
		t.Error("v1.0.0 was kept")
	}
	if !strings.Contains(r.out, "removed DuckDB's spatial extension v1.0.0: this image's DBTrail links DuckDB v9.9.9\n") {
		t.Errorf("the removal is not said")
	}
	r = runSpatial(t, sha(raw), spatialEnv{noBind: true, body: gz, prep: old})
	if _, err := os.Stat(filepath.Join(r.vol, "v1.0.0")); err != nil {
		t.Error("v1.0.0 was removed by a run that could not read its version")
	}
	// A version with no SHA-256 here is still a version read: the old one
	// goes, as install-server.sh's prune does.
	r = runSpatial(t, sha(raw), spatialEnv{bindings: "v0.90910.0", body: gz, prep: old})
	if _, err := os.Stat(filepath.Join(r.vol, "v1.0.0")); err == nil {
		t.Error("v1.0.0 was kept")
	}
}

// The volume is the service's alone: what it finds there is put right, not
// refused.
func TestComposeSpatial_putsTheVolumeInOrder(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{body: gz, prep: func(vol string) {
		os.Symlink("/etc", filepath.Join(vol, "a-link"))
		os.WriteFile(filepath.Join(vol, ".spatial.duckdb_extension.abc123"), []byte("cut short"), 0o600)
		// A file where the version's folder goes, under a folder others can write.
		os.Mkdir(filepath.Join(vol, "wide"), 0o777)
		os.Chmod(filepath.Join(vol, "wide"), 0o777)
		os.WriteFile(filepath.Join(vol, "wide", "loose"), []byte("x"), 0o666)
		os.Chmod(filepath.Join(vol, "wide", "loose"), 0o666)
		os.WriteFile(filepath.Join(vol, "one"), []byte("two names"), 0o644)
		os.Link(filepath.Join(vol, "one"), filepath.Join(vol, "two"))
		os.WriteFile(filepath.Join(vol, fakeEngine), []byte("a file where a folder goes"), 0o644)
	}})
	if !strings.HasSuffix(r.lastLine(t), " added, from https://extensions.duckdb.org, checked against its SHA-256.") {
		t.Fatal("not added")
	}
	for _, gone := range []string{"a-link", ".spatial.duckdb_extension.abc123", "one", "two"} {
		if _, err := os.Lstat(filepath.Join(r.vol, gone)); err == nil {
			t.Errorf("%s is still there", gone)
		}
	}
	for p, mode := range map[string]fs.FileMode{"wide": 0o755 | fs.ModeDir, "wide/loose": 0o644} {
		fi, err := os.Lstat(filepath.Join(r.vol, p))
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode() != mode {
			t.Errorf("%s is %v, want %v", p, fi.Mode(), mode)
		}
	}
	if b, _ := os.ReadFile(extPath(r.vol, fakeEngine, "linux_amd64")); !bytes.Equal(b, raw) {
		t.Error("the extension is not in place")
	}
}

// A folder where the file goes is replaced by the file.
func TestComposeSpatial_aFolderWhereTheFileGoes(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{body: gz, prep: func(vol string) {
		os.MkdirAll(filepath.Join(extPath(vol, fakeEngine, "linux_amd64"), "inside"), 0o755)
	}})
	if b, err := os.ReadFile(extPath(r.vol, fakeEngine, "linux_amd64")); err != nil || !bytes.Equal(b, raw) {
		t.Fatalf("the extension is not in place: %v", err)
	}
}

// ── the compose file's wiring ───────────────────────────────────────────

// composeFingerprints reads the SPATIAL_SHA_ lines of the service's script
// the way fingerprints reads install-server.sh's.
func composeFingerprints(t *testing.T) map[string]string {
	t.Helper()
	var lines []string
	for _, l := range strings.Split(spatialScript(t), "\n") {
		if strings.HasPrefix(strings.TrimSpace(l), "SPATIAL_SHA_") {
			lines = append(lines, strings.TrimSpace(l))
		}
	}
	text := strings.Join(lines, "\n")
	out := map[string]string{}
	for _, l := range lines {
		if !fingerprintRE.MatchString(l) {
			t.Errorf("the %s service has %q, which is not SPATIAL_SHA_v<major>_<minor>_<patch>_linux_<amd64|arm64>=<sha256>", spatialService, l)
		}
	}
	for _, m := range fingerprintRE.FindAllStringSubmatch(text, -1) {
		out[m[1]+"."+m[2]+"."+m[3]+" "+m[4]] = m[5]
	}
	if len(out) == 0 {
		t.Fatalf("the %s service has no SPATIAL_SHA_ lines", spatialService)
	}
	return out
}

// The two installers download the same files: their SHA-256 lines are the
// same, every one, so the check of install-server.sh's lines against
// DuckDB's files (spatial_fingerprints) and against the newest release's
// DuckDB holds for the compose file too.
func TestComposeSpatial_fingerprintsAreInstallServers(t *testing.T) {
	got, want := composeFingerprints(t), fingerprints(t)
	for k, v := range want {
		if got[k] != v {
			t.Errorf("DuckDB %s: install-server.sh has %s, docker-compose.yml has %q", k, v, got[k])
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("DuckDB %s: docker-compose.yml has %s, install-server.sh has none", k, v)
		}
	}
}

// shellFuncIn is the body of the shell function name in text, each line
// trimmed.
func shellFuncIn(t *testing.T, text, name, where string) string {
	t.Helper()
	m := regexp.MustCompile(`(?s)\n[ \t]*` + name + `\(\) \{\n(.*?)\n[ \t]*\}\n`).FindStringSubmatch(text)
	if m == nil {
		t.Fatalf("%s has no %s() function", where, name)
	}
	var out []string
	for _, l := range strings.Split(m[1], "\n") {
		out = append(out, strings.TrimSpace(l))
	}
	return strings.Join(out, "\n")
}

// Both installers read the same DuckDB version out of the same program.
func TestComposeSpatial_duckdbOfIsInstallServers(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	if err != nil {
		t.Fatal(err)
	}
	server := shellFuncIn(t, string(b), "duckdb_of", "install-server.sh")
	compose := shellFuncIn(t, "\n"+spatialScript(t), "duckdb_of", "the "+spatialService+" service")
	if server != compose {
		t.Errorf("duckdb_of differs:\ninstall-server.sh:\n%s\ndocker-compose.yml:\n%s", server, compose)
	}
	if !strings.Contains(spatialScript(t), `"github.com/duckdb/duckdb-go-bindings${tab}v0\.[0-9]*\.[0-9]*"`) ||
		!strings.Contains(string(b), `"github.com/duckdb/duckdb-go-bindings${tab}v0\.[0-9]*\.[0-9]*"`) {
		t.Error("the two installers no longer look for the same duckdb-go-bindings text")
	}
}

// Compose replaces every ${...} and $NAME in a command with .env's values;
// the script's own must be written $$.
func TestComposeSpatial_everyDollarIsTheScripts(t *testing.T) {
	doc, _ := readComposeSpatial(t)
	cmd := doc.Services[spatialService].Command[0]
	if rest := strings.ReplaceAll(cmd, "$$", ""); strings.Contains(rest, "$") {
		i := strings.Index(rest, "$")
		t.Errorf("a $ that compose would fill in: %q", rest[max(0, i-30):min(len(rest), i+30)])
	}
}

func TestComposeSpatial_wiring(t *testing.T) {
	doc, text := readComposeSpatial(t)
	svc := doc.Services[spatialService]
	if svc.User != "0:0" {
		t.Errorf("%s runs as %q: it must be root, to own the volume", spatialService, svc.User)
	}
	if svc.Image == "" || svc.Image != doc.Services["bintrail"].Image {
		t.Errorf("%s runs %q and bintrail %q: the DuckDB version is read from the program it runs with", spatialService, svc.Image, doc.Services["bintrail"].Image)
	}
	if svc.Restart != "" && svc.Restart != "no" {
		t.Errorf("%s restarts (%s): it runs once per up", spatialService, svc.Restart)
	}
	if v := svc.Environment["DBTRAIL_SKIP_SPATIAL"]; v != "${DBTRAIL_SKIP_SPATIAL:-}" {
		t.Errorf("DBTRAIL_SKIP_SPATIAL is %v, want it passed from .env", v)
	}
	writer := spatialVolume + ":" + duckdbext.SystemDir
	if !slices.Equal(svc.Volumes, []string{writer}) {
		t.Errorf("%s mounts %v, want only %s", spatialService, svc.Volumes, writer)
	}
	if _, ok := doc.Volumes[spatialVolume]; !ok {
		t.Errorf("the %s volume is not declared", spatialVolume)
	}
	if !strings.Contains(spatialScript(t), "\ntop="+duckdbext.SystemDir+"\n") && !strings.HasPrefix(spatialScript(t), "top="+duckdbext.SystemDir+"\n") {
		t.Errorf("the script does not write to %s", duckdbext.SystemDir)
	}
	reader := writer + ":ro"
	for name, s := range doc.Services {
		for _, v := range s.Volumes {
			if name != spatialService && strings.HasPrefix(v, spatialVolume+":") && v != reader {
				t.Errorf("%s mounts %s; only %s writes it, the others mount %s", name, v, spatialService, reader)
			}
		}
		if strings.Contains(strings.ReplaceAll(fmtAny(s.DependsOn), "\n", " "), spatialService) {
			t.Errorf("%s waits for %s; nothing may: DBTrail runs without the extension", name, spatialService)
		}
	}
	for _, name := range []string{"bintrail", "router", "pg-router"} {
		if !slices.Contains(doc.Services[name].Volumes, reader) {
			t.Errorf("%s does not mount %s", name, reader)
		}
	}
	// deploy/helm/test.sh reads the history store from index-mysql to
	// bintrail: nothing of this service may fall in that stretch.
	a, b := strings.Index(text, "\n  index-mysql:\n"), strings.Index(text, "\n  bintrail:\n")
	if a < 0 || b < a {
		t.Fatal("index-mysql and bintrail are not where deploy/helm/test.sh reads them")
	}
	if strings.Contains(text[a:b], spatialService) {
		t.Errorf("%s sits between index-mysql and bintrail, which deploy/helm/test.sh reads as the history store", spatialService)
	}
}

func fmtAny(v any) string {
	b, _ := yaml.Marshal(v)
	return string(b)
}

// A named volume mounted on a folder the image has takes that folder's
// owner: the images must not make /var/lib/dbtrail-duckdb, or a fresh volume
// could start out writable by user 999, who runs the statements.
func TestComposeSpatial_noImageMakesTheFolder(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "..", "build", "Dockerfile*"))
	if err != nil || len(files) < 4 {
		t.Fatalf("found %d Dockerfiles (%v)", len(files), err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), "dbtrail-duckdb") {
			t.Errorf("%s names dbtrail-duckdb", f)
		}
	}
}

// ── install.sh's line ───────────────────────────────────────────────────

// spatialWarningLog is the service's log after a download that failed, as
// the script prints it.
func spatialWarningLog(t *testing.T) string {
	t.Helper()
	raw, _ := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{wgetExit: "4"})
	return r.out
}

func TestInstaller_saysHowTheSpatialDownloadEnded(t *testing.T) {
	raw, gz := fakeExtension(t)
	added := runSpatial(t, sha(raw), spatialEnv{body: gz, prep: func(vol string) {
		os.MkdirAll(filepath.Join(vol, "v1.0.0"), 0o755)
	}}).out
	warned := spatialWarningLog(t)
	for _, tc := range []struct {
		name, log, want string
	}{
		{"added", added, "    DuckDB's spatial extension: DuckDB v9.9.9's build for linux_amd64 added, from https://extensions.duckdb.org, checked against its SHA-256."},
		{"compose v1's prefix", prefixed(added, "dbtrail_duckdb-spatial_1  | "), "    DuckDB's spatial extension: DuckDB v9.9.9's build for linux_amd64 added, from https://extensions.duckdb.org, checked against its SHA-256."},
		{"warned", warned, "!  DuckDB's spatial extension: could not download https://extensions.duckdb.org/v9.9.9/linux_amd64/spatial.duckdb_extension.gz (wget's words are in: docker compose logs duckdb-spatial; no network from the container, a proxy in the way, or a connection cut short), so DuckDB's spatial extension was not added. DBTrail runs without it. To try again: docker compose up duckdb-spatial"},
		{"still going", "removed DuckDB's spatial extension v1.0.0: this image's DBTrail links DuckDB v9.9.9", "    DuckDB's spatial extension is still downloading. To see how it ends: cd "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := install(t, "STUB_SERVICES=index-init duckdb-spatial bintrail", "STUB_SPATIAL_LOG="+tc.log)
			if r.failed || !isUp(r.out) {
				t.Fatalf("the install did not finish:\n%s", r.out)
			}
			if !strings.Contains(r.out, tc.want) {
				t.Errorf("want %q in:\n%s", tc.want, r.out)
			}
			if tc.name == "still going" && !strings.Contains(r.out, "cd "+r.dir+" && docker compose logs duckdb-spatial") {
				t.Errorf("the command to see its end is not said:\n%s", r.out)
			}
			for _, h := range sentenceHits(t, r.out, r.dir) {
				t.Errorf("banned in a sentence the installer prints: %s", h)
			}
			n := 0
			for _, l := range strings.Split(r.out, "\n") {
				if strings.Contains(l, "DuckDB's spatial extension") {
					n++
				}
			}
			if n != 1 {
				t.Errorf("%d lines speak of the spatial extension, want one:\n%s", n, r.out)
			}
		})
	}
	// The PostgreSQL path says it with its own words too.
	r := installScript(t, "install-postgres.sh", nil, "STUB_SERVICES=duckdb-spatial", "STUB_SPATIAL_LOG="+warned)
	if !strings.Contains(r.out, "!  DuckDB's spatial extension: could not download") {
		t.Errorf("the PostgreSQL path does not say it:\n%s", r.out)
	}
	for _, h := range sentenceHits(t, r.out, r.dir) {
		t.Errorf("banned in a sentence the PostgreSQL installer prints: %s", h)
	}
}

func prefixed(log, p string) string {
	var out []string
	for _, l := range strings.Split(strings.TrimRight(log, "\n"), "\n") {
		out = append(out, p+l)
	}
	return strings.Join(out, "\n")
}

// A compose file from before the service has none, and nothing is said.
func TestInstaller_noSpatialLineWithoutTheService(t *testing.T) {
	r := install(t, "STUB_SERVICES=index-init bintrail", "STUB_SPATIAL_LOG=spatial extension: warning: x")
	if strings.Contains(r.out, "spatial") {
		t.Errorf("a stack without the service is told about it:\n%s", r.out)
	}
}
