package installer

import (
	"bytes"
	"crypto/rand"
	"fmt"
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
	skipAs   string // DBTRAIL_SKIP_SPATIAL set to this, when not empty
	chownBad bool   // chown fails
	// failCmd, one program or several with a space between, fails the way a
	// real one does when one of its arguments holds failArg (or always, with
	// failArg empty); otherwise the real command runs.
	failCmd, failArg string
	noWget           bool // the image has no wget
	// chart runs the Helm chart's script instead (#3714). wgetSleep makes
	// wget wait that many seconds before it answers, and limit is the
	// chart's cap on the download, when not its own.
	chart            bool
	wgetSleep, limit string
	missing          []string // programs the image does not have
	base             string   // the chart's script asks this server, with the machine's own wget
	stop             bool     // the script is sent TERM once wget was started
	stopAt           string   // the script is sent TERM while it runs this program
	hostname         string   // the pod's name, which Kubernetes sets
	prep             func(vol string)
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
[ -z "$WGET_SLEEP" ] || sleep "$WGET_SLEEP"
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
	for _, failCmd := range strings.Fields(e.failCmd) {
		real, err := exec.LookPath(failCmd)
		if err != nil {
			t.Fatal(err)
		}
		stubs[failCmd] = `#!/bin/sh
for a in "$@"; do
  case "$a" in *"$FAIL_ARG"*) echo "` + failCmd + `: $a: Permission denied" >&2; exit 1 ;; esac
done
[ $# -eq 0 ] && [ -z "$FAIL_ARG" ] && { echo "` + failCmd + `: Input/output error" >&2; exit 1; }
exec ` + real + ` "$@"
`
	}
	if e.stopAt != "" {
		real, err := exec.LookPath(e.stopAt)
		if err != nil {
			t.Fatal(err)
		}
		stubs[e.stopAt] = "#!/bin/sh\nkill -TERM $PPID\nexec " + real + ` "$@"` + "\n"
	}
	path := bin + ":/usr/bin:/bin"
	if e.base != "" {
		delete(stubs, "wget")
	}
	if e.noWget {
		e.missing = append(e.missing, "wget")
	}
	if len(e.missing) > 0 {
		for _, m := range e.missing {
			delete(stubs, m)
		}
		// The machine's own programs, all but those.
		sys := filepath.Join(tmp, "sys")
		mustDo(t, os.Mkdir(sys, 0o755))
		for _, d := range []string{"/usr/bin", "/bin"} {
			ents, err := os.ReadDir(d)
			if err != nil {
				t.Fatal(err)
			}
			for _, en := range ents {
				if slices.Contains(e.missing, en.Name()) {
					continue
				}
				if _, err := os.Lstat(filepath.Join(sys, en.Name())); err == nil {
					continue
				}
				mustDo(t, os.Symlink(filepath.Join(d, en.Name()), filepath.Join(sys, en.Name())))
			}
		}
		path = bin + ":" + sys
	}
	for name, s := range stubs {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(s), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	script := spatialScript(t)
	if e.chart {
		script = chartSpatialScript(t)
	}
	script = replaceOnce(t, script, "top="+duckdbext.SystemDir, "top="+vol)
	script = replaceOnce(t, script, "prog=/usr/local/bin/bintrail-console", "prog="+prog)
	// The size cap, when the test sets one, and the stand-in's SHA-256
	// lines beside the real ones.
	newMax := "max=268435456"
	if e.max != "" {
		newMax = "max=" + e.max
	}
	script = replaceOnce(t, script, "max=268435456", newMax+"\nSPATIAL_SHA_v9_9_9_linux_amd64="+want+"\nSPATIAL_SHA_v9_9_9_linux_arm64="+want)
	if e.limit != "" {
		script = replaceOnce(t, script, "limit=120", "limit="+e.limit)
	}
	if e.base != "" {
		script = replaceOnce(t, script, "base=https://extensions.duckdb.org", "base="+e.base)
	}
	arch := e.arch
	if arch == "" {
		arch = "x86_64"
	}
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = []string{
		"PATH=" + path,
		"FAIL_ARG=" + e.failArg,
		"HOME=" + tmp,
		"WGET_LOG=" + wgetLog,
		"WGET_BODY=" + served,
		"WGET_EXIT=" + e.wgetExit,
		"WGET_SLEEP=" + e.wgetSleep,
		"STUB_ARCH=" + arch,
	}
	if e.hostname != "" {
		cmd.Env = append(cmd.Env, "HOSTNAME="+e.hostname)
	}
	if e.skip {
		cmd.Env = append(cmd.Env, "DBTRAIL_SKIP_SPATIAL=1")
	}
	if e.skipAs != "" {
		cmd.Env = append(cmd.Env, "DBTRAIL_SKIP_SPATIAL="+e.skipAs)
	}
	if e.chownBad {
		cmd.Env = append(cmd.Env, "CHOWN_FAIL=1")
	}
	if e.stop {
		return stopSpatial(t, cmd, vol, wgetLog)
	}
	out, err := cmd.CombinedOutput()
	r := spatialRun{out: string(out), vol: vol, wgetLog: wgetLog}
	if ee, ok := err.(*exec.ExitError); ok {
		r.exit = ee.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	t.Logf("the service printed:\n%s", out)
	if e.chart {
		return r
	}
	// Every run starts with its run line, which install.sh splits the log
	// by: `up -d` starts the same container again, and its log holds every
	// run.
	if first, _, _ := strings.Cut(r.out, "\n"); !spatialRunLine.MatchString(first) {
		t.Errorf("the first line is %q, not the run line", first)
	}
	return r
}

var spatialRunLine = regexp.MustCompile(`^spatial extension run: \d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$`)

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

// mustDo fails the test when a step of its preparation fails, so a
// preparation that did not happen is never read as the script's doing.
func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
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
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, raw, 0o644))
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
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, []byte("an older build"), 0o644))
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
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, []byte("an older build"), 0o644))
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

const spatialEmpty = "To empty it: docker compose run --rm --no-deps --entrypoint sh duckdb-spatial -c 'rm -rf /var/lib/dbtrail-duckdb/*'"

func TestComposeSpatial_skip(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{skip: true, body: gz, prep: func(vol string) {
		mustDo(t, os.MkdirAll(filepath.Join(vol, "v1.0.0"), 0o755))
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
	// A file an earlier run put there stays, and the line says so, with the
	// command that empties the volume.
	r = runSpatial(t, sha(raw), spatialEnv{skip: true, body: gz, prep: func(vol string) {
		p := extPath(vol, fakeEngine, "linux_amd64")
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, raw, 0o644))
	}})
	if got, want := r.lastLine(t), spatialLast+"not added: DBTRAIL_SKIP_SPATIAL=1 is set. The volume dbtrail-duckdb still holds what an earlier run put there, and the console could load it. "+spatialEmpty; got != want {
		t.Errorf("last line:\n got %s\nwant %s", got, want)
	}
	if _, err := os.Stat(extPath(r.vol, fakeEngine, "linux_amd64")); err != nil {
		t.Error("a skipped run removed the file")
	}
	// 0 downloads; any other value downloads nothing, since it may have
	// been meant as 1, as install-server.sh refuses it.
	r = runSpatial(t, sha(raw), spatialEnv{skipAs: "0", body: gz})
	if !strings.HasSuffix(r.lastLine(t), " added, from https://extensions.duckdb.org, checked against its SHA-256.") {
		t.Error("DBTRAIL_SKIP_SPATIAL=0 did not add it")
	}
	for _, v := range []string{"yes", "true", " 1"} {
		r = runSpatial(t, sha(raw), spatialEnv{skipAs: v, body: gz})
		if got, want := r.lastLine(t), spatialLast+`warning: DBTRAIL_SKIP_SPATIAL is "`+v+`", and it takes 1 (do not download) or 0, so DuckDB's spatial extension was not downloaded. `+spatialRuns; got != want {
			t.Errorf("%q, last line:\n got %s\nwant %s", v, got, want)
		}
		if len(r.wgetCalls(t)) != 0 || r.exit != 0 {
			t.Errorf("%q: wget asked for %v, exit %d", v, r.wgetCalls(t), r.exit)
		}
	}
}

// What a run cannot check does not stay quietly: a version with no SHA-256
// here loses its files, and a run that cannot read its version says the
// volume's files were left unchecked, with the command that empties it.
func TestComposeSpatial_uncheckedFilesAreSaid(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{bindings: "v0.90910.0", body: gz, prep: func(vol string) {
		p := extPath(vol, "v9.9.10", "linux_amd64")
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, []byte("never checked"), 0o644))
	}})
	if _, err := os.Lstat(filepath.Join(r.vol, "v9.9.10")); err == nil {
		t.Error("a build with no SHA-256 here was left in the volume")
	}
	// install.sh shows the last line only, so the removal is said there.
	if got, want := r.lastLine(t), spatialLast+"warning: this image's DBTrail links DuckDB v9.9.10, and this docker-compose.yml has no SHA-256 of DuckDB's spatial extension for it, so it was not added. The docker-compose.yml of the release you run has it (docs/docker.md, Upgrading the stack). What an earlier run left for v9.9.10 was removed, since it could not be checked. "+spatialRuns; got != want {
		t.Errorf("last line:\n got %s\nwant %s", got, want)
	}
	r = runSpatial(t, sha(raw), spatialEnv{noBind: true, body: gz, prep: func(vol string) {
		p := extPath(vol, "v1.0.0", "linux_amd64")
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, []byte("old"), 0o644))
	}})
	if got, want := r.lastLine(t), spatialLast+`warning: could not tell which DuckDB this image's DBTrail links (read: ""), so DuckDB's spatial extension was not added. What the volume dbtrail-duckdb already holds was left there unchecked, and the console could load it. `+spatialEmpty; got != want {
		t.Errorf("last line:\n got %s\nwant %s", got, want)
	}
	if _, err := os.Stat(extPath(r.vol, "v1.0.0", "linux_amd64")); err != nil {
		t.Error("the file was removed by a run that could not read its version")
	}
}

// The script downloads with wget: the console image's base installs it on
// Debian and nothing removes it, and an image without it is said as such,
// not as a network problem.
func TestComposeSpatial_wget(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "build", "Dockerfile.console-base"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(b)
	if !regexp.MustCompile(`(?m)^FROM debian:`).MatchString(text) {
		t.Error("build/Dockerfile.console-base is not built on Debian, whose wget, gzip, od and sha256sum the script uses")
	}
	if !regexp.MustCompile(`apt-get install[^;]*\bwget\b`).MatchString(text) {
		t.Error("build/Dockerfile.console-base does not install wget")
	}
	if regexp.MustCompile(`(?m)(purge|apt-get remove|autoremove|dpkg -r|rm [^;]*wget)`).MatchString(text) {
		t.Error("build/Dockerfile.console-base removes something, and wget may go with it")
	}
	for _, f := range []string{"Dockerfile.bintrail-console", "Dockerfile.bintrail-console.goreleaser"} {
		b, err := os.ReadFile(filepath.Join("..", "..", "build", f))
		if err != nil {
			t.Fatal(err)
		}
		if !regexp.MustCompile(`(?m)^FROM ghcr\.io/dbtrail/bintrail-console-base:`).Match(b) {
			t.Errorf("%s is not built on the console base image", f)
		}
	}
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{noWget: true, body: gz})
	if got, want := r.lastLine(t), spatialLast+"warning: this image has no wget, so DuckDB's spatial extension was not downloaded. "+spatialRuns; got != want {
		t.Errorf("last line:\n got %s\nwant %s", got, want)
	}
}

// A real answer past the cap: the stand-in wget and gzip are cut off by
// head mid-write (SIGPIPE), and the line still says what was too large.
func TestComposeSpatial_largeAnswersStopAtTheCap(t *testing.T) {
	raw, _ := fakeExtension(t)
	big := make([]byte, 2<<20)
	if _, err := rand.Read(big); err != nil {
		t.Fatal(err)
	}
	url := "https://extensions.duckdb.org/v9.9.9/linux_amd64/spatial.duckdb_extension.gz"
	for _, tc := range []struct {
		body []byte
		want string
	}{
		{big, "warning: the file at " + url + " is larger than 1 MB, which is not DuckDB's spatial extension, so it was not added. " + spatialRuns},
		{gzipped(t, make([]byte, 4<<20)), "warning: " + url + " unpacks to more than 1 MB, which is not DuckDB's spatial extension, so it was not added. " + spatialRuns},
	} {
		r := runSpatial(t, sha(raw), spatialEnv{body: tc.body, max: "1048576"})
		if got := r.lastLine(t); got != spatialLast+tc.want {
			t.Errorf("last line:\n got %s\nwant %s", got, spatialLast+tc.want)
		}
		if r.exit != 0 {
			t.Errorf("exit %d", r.exit)
		}
		if l := volumeLeftovers(t, r.vol); len(l) != 0 {
			t.Errorf("left behind: %v", l)
		}
	}
}

// With the DuckDB this repository builds against (go.mod), the script
// checks against install-server.sh's SHA-256 for it, and names it.
func TestComposeSpatial_realVersion(t *testing.T) {
	mod, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^\s*github\.com/duckdb/duckdb-go-bindings (v0\.(\d+)\.\d+)`).FindSubmatch(mod)
	if m == nil {
		t.Fatal("go.mod has no duckdb-go-bindings line")
	}
	n := 0
	for _, c := range string(m[2]) {
		n = n*10 + int(c-'0')
	}
	engine := fmt.Sprintf("v%d.%d.%d", n/10000, n/100%100, n%100)
	server, err := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	if err != nil {
		t.Fatal(err)
	}
	key := "SPATIAL_SHA_" + strings.ReplaceAll(engine, ".", "_") + "_linux_amd64="
	sm := regexp.MustCompile(`(?m)^` + key + `([0-9a-f]{64})$`).FindSubmatch(server)
	if sm == nil {
		t.Fatalf("install-server.sh has no %s line", key)
	}
	// The SHA-256 runSpatial adds is for the stand-in v9.9.9 only; this run
	// reads the real lines.
	raw, otherGz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{bindings: string(m[1]), body: otherGz})
	got := r.lastLine(t)
	url := "https://extensions.duckdb.org/" + engine + "/linux_amd64/spatial.duckdb_extension.gz"
	if !strings.Contains(got, "warning: the file at "+url+" is not the build") || !strings.Contains(got, "; that one is "+string(sm[1])+"), so it was not added.") {
		t.Errorf("the line does not name %s and install-server.sh's SHA-256 for it:\n%s", engine, got)
	}
	if calls := r.wgetCalls(t); !slices.Equal(calls, []string{url}) {
		t.Errorf("wget was asked for %v", calls)
	}
}

// When a command the script runs fails, the run still ends with exit code 0
// and a last line that says which step failed, and leaves nothing behind.
func TestComposeSpatial_commandsThatFail(t *testing.T) {
	raw, gz := fakeExtension(t)
	logs := "(the words are in: docker compose logs duckdb-spatial)"
	for _, tc := range []struct {
		name, cmd, arg string
		bad            bool // a file that is not the build sits where it goes
		want           string
	}{
		{name: "the file that is not the build cannot be removed", cmd: "rm", arg: "spatial.duckdb_extension", bad: true},
		{name: "a folder", cmd: "mkdir", arg: "/v9.9.9",
			want: "warning: could not make the folder %VOL%/v9.9.9 " + logs + ", so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
		{name: "a temporary file", cmd: "mktemp",
			want: "warning: could not write in the volume dbtrail-duckdb (is the disk full?), so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
		{name: "reading the download back", cmd: "wc",
			want: "warning: could not read back the download in the volume dbtrail-duckdb " + logs + ", so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
		{name: "the SHA-256", cmd: "sha256sum",
			want: "warning: could not compute the SHA-256 of what was unpacked in the volume dbtrail-duckdb " + logs + ", so DuckDB's spatial extension was not added. " + spatialRuns + " " + spatialAgain},
		{name: "the move into place", cmd: "mv",
			want: "warning: could not move DuckDB's spatial extension into %VOL%/v9.9.9/linux_amd64 " + logs + ", so it was not added. " + spatialRuns + " " + spatialAgain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := spatialEnv{body: gz, failCmd: tc.cmd, failArg: tc.arg}
			if tc.bad {
				e.prep = func(vol string) {
					p := extPath(vol, fakeEngine, "linux_amd64")
					mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
					mustDo(t, os.WriteFile(p, []byte("an older build"), 0o644))
				}
			}
			r := runSpatial(t, sha(raw), e)
			if r.exit != 0 {
				t.Errorf("exit %d: the service must always end with 0", r.exit)
			}
			got := r.lastLine(t)
			if tc.bad {
				want := spatialLast + "warning: could not remove the file in " + filepath.Join(r.vol, fakeEngine, "linux_amd64") + ", which is not the build this docker-compose.yml has the SHA-256 of " + logs + ", so the console could load it. To remove it: docker compose down, then docker volume rm with the name docker volume ls shows for dbtrail-duckdb."
				if got != want {
					t.Errorf("last line:\n got %s\nwant %s", got, want)
				}
				if strings.Contains(got, spatialRuns) {
					t.Error("a file DuckDB may load is said to be absent")
				}
				if len(r.wgetCalls(t)) != 0 {
					t.Errorf("wget was asked for %v", r.wgetCalls(t))
				}
				return
			}
			if want := spatialLast + strings.ReplaceAll(tc.want, "%VOL%", r.vol); got != want {
				t.Errorf("last line:\n got %s\nwant %s", got, want)
			}
			if _, err := os.Stat(extPath(r.vol, fakeEngine, "linux_amd64")); err == nil {
				t.Error("an extension was put in place")
			}
			if l := volumeLeftovers(t, r.vol); len(l) != 0 {
				t.Errorf("left behind: %v", l)
			}
		})
	}
	// An old build that cannot be removed is said, and the run goes on.
	r := runSpatial(t, sha(raw), spatialEnv{body: gz, failCmd: "rm", failArg: "v1.0.0", prep: func(vol string) {
		p := extPath(vol, "v1.0.0", "linux_amd64")
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, []byte("old"), 0o644))
	}})
	if !strings.Contains(r.out, "could not remove DuckDB's spatial extension v1.0.0, which this image's DBTrail does not use (the words are above)\n") {
		t.Errorf("the failed removal is not said:\n%s", r.out)
	}
	if !strings.HasSuffix(r.lastLine(t), " added, from https://extensions.duckdb.org, checked against its SHA-256.") {
		t.Error("the run did not go on")
	}
	// Then the download fails: that old build is not one this image's
	// DuckDB loads, so nothing is said to be left for it to load.
	r = runSpatial(t, sha(raw), spatialEnv{wgetExit: "4", failCmd: "rm", failArg: "v1.0.0", prep: func(vol string) {
		p := extPath(vol, "v1.0.0", "linux_amd64")
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, []byte("old"), 0o644))
	}})
	if got := r.lastLine(t); !strings.HasSuffix(got, " "+spatialRuns+" "+spatialAgain) {
		t.Errorf("last line: %s", got)
	}
}

// Builds for other DuckDB versions go, but only once the version is known:
// a run that could not read it may be looking at a program that needs one
// of them.
func TestComposeSpatial_prunesOnlyWhenTheVersionIsKnown(t *testing.T) {
	raw, gz := fakeExtension(t)
	old := func(vol string) {
		p := extPath(vol, "v1.0.0", "linux_amd64")
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, []byte("old"), 0o644))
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
		mustDo(t, os.Symlink("/etc", filepath.Join(vol, "a-link")))
		mustDo(t, os.WriteFile(filepath.Join(vol, ".spatial.duckdb_extension.abc123"), []byte("cut short"), 0o600))
		// A file where the version's folder goes, under a folder others can write.
		mustDo(t, os.Mkdir(filepath.Join(vol, "wide"), 0o777))
		mustDo(t, os.Chmod(filepath.Join(vol, "wide"), 0o777))
		mustDo(t, os.WriteFile(filepath.Join(vol, "wide", "loose"), []byte("x"), 0o666))
		mustDo(t, os.Chmod(filepath.Join(vol, "wide", "loose"), 0o666))
		mustDo(t, os.WriteFile(filepath.Join(vol, "one"), []byte("two names"), 0o644))
		mustDo(t, os.Link(filepath.Join(vol, "one"), filepath.Join(vol, "two")))
		mustDo(t, os.WriteFile(filepath.Join(vol, fakeEngine), []byte("a file where a folder goes"), 0o644))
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
		mustDo(t, os.MkdirAll(filepath.Join(extPath(vol, fakeEngine, "linux_amd64"), "inside"), 0o755))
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
	return scriptFingerprints(t, spatialScript(t), "the "+spatialService+" service")
}

func scriptFingerprints(t *testing.T, script, where string) map[string]string {
	t.Helper()
	var lines []string
	for _, l := range strings.Split(script, "\n") {
		if strings.HasPrefix(strings.TrimSpace(l), "SPATIAL_SHA_") {
			lines = append(lines, strings.TrimSpace(l))
		}
	}
	text := strings.Join(lines, "\n")
	out := map[string]string{}
	for _, l := range lines {
		if !fingerprintRE.MatchString(l) {
			t.Errorf("%s has %q, which is not SPATIAL_SHA_v<major>_<minor>_<patch>_linux_<amd64|arm64>=<sha256>", where, l)
		}
	}
	for _, m := range fingerprintRE.FindAllStringSubmatch(text, -1) {
		out[m[1]+"."+m[2]+"."+m[3]+" "+m[4]] = m[5]
	}
	if len(out) == 0 {
		t.Fatalf("%s has no SPATIAL_SHA_ lines", where)
	}
	return out
}

// The compose file, the Helm chart (#3714) and install-server.sh download the
// same files: their SHA-256 lines are the same, every one, so the check of
// install-server.sh's lines against DuckDB's files (spatial_fingerprints) and
// against the newest release's DuckDB holds for the other two.
func TestComposeSpatial_fingerprintsAreInstallServers(t *testing.T) {
	want := fingerprints(t)
	for where, got := range map[string]map[string]string{
		"docker-compose.yml": composeFingerprints(t),
		chartSpatialFile:     scriptFingerprints(t, chartSpatialScript(t), chartSpatialFile),
	} {
		for k, v := range want {
			if got[k] != v {
				t.Errorf("DuckDB %s: install-server.sh has %s, %s has %q", k, v, where, got[k])
			}
		}
		for k, v := range got {
			if _, ok := want[k]; !ok {
				t.Errorf("DuckDB %s: %s has %s, install-server.sh has none", k, where, v)
			}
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

// All three read the same DuckDB version out of the same program.
func TestComposeSpatial_duckdbOfIsInstallServers(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	if err != nil {
		t.Fatal(err)
	}
	const bindings = `"github.com/duckdb/duckdb-go-bindings${tab}v0\.[0-9]*\.[0-9]*"`
	server := shellFuncIn(t, string(b), "duckdb_of", "install-server.sh")
	if !strings.Contains(string(b), bindings) {
		t.Errorf("install-server.sh does not look for %s", bindings)
	}
	for where, script := range map[string]string{"docker-compose.yml": spatialScript(t), chartSpatialFile: chartSpatialScript(t)} {
		if got := shellFuncIn(t, "\n"+script, "duckdb_of", where); got != server {
			t.Errorf("duckdb_of differs:\ninstall-server.sh:\n%s\n%s:\n%s", server, where, got)
		}
		if !strings.Contains(script, bindings) {
			t.Errorf("%s does not look for %s, as install-server.sh does", where, bindings)
		}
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
	for _, name := range []string{"bintrail", "router", "pg-router"} {
		if svc.Image == "" || svc.Image != doc.Services[name].Image {
			t.Errorf("%s runs %q and %s %q: the DuckDB version is read from the program it runs with", spatialService, svc.Image, name, doc.Services[name].Image)
		}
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
		mustDo(t, os.MkdirAll(filepath.Join(vol, "v1.0.0"), 0o755))
	}}).out
	warned := spatialWarningLog(t)
	skipped := runSpatial(t, sha(raw), spatialEnv{skip: true}).out
	if n := strings.Count(strings.TrimRight(skipped, "\n"), "\n"); n != 1 {
		t.Fatalf("a skipped run printed %d lines, want its run line and its last line:\n%s", n+1, skipped)
	}
	ended := "false 0 2026-12-19T15:04:05.123456789Z"
	addedLine := "    DuckDB's spatial extension: DuckDB v9.9.9's build for linux_amd64 added, from https://extensions.duckdb.org, checked against its SHA-256."
	warnedLine := "!  DuckDB's spatial extension: could not download https://extensions.duckdb.org/v9.9.9/linux_amd64/spatial.duckdb_extension.gz (wget's words are in: docker compose logs duckdb-spatial; no network from the container, a proxy in the way, or a connection cut short), so DuckDB's spatial extension was not added. DBTrail runs without it. To try again: docker compose up duckdb-spatial"
	going := "    DuckDB's spatial extension is still downloading. To see how it ends: cd %DIR% && docker compose logs duckdb-spatial"
	for _, tc := range []struct {
		name string
		env  []string
		want string
	}{
		{"added", []string{"STUB_SPATIAL_STATE=" + ended, "STUB_SPATIAL_LOG=" + added}, addedLine},
		{"warned", []string{"STUB_SPATIAL_STATE=" + ended, "STUB_SPATIAL_LOG=" + warned}, warnedLine},
		// `up -d` starts the same container again: its log holds every
		// run, and only the lines after the last run line are read.
		{"two runs, the last one added it", []string{"STUB_SPATIAL_STATE=" + ended, "STUB_SPATIAL_LOG=" + warned + added}, addedLine},
		{"two runs, the last one warned", []string{"STUB_SPATIAL_STATE=" + ended, "STUB_SPATIAL_LOG=" + added + warned}, warnedLine},
		{"a run whose only line is its last", []string{"STUB_SPATIAL_STATE=" + ended, "STUB_SPATIAL_LOG=" + warned + skipped},
			"    DuckDB's spatial extension: not added: DBTRAIL_SKIP_SPATIAL=1 is set."},
		{"the last one still going", []string{"STUB_SPATIAL_STATE=true 0 2026-12-19T15:04:05Z", "STUB_SPATIAL_LOG=" + warned}, going},
		{"made, never started", []string{"STUB_SPATIAL_STATE=false 0 0001-01-01T00:00:00Z", "STUB_SPATIAL_LOG="},
			"!  the download of DuckDB's spatial extension has not started. To start it: cd %DIR% && docker compose up duckdb-spatial"},
		{"ended without a word", []string{"STUB_SPATIAL_STATE=false 137 2026-12-19T15:04:05Z", "STUB_SPATIAL_LOG=" + added + "spatial extension run: 2026-12-19T15:04:05Z\nremoved DuckDB's spatial extension v1.0.0: this image's DBTrail links DuckDB v9.9.9"},
			"!  the download of DuckDB's spatial extension ended without saying how (exit 137). To see why: cd %DIR% && docker compose logs duckdb-spatial"},
		{"the log cannot be read", []string{"STUB_SPATIAL_STATE=" + ended, "STUB_LOGS_FAIL=1"},
			"!  could not read how the download of DuckDB's spatial extension went (Docker said: configured logging driver does not support reading). To see it: cd %DIR% && docker compose logs duckdb-spatial"},
		{"ps -a refused", []string{"STUB_PS_NO_ALL=1", "STUB_SPATIAL_STATE=" + ended, "STUB_SPATIAL_LOG=" + added}, addedLine},
		{"no container", []string{"STUB_SPATIAL_CID=", "STUB_SPATIAL_LOG=" + added},
			"!  could not tell how the download of DuckDB's spatial extension went. To see it: cd %DIR% && docker compose logs duckdb-spatial"},
		{"docker inspect fails", []string{"STUB_SPATIAL_STATE=", "STUB_SPATIAL_LOG=" + added},
			"!  could not tell how the download of DuckDB's spatial extension went. To see it: cd %DIR% && docker compose logs duckdb-spatial"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := install(t, tc.env...)
			if r.failed || !isUp(r.out) {
				t.Fatalf("the install did not finish:\n%s", r.out)
			}
			want := strings.ReplaceAll(tc.want, "%DIR%", r.dir)
			if !strings.Contains(r.out, want+"\n") {
				t.Errorf("want %q in:\n%s", want, r.out)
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
}

// An installation for PostgreSQL servers does not download DuckDB's spatial
// extension and says nothing of it: .env gets DBTRAIL_SKIP_SPATIAL=1, which
// a later `docker compose up` reads too.
func TestInstaller_postgresSkipsTheSpatialDownload(t *testing.T) {
	kept := "    DBTRAIL_SKIP_SPATIAL is \"0\" in .env, so DuckDB's spatial extension is downloaded each time the stack starts; 1 there stops that\n"
	for _, tc := range []struct {
		name, envFile, want, say string
		env                      []string
	}{
		{name: "fresh", want: "DBTRAIL_SKIP_SPATIAL=1\n"},
		{name: "0 in this shell", env: []string{"DBTRAIL_SKIP_SPATIAL=0"}, want: "DBTRAIL_SKIP_SPATIAL=1\n"},
		{name: "a value that is not 1 or 0", env: []string{"DBTRAIL_SKIP_SPATIAL=yes"}, want: "DBTRAIL_SKIP_SPATIAL=1\n"},
		{name: "1 already in .env", envFile: "DBTRAIL_SKIP_SPATIAL=1\n", env: []string{"DBTRAIL_SKIP_SPATIAL=0"}, want: "DBTRAIL_SKIP_SPATIAL=1\n"},
		// The person's own value is kept, and said, since with it the
		// extension is downloaded.
		{name: "0 already in .env", envFile: "export DBTRAIL_SKIP_SPATIAL='0'\n", want: "export DBTRAIL_SKIP_SPATIAL='0'\n", say: kept},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var prep func(string)
			if tc.envFile != "" {
				prep = func(dir string) { mustDo(t, os.WriteFile(filepath.Join(dir, ".env"), []byte(tc.envFile), 0o600)) }
			}
			env := append([]string{"STUB_SPATIAL_LOG=spatial extension: warning: x"}, tc.env...)
			r := installScript(t, "install-postgres.sh", prep, env...)
			if r.failed || !isUp(r.out) {
				t.Fatalf("the install did not finish:\n%s", r.out)
			}
			if tc.say != "" && !strings.Contains(r.out, tc.say) {
				t.Errorf("want %q in:\n%s", tc.say, r.out)
			}
			// The test's own folder name has the word; what the installer
			// says must not, but for the line about the person's own value.
			out := strings.ReplaceAll(r.out, r.dir, "")
			if tc.say != "" {
				out = strings.ReplaceAll(out, tc.say, "")
			}
			if strings.Contains(strings.ToLower(out), "spatial") {
				t.Errorf("the PostgreSQL path speaks of the spatial extension:\n%s", r.out)
			}
			for _, h := range sentenceHits(t, r.out, r.dir) {
				t.Errorf("banned in a sentence the PostgreSQL installer prints: %s", h)
			}
			b, err := os.ReadFile(filepath.Join(r.dir, ".env"))
			if err != nil {
				t.Fatal(err)
			}
			var lines []string
			for _, l := range strings.Split(string(b), "\n") {
				if strings.Contains(l, "DBTRAIL_SKIP_SPATIAL") {
					lines = append(lines, l+"\n")
				}
			}
			if strings.Join(lines, "") != tc.want {
				t.Errorf(".env has %q, want %q:\n%s", lines, tc.want, b)
			}
			// Compose reads .env's value, not this shell's.
			if len(tc.env) > 0 && !strings.Contains(r.calls, "the up sees DBTRAIL_SKIP_SPATIAL=unset\n") {
				t.Errorf("compose was run with this shell's DBTRAIL_SKIP_SPATIAL:\n%s", r.calls)
			}
		})
	}
}

// A .env whose last line has no line break gets one before the new line.
func TestInstaller_skipSpatialAfterALastLineWithNoBreak(t *testing.T) {
	before := "SCHEMAS=shop\nBINTRAIL_TAG=0.130.0\nINDEX_BUFFER_POOL=1G"
	r := installWith(t, func(dir string) {
		mustDo(t, os.WriteFile(filepath.Join(dir, ".env"), []byte(before), 0o600))
	}, "DBTRAIL_SKIP_SPATIAL=1")
	if r.failed || !isUp(r.out) {
		t.Fatalf("the install did not finish:\n%s", r.out)
	}
	b, err := os.ReadFile(filepath.Join(r.dir, ".env"))
	if err != nil {
		t.Fatal(err)
	}
	if want := before + "\nDBTRAIL_SKIP_SPATIAL=1\n"; string(b) != want {
		t.Errorf(".env is\n%q\nwant\n%q", b, want)
	}
}

// For MySQL servers, DBTRAIL_SKIP_SPATIAL set in the shell is saved to .env,
// so the duckdb-spatial service reads it on every later start too; one
// already in .env is left as it is; anything but 1 or 0 stops the install.
func TestInstaller_skipSpatialGoesToEnv(t *testing.T) {
	for _, tc := range []struct {
		name, envFile, want, say string
		env                      []string
	}{
		{name: "unset", want: ""},
		{name: "1", env: []string{"DBTRAIL_SKIP_SPATIAL=1"}, want: "DBTRAIL_SKIP_SPATIAL=1\n", say: "    DBTRAIL_SKIP_SPATIAL=1 written to .env\n"},
		{name: "0", env: []string{"DBTRAIL_SKIP_SPATIAL=0"}, want: "DBTRAIL_SKIP_SPATIAL=0\n", say: "    DBTRAIL_SKIP_SPATIAL=0 written to .env\n"},
		{name: "already in .env", envFile: "export DBTRAIL_SKIP_SPATIAL=0", env: []string{"DBTRAIL_SKIP_SPATIAL=1"}, want: "export DBTRAIL_SKIP_SPATIAL=0\n",
			say: "    DBTRAIL_SKIP_SPATIAL is already in .env, so it was left as you set it; the value in this shell lasts for this run only\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var prep func(string)
			if tc.envFile != "" {
				prep = func(dir string) { mustDo(t, os.WriteFile(filepath.Join(dir, ".env"), []byte(tc.envFile), 0o600)) }
			}
			r := installWith(t, prep, tc.env...)
			if r.failed || !isUp(r.out) {
				t.Fatalf("the install did not finish:\n%s", r.out)
			}
			b, _ := os.ReadFile(filepath.Join(r.dir, ".env"))
			var lines []string
			for _, l := range strings.Split(string(b), "\n") {
				if strings.Contains(l, "DBTRAIL_SKIP_SPATIAL") {
					lines = append(lines, l+"\n")
				}
			}
			if strings.Join(lines, "") != tc.want {
				t.Errorf(".env has %q, want %q:\n%s", lines, tc.want, b)
			}
			if tc.say != "" && !strings.Contains(r.out, tc.say) {
				t.Errorf("want %q in:\n%s", tc.say, r.out)
			}
			for _, h := range sentenceHits(t, r.out, r.dir) {
				t.Errorf("banned in a sentence the installer prints: %s", h)
			}
		})
	}
	r := install(t, "DBTRAIL_SKIP_SPATIAL=yes")
	if !r.failed || !strings.Contains(r.out, `ERROR: DBTRAIL_SKIP_SPATIAL is "yes"; it takes 1 (do not download DuckDB's spatial extension) or 0. Nothing was installed.`) {
		t.Errorf("a value that is not 1 or 0 did not stop the install:\n%s", r.out)
	}
	if strings.Contains(r.calls, "compose") {
		t.Errorf("Docker was asked to do something:\n%s", r.calls)
	}
}

// A compose file from before the service has none: nothing is said and
// nothing is written.
func TestInstaller_noSpatialLineWithoutTheService(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "docker-compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(b)
	i, j := strings.Index(text, "  # ── DuckDB's spatial extension (one-shot)"), strings.Index(text, "  # ── Index MySQL 8.4")
	if i < 0 || j < i {
		t.Fatal("the duckdb-spatial block is not where this test cuts it out")
	}
	old := filepath.Join(t.TempDir(), "docker-compose.yml")
	mustDo(t, os.WriteFile(old, []byte(text[:i]+text[j:]), 0o644))
	r := install(t, "COMPOSE_SRC="+old, "DBTRAIL_SKIP_SPATIAL=1", "STUB_SPATIAL_LOG=spatial extension: warning: x")
	if strings.Contains(strings.ToLower(strings.ReplaceAll(r.out, r.dir, "")), "spatial") || strings.Contains(r.calls, "duckdb-spatial") {
		t.Errorf("a stack without the service is told about it:\n%s\n%s", r.out, r.calls)
	}
	if b, _ := os.ReadFile(filepath.Join(r.dir, ".env")); strings.Contains(string(b), "SPATIAL") {
		t.Errorf(".env got a line for a service it does not have:\n%s", b)
	}
}
