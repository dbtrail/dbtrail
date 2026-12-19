package installer

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

// #3683: install-server.sh, for MySQL and MariaDB servers, downloads DuckDB's
// spatial extension from DuckDB's own repository for the DuckDB version each
// installed DBTrail program links (read from the program, with no network),
// checks it against the SHA-256 it has for that version and platform, and
// puts it in /var/lib/dbtrail-duckdb in DuckDB's layout. DBTrail's programs
// look there when the folder exists (internal/duckdbext.SystemDir), so
// bintrail doctor and status find it with nothing to configure. Nothing
// about it ever stops the installation.

const (
	spatialBase  = "/var/lib/dbtrail-duckdb"
	spatialLater = "DBTrail runs without it. To add it later, run this installer again; nothing needs to be undone first."
	// spatialSummary is the line at the end of an installation whose spatial
	// step warned.
	spatialSummary = `DuckDB's spatial extension: the step "Adding DuckDB's spatial extension" above printed warnings; see them above, or in /var/log/dbtrail-install.log below the last line == spatial extension ==.`
	spatialFile    = "On a machine without internet: download https://extensions.duckdb.org/v1.5.6/linux_amd64/spatial.duckdb_extension.gz elsewhere, copy it here, and run the installer with DBTRAIL_SPATIAL_FILE=<that file> after sudo."
)

var bindingsRE = regexp.MustCompile(`(?m)^\s*github\.com/duckdb/duckdb-go-bindings (v0\.(\d+)\.\d+)`)

// goModBindings is go.mod's duckdb-go-bindings version, v0.10506.0: the
// version the stand-in programs carry unless a test says otherwise.
func goModBindings(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	m := bindingsRE.FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("go.mod requires no github.com/duckdb/duckdb-go-bindings")
	}
	return m[1]
}

// engineOf is the DuckDB version a duckdb-go-bindings version stands for:
// v0.10506.0 is v1.5.6.
func engineOf(t *testing.T, bindings string) string {
	t.Helper()
	parts := strings.Split(bindings, ".")
	if len(parts) != 3 {
		t.Fatalf("%q is not a duckdb-go-bindings version", bindings)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		t.Fatalf("%q is not a duckdb-go-bindings version", bindings)
	}
	return fmt.Sprintf("v%d.%d.%d", minor/10000, minor/100%100, minor%100)
}

// goModEngine is the DuckDB version go.mod's programs link.
func goModEngine(t *testing.T) string { return engineOf(t, goModBindings(t)) }

// otherBindings is a duckdb-go-bindings version past go.mod's, so a DuckDB
// version install-server.sh has no SHA-256 for.
func otherBindings(t *testing.T) string {
	m := bindingsRE.FindStringSubmatch("github.com/duckdb/duckdb-go-bindings " + goModBindings(t))
	minor, _ := strconv.Atoi(m[2])
	return fmt.Sprintf("v0.%d.0", minor+100)
}

// fingerprints are install-server.sh's SPATIAL_SHA_<version>_<platform>
// lines: "v1.5.6 linux_amd64" → SHA-256.
var fingerprintRE = regexp.MustCompile(`(?m)^SPATIAL_SHA_(v\d+)_(\d+)_(\d+)_(linux_(?:amd64|arm64))=(\S*)$`)

func fingerprints(t *testing.T) map[string]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	if err != nil {
		t.Fatal(err)
	}
	// A line that starts like one and is not one (linux_amd46, v1_5,
	// an extra word) would be skipped by the pattern below, and its build
	// quietly never checked.
	for _, l := range regexp.MustCompile(`(?m)^\s*SPATIAL_SHA_.*$`).FindAllString(string(b), -1) {
		if !fingerprintRE.MatchString(l) {
			t.Errorf("install-server.sh has %q, which is not SPATIAL_SHA_v<major>_<minor>_<patch>_linux_<amd64|arm64>=<sha256>", l)
		}
	}
	out := map[string]string{}
	for _, m := range fingerprintRE.FindAllStringSubmatch(string(b), -1) {
		out[m[1]+"."+m[2]+"."+m[3]+" "+m[4]] = m[5]
	}
	if len(out) == 0 {
		t.Fatal("install-server.sh has no SPATIAL_SHA_ lines")
	}
	return out
}

func fingerprint(t *testing.T, version, plat string) string {
	t.Helper()
	s, ok := fingerprints(t)[version+" "+plat]
	if !ok {
		t.Fatalf("install-server.sh has no SHA-256 for DuckDB %s on %s", version, plat)
	}
	return s
}

func spatialPath(t *testing.T, plat string) string {
	return spatialBase + "/" + goModEngine(t) + "/" + plat + "/spatial.duckdb_extension"
}

func spatialURL(t *testing.T, plat string) string {
	return "curl https://extensions.duckdb.org/" + goModEngine(t) + "/" + plat + "/spatial.duckdb_extension.gz"
}

// spatialFixture is a stand-in extension: filler, then the real last 512
// bytes of the official build for plat, so duckdbext reads a real footer.
func spatialFixture(t *testing.T, plat string) []byte {
	t.Helper()
	footer, err := os.ReadFile(filepath.Join("..", "..", "internal", "duckdbext", "testdata", "spatial-"+goModEngine(t)+"-"+plat+".footer"))
	if err != nil {
		t.Fatalf("no footer of the official build for go.mod's DuckDB: %v", err)
	}
	return append(bytes.Repeat([]byte("a stand-in for DuckDB's spatial extension\n"), 100), footer...)
}

func gzipped(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func sha(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// spatialStubEnv writes the stand-in downloads into dir (spatial-<plat>.gz)
// and makes the sha256sum stand-in read each one's own sum as the one
// install-server.sh has for go.mod's DuckDB.
func spatialStubEnv(t *testing.T, dir string) []string {
	t.Helper()
	var env []string
	for _, a := range []string{"amd64", "arm64"} {
		raw := spatialFixture(t, "linux_"+a)
		if err := os.WriteFile(filepath.Join(dir, "spatial-linux_"+a+".gz"), gzipped(t, raw), 0o644); err != nil {
			t.Fatal(err)
		}
		env = append(env, "STUB_SPATIAL_REAL_"+a+"="+sha(raw), "STUB_SPATIAL_PIN_"+a+"="+fingerprint(t, goModEngine(t), "linux_"+a))
	}
	return env
}

// probeAt is what bintrail doctor and status say about the spatial file
// after the run: the shared folder under the stand-in root, no override,
// and the real probe.
func probeAt(t *testing.T, r serverRun, plat string) duckdbext.Result {
	t.Helper()
	prev := duckdbext.SetSystemDir(filepath.Join(r.root, spatialBase))
	t.Cleanup(func() { duckdbext.SetSystemDir(prev) })
	t.Setenv(duckdbext.DirEnv, "")
	os.Unsetenv(duckdbext.DirEnv)
	t.Setenv("HOME", t.TempDir())
	return duckdbext.Probe("spatial", duckdbext.Options{Engine: duckdbext.Engine{Version: goModEngine(t), Platform: plat}})
}

func mustFind(t *testing.T, r serverRun, plat string) {
	t.Helper()
	p := probeAt(t, r, plat)
	if p.State != duckdbext.StateFound || p.From != "the shared folder "+filepath.Join(r.root, spatialBase) {
		t.Fatalf("doctor would say %s: %s", p.State, p.Summary())
	}
}

func countLines(calls, line string) int {
	n := 0
	for _, l := range strings.Split(calls, "\n") {
		if l == line {
			n++
		}
	}
	return n
}

// leftovers are the temporary files the step leaves behind.
func leftovers(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	filepath.Walk(filepath.Join(root, spatialBase), func(p string, info os.FileInfo, err error) error {
		if err == nil && strings.HasPrefix(info.Name(), ".spatial") {
			out = append(out, p)
		}
		return nil
	})
	return out
}

// noBanned checks the step's own lines against the word list the other
// installers' output is held to.
func noBanned(t *testing.T, r serverRun) {
	t.Helper()
	_, step, ok := strings.Cut(r.out, "==> Adding DuckDB's spatial extension")
	if !ok {
		t.Fatalf("no spatial step in:\n%s", r.out)
	}
	if i := strings.Index(step, "==>"); i >= 0 {
		step = step[:i]
	}
	t.Logf("the step, as printed:\n==> Adding DuckDB's spatial extension%s", step)
	for _, h := range sentenceHits(t, step, r.root) {
		t.Errorf("banned in a sentence the installer prints: %s", h)
	}
}

func modeOf(t *testing.T, p string) os.FileMode {
	t.Helper()
	fi, err := os.Lstat(p)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

func TestServerSpatial_aFreshInstallPutsItWhereDoctorLooks(t *testing.T) {
	for _, umask := range []string{"022", "077"} {
		t.Run("umask "+umask, func(t *testing.T) {
			r := mustInstall(t, newServerRoot(t), "UMASK="+umask)
			path := spatialPath(t, "linux_amd64")
			if got := r.file(t, path); got != string(spatialFixture(t, "linux_amd64")) {
				t.Fatalf("%s is not the unpacked download", path)
			}
			if m := r.mode(t, path); m != 0o644 {
				t.Errorf("%s is %o, want 644", path, m)
			}
			for d := filepath.Dir(path); d != "/var/lib"; d = filepath.Dir(d) {
				if m := r.mode(t, d); m != 0o755 {
					t.Errorf("%s is %o, want 755", d, m)
				}
			}
			mustFind(t, r, "linux_amd64")
			t.Logf("doctor and status would say: %s", probeAt(t, r, "linux_amd64").Summary())
			// One download, for the one DuckDB both programs link, and
			// nothing else asked of the network for it.
			if n := countLines(r.calls, spatialURL(t, "linux_amd64")); n != 1 {
				t.Errorf("downloaded %d times, want 1", n)
			}
			if strings.Contains(r.calls, "raw.githubusercontent.com") {
				t.Errorf("asked raw.githubusercontent.com:\n%s", r.calls)
			}
			if r.exists("etc/dbtrail/dbtrail.cnf") {
				t.Errorf("wrote an option file")
			}
			for _, s := range []string{
				"==> Adding DuckDB's spatial extension",
				"DuckDB's spatial extension " + goModEngine(t) + ", in " + filepath.Dir(path),
				"from https://extensions.duckdb.org, checked against the SHA-256 this installer has for it",
			} {
				if !strings.Contains(r.out, s) {
					t.Errorf("the output does not say %q:\n%s", s, r.out)
				}
			}
			if strings.Contains(r.out, "!  ") {
				t.Errorf("a clean install printed a warning:\n%s", r.out)
			}
			if !strings.Contains(r.file(t, "var/log/dbtrail-install.log"), "\n== spatial extension ==\n") {
				t.Errorf("the install log has no line where the step starts")
			}
			if strings.Contains(r.out, "not downloaded again") {
				t.Errorf("handled the one DuckDB both programs link twice:\n%s", r.out)
			}
			if l := leftovers(t, r.root); len(l) > 0 {
				t.Errorf("left behind: %v", l)
			}
			noBanned(t, r)
		})
	}
}

// The download's limits, as curl is actually called: no bigger than any
// build could be, and a network that stalls costs a minute, not an hour.
func TestServerSpatial_theDownloadsLimits(t *testing.T) {
	r := mustInstall(t, newServerRoot(t))
	url := strings.TrimPrefix(spatialURL(t, "linux_amd64"), "curl ")
	var line string
	for _, l := range strings.Split(r.calls, "\n") {
		if strings.HasPrefix(l, "curlflags ") && strings.Contains(l, url) {
			line = l
		}
	}
	if line == "" {
		t.Fatalf("curl was not called for %s:\n%s", url, r.calls)
	}
	for _, f := range []string{"--max-filesize 268435456", "--speed-limit 1024", "--speed-time 60", "--connect-timeout 20", "--proto =https"} {
		if !strings.Contains(" "+line+" ", " "+f+" ") {
			t.Errorf("curl for the extension is not called with %s: %s", f, line)
		}
	}
}

func TestServerSpatial_arm64(t *testing.T) {
	root := newServerRoot(t)
	putFile(t, filepath.Join(root, "etc/os-release"), "ID=ubuntu\nVERSION_ID=\"24.04\"\nVERSION_CODENAME=noble\nPRETTY_NAME=\"Ubuntu 24.04.1 LTS\"\n")
	r := mustInstall(t, root, "STUB_ARCH=aarch64", "STUB_SHA_HS="+pinned(t, "HS_SHA_ARM64"), "STUB_SHA_MYD="+pinned(t, "MYD_SHA_noble_arm64"))
	if got := r.file(t, spatialPath(t, "linux_arm64")); got != string(spatialFixture(t, "linux_arm64")) {
		t.Fatalf("not the arm64 build")
	}
	if r.exists(spatialPath(t, "linux_amd64")) || countLines(r.calls, spatialURL(t, "linux_amd64")) != 0 {
		t.Errorf("the amd64 build was downloaded on arm64")
	}
	mustFind(t, r, "linux_arm64")
}

// The two programs may link different DuckDB versions: each one counts.
func TestServerSpatial_eachProgramCounts(t *testing.T) {
	other := otherBindings(t)
	// bintrail on another DuckDB, one with no SHA-256 here: named, and the
	// services' build is still added.
	r := mustInstall(t, newServerRoot(t), "STUB_BINDINGS_CLI="+other)
	says := "/usr/bin/bintrail links DuckDB " + engineOf(t, other) + ", and this installer has no SHA-256 of DuckDB's spatial extension for that version, so it was not added for it."
	if !strings.Contains(r.out, says) {
		t.Errorf("does not say %q:\n%s", says, r.out)
	}
	if strings.Contains(r.out, "raw.githubusercontent.com") {
		t.Errorf("sends the operator to this release's installer for a program it did not install:\n%s", r.out)
	}
	// The services' build is there, so nothing says DBTrail runs without it.
	if strings.Contains(r.out, "DBTrail runs without it") {
		t.Errorf("says DBTrail runs without the extension, which the services have:\n%s", r.out)
	}
	mustFind(t, r, "linux_amd64")

	// The services' program on a DuckDB with no SHA-256 here.
	r = mustInstall(t, newServerRoot(t), "STUB_BINDINGS="+other, "STUB_BINDINGS_CLI="+goModBindings(t))
	says = "DBTrail 0.130.0 links DuckDB " + engineOf(t, other) + ", and this installer has no SHA-256 of DuckDB's spatial extension for that version, so it was not added. An installer that knows DuckDB " + engineOf(t, other) + " is needed; the one published with v0.130.0 is https://raw.githubusercontent.com/dbtrail/dbtrail/v0.130.0/install-server.sh (an installer published before this step existed does not add the extension at all)."
	if !strings.Contains(r.out, says) {
		t.Errorf("does not say %q:\n%s", says, r.out)
	}
	if strings.Contains(r.out, spatialLater) {
		t.Errorf("says to run it again, which does not help:\n%s", r.out)
	}
	// bintrail is still on go.mod's DuckDB, so its build is added.
	mustFind(t, r, "linux_amd64")
	if strings.Contains(r.calls, "extensions.duckdb.org/"+engineOf(t, other)) {
		t.Errorf("downloaded a build it has no SHA-256 for")
	}

	// No bintrail at all (apt refused it): only the services' program.
	r = mustInstall(t, newServerRoot(t), "STUB_BINTRAIL_NEWER=1")
	if r.exists("usr/bin/bintrail") {
		t.Fatal("the stand-in installed bintrail anyway")
	}
	mustFind(t, r, "linux_amd64")
	if strings.Contains(r.out, "could not tell which DuckDB") {
		t.Errorf("a missing bintrail read as an unreadable one:\n%s", r.out)
	}
}

// A re-run with the build in place downloads nothing and gives everything
// in the folder its mode again; one with another file there replaces it.
func TestServerSpatial_reRun(t *testing.T) {
	root := newServerRoot(t)
	mustInstall(t, root)
	file := filepath.Join(root, spatialPath(t, "linux_amd64"))
	os.Chmod(file, 0o600)
	os.Chmod(filepath.Dir(file), 0o700)
	putFile(t, filepath.Join(root, spatialBase, "README"), "the operator's note")
	os.Chmod(filepath.Join(root, spatialBase, "README"), 0o600)
	again := mustInstall(t, root)
	if n := countLines(again.calls, spatialURL(t, "linux_amd64")); n != 0 {
		t.Errorf("a re-run downloaded it again (%d times)", n)
	}
	if !strings.Contains(again.out, "is already in "+filepath.Dir(spatialPath(t, "linux_amd64"))+", the build this installer has the SHA-256 of; not downloaded again") {
		t.Errorf("the re-run does not say it kept the file:\n%s", again.out)
	}
	if m := modeOf(t, file); m != 0o644 {
		t.Errorf("the kept file is %o, want 644 again", m)
	}
	if m := modeOf(t, filepath.Dir(file)); m != 0o755 {
		t.Errorf("its folder is %o, want 755 again", m)
	}
	if m := modeOf(t, filepath.Join(root, spatialBase, "README")); m != 0o644 {
		t.Errorf("another file in the folder is %o, want 644", m)
	}

	putFile(t, file, "half a file")
	fixed := mustInstall(t, root)
	if n := countLines(fixed.calls, spatialURL(t, "linux_amd64")); n != 1 {
		t.Errorf("a wrong file in place was not downloaded again (%d downloads)", n)
	}
	if fixed.file(t, spatialPath(t, "linux_amd64")) != string(spatialFixture(t, "linux_amd64")) {
		t.Errorf("the wrong file was not replaced")
	}
	if !strings.Contains(fixed.out, "in place of what was there, which was not that build") {
		t.Errorf("does not say it replaced a file:\n%s", fixed.out)
	}

	// A folder where the file goes: the folder is the installer's.
	os.Remove(file)
	putFile(t, filepath.Join(file, "x"), "x")
	r := mustInstall(t, root)
	if r.file(t, spatialPath(t, "linux_amd64")) != string(spatialFixture(t, "linux_amd64")) {
		t.Errorf("the folder in the way was not replaced:\n%s", r.out)
	}
}

// What a run that was killed left behind (an unpacked file is 73 to 81 MB)
// goes at the next run.
func TestServerSpatial_leftoversOfAnInterruptedRun(t *testing.T) {
	root := newServerRoot(t)
	stale := filepath.Join(root, filepath.Dir(spatialPath(t, "linux_amd64")), ".spatial.duckdb_extension.Ab12Cd")
	putFile(t, stale, "half of an unpacked file")
	r := mustInstall(t, root)
	if _, err := os.Stat(stale); err == nil {
		t.Errorf("%s is still there", stale)
	}
	mustFind(t, r, "linux_amd64")
}

// Builds for DuckDB versions no installed program links are removed, and
// said; anything not named like a DuckDB version stays. With a program
// whose version could not be read, nothing is removed.
func TestServerSpatial_unusedBuildsAreRemoved(t *testing.T) {
	root := newServerRoot(t)
	old := filepath.Join(root, spatialBase, "v1.4.9", "linux_amd64", "spatial.duckdb_extension")
	putFile(t, old, "old build")
	notes := filepath.Join(root, spatialBase, "notes.txt")
	putFile(t, notes, "not a version")
	r := mustInstall(t, root, "STUB_BINDINGS_CLI=")
	if _, err := os.Stat(old); err != nil {
		t.Errorf("removed a build while one program's DuckDB was unknown")
	}
	if !strings.Contains(r.out, "could not tell which DuckDB /usr/bin/bintrail links (what was read is in") {
		t.Errorf("does not say bintrail's DuckDB is unknown:\n%s", r.out)
	}
	if strings.Contains(r.out, "DBTrail runs without it") {
		t.Errorf("says DBTrail runs without the extension, which the services have:\n%s", r.out)
	}
	r = mustInstall(t, root)
	if _, err := os.Stat(filepath.Dir(filepath.Dir(old))); err == nil {
		t.Errorf("the build for v1.4.9 is still there")
	}
	if !strings.Contains(r.out, "removed /var/lib/dbtrail-duckdb/v1.4.9: none of the programs DBTrail's packages put in /usr/bin links DuckDB v1.4.9") {
		t.Errorf("does not say it removed it:\n%s", r.out)
	}
	if _, err := os.Stat(notes); err != nil {
		t.Errorf("a file not named like a version was removed: %v", err)
	}
	if !r.exists(spatialPath(t, "linux_amd64")) {
		t.Errorf("the build in use is not there")
	}
}

// Every failure is a warning, the installation finishes, nothing is left
// half-written, and the warning says how to try again only when trying
// again can help.
func TestServerSpatial_failuresNeverStopTheInstall(t *testing.T) {
	url := "https://extensions.duckdb.org/" + goModEngine(t) + "/linux_amd64/spatial.duckdb_extension.gz"
	for _, c := range []struct {
		name  string
		env   []string
		says  string
		later bool // the warning ends with how to add it later
		tried int  // downloads
	}{
		{"no network", []string{"STUB_SPATIAL_ANSWER=offline"}, "could not download " + url + " (curl's words are in", true, 1},
		{"404", []string{"STUB_SPATIAL_ANSWER=404"}, "DuckDB's extension repository has no file at " + url + " (HTTP 404), so DuckDB's spatial extension was not added.", false, 1},
		{"502", []string{"STUB_SPATIAL_ANSWER=502"}, "answered HTTP 502", true, 1},
		{"cut short", []string{"STUB_SPATIAL_ANSWER=cut"}, "could not download " + url, true, 1},
		{"disk full", []string{"STUB_SPATIAL_ANSWER=full"}, "(is the disk full? df -h /var/tmp)", true, 1},
		{"larger than any build", []string{"STUB_SPATIAL_ANSWER=huge"}, "the file at " + url + " is larger than 256 MB, which is not DuckDB's spatial extension, so it was not added.", false, 1},
		{"a proxy's page", []string{"STUB_SPATIAL_ANSWER=html"}, "the answer from " + url + " is not a gzip file (a proxy's page, most likely), so DuckDB's spatial extension was not added.", true, 1},
		{"another build upstream", []string{"STUB_SPATIAL_PIN_amd64=" + strings.Repeat("0", 64)}, "the file at " + url + " is not the build of DuckDB's spatial extension this installer has the SHA-256 of (its SHA-256, unpacked, is " + strings.Repeat("0", 64) + "; that one is " + fingerprint(t, goModEngine(t), "linux_amd64") + "), so it was not added. DuckDB may have published a new build for " + goModEngine(t) + "; an installer that knows it is needed.", false, 1},
		{"a program with no DuckDB version", []string{"STUB_BINDINGS=", "STUB_BINDINGS_CLI="}, "could not tell which DuckDB DBTrail 0.130.0 links (what was read is in", false, 0},
		{"no program", []string{"STUB_NO_PROGRAM=1", "STUB_BINDINGS_CLI="}, "could not tell which DuckDB DBTrail 0.130.0 links (what was read is in", false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := mustInstall(t, newServerRoot(t), c.env...)
			if !strings.Contains(r.out, "!  ") || !strings.Contains(r.out, c.says) {
				t.Errorf("no warning saying %q:\n%s", c.says, r.out)
			}
			// The step's warnings scroll away before the end, which repeats
			// that there are some, after the step and before the next steps.
			_, after, _ := strings.Cut(r.out, "==> Adding DuckDB's spatial extension")
			if i, j := strings.Index(after, spatialSummary), strings.Index(after, "is up, as services of this machine"); i < 0 || j < 0 || i > j || strings.Count(r.out, spatialSummary) != 1 {
				t.Errorf("the end does not say once, before the next steps, that the step warned:\n%s", r.out)
			}
			if c.later && (!strings.Contains(r.out, spatialLater) || !strings.Contains(r.out, spatialFile)) {
				t.Errorf("the warning does not say how to add it later:\n%s", r.out)
			}
			if !c.later && (strings.Contains(r.out, spatialLater) || strings.Contains(r.out, "DBTRAIL_SPATIAL_FILE=")) {
				t.Errorf("says to try again for a failure that trying again does not fix:\n%s", r.out)
			}
			if n := countLines(r.calls, spatialURL(t, "linux_amd64")); n != c.tried {
				t.Errorf("%d downloads, want %d", n, c.tried)
			}
			if r.exists(spatialPath(t, "linux_amd64")) {
				t.Errorf("a file was left where doctor looks")
			}
			if l := leftovers(t, r.root); len(l) > 0 {
				t.Errorf("left behind: %v", l)
			}
			noBanned(t, r)
		})
	}
}

func TestServerSpatial_skip(t *testing.T) {
	r := mustInstall(t, newServerRoot(t), "DBTRAIL_SKIP_SPATIAL=1")
	if strings.Contains(r.calls, "extensions.duckdb.org") {
		t.Errorf("downloaded with DBTRAIL_SKIP_SPATIAL=1:\n%s", r.calls)
	}
	if !strings.Contains(r.out, "not added: DBTRAIL_SKIP_SPATIAL=1") {
		t.Errorf("does not say it skipped:\n%s", r.out)
	}
	if r.exists(spatialBase) {
		t.Errorf("made the folder with DBTRAIL_SKIP_SPATIAL=1")
	}
	for _, v := range []string{"0", ""} {
		r := mustInstall(t, newServerRoot(t), "DBTRAIL_SKIP_SPATIAL="+v)
		if !r.exists(spatialPath(t, "linux_amd64")) {
			t.Errorf("DBTRAIL_SKIP_SPATIAL=%q skipped it", v)
		}
	}
	for _, c := range []struct {
		env  []string
		says string
	}{
		{[]string{"DBTRAIL_SKIP_SPATIAL=yes"}, `DBTRAIL_SKIP_SPATIAL is "yes"; it takes 1 (do not download DuckDB's spatial extension) or 0. Nothing was installed.`},
		{[]string{"DBTRAIL_SKIP_SPATIAL= 1"}, `DBTRAIL_SKIP_SPATIAL is " 1"`},
		{[]string{"DBTRAIL_SKIP_SPATIAL=1", "DBTRAIL_SPATIAL_FILE=/tmp/x.gz"}, "DBTRAIL_SKIP_SPATIAL=1 and DBTRAIL_SPATIAL_FILE are both set; give one. Nothing was installed."},
	} {
		r := installServer(t, newServerRoot(t), c.env...)
		if !r.failed || !strings.Contains(r.out, c.says) {
			t.Errorf("%v: want a refusal saying %q:\n%s", c.env, c.says, r.out)
		}
		if strings.Contains(r.calls, "apt-get") {
			t.Errorf("%v: installed packages before refusing", c.env)
		}
	}
	// An installation for PostgreSQL servers never adds it; it names it only
	// to say a knob for it is ignored.
	pg := mustInstall(t, newServerRoot(t), "DBTRAIL_FOR=postgres")
	if strings.Contains(pg.calls, "extensions.duckdb.org") || strings.Contains(pg.out, "spatial") || strings.Contains(pg.out, "DuckDB") || pg.exists(spatialBase) {
		t.Errorf("the PostgreSQL installation touched the spatial extension:\n%s", pg.out)
	}
	for _, knob := range []string{"DBTRAIL_SPATIAL_FILE=/tmp/x.gz", "DBTRAIL_SKIP_SPATIAL=1"} {
		pg := mustInstall(t, newServerRoot(t), "DBTRAIL_FOR=postgres", knob)
		if !strings.Contains(pg.out, "DBTRAIL_SPATIAL_FILE and DBTRAIL_SKIP_SPATIAL are ignored: this installation does not add DuckDB's spatial extension") {
			t.Errorf("%s: the PostgreSQL installation does not say it ignores it:\n%s", knob, pg.out)
		}
		if strings.Contains(pg.out, "MySQL") || pg.exists(spatialBase) {
			t.Errorf("%s: names MySQL or added the extension:\n%s", knob, pg.out)
		}
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// DBTRAIL_SPATIAL_FILE: a copy already on the machine, the .gz or the
// unpacked file, under the same check, with no network at all (the
// stand-in curl answers every address it does not know with an error,
// raw.githubusercontent.com included, and DuckDB's here with no route).
func TestServerSpatial_aFileOfYourOwn(t *testing.T) {
	stub := t.TempDir()
	raw := spatialFixture(t, "linux_amd64")
	gzPath := filepath.Join(stub, "my copies", "spatial.duckdb_extension.gz")
	rawPath := filepath.Join(stub, "my copies", "SPATIAL.ext")
	putFile(t, gzPath, string(gzipped(t, raw)))
	putFile(t, rawPath, string(raw))
	for _, p := range []string{gzPath, rawPath} {
		r := mustInstall(t, newServerRoot(t), "DBTRAIL_SPATIAL_FILE="+p, "STUB_SPATIAL_ANSWER=offline")
		if strings.Contains(r.calls, "extensions.duckdb.org") || strings.Contains(r.calls, "raw.githubusercontent.com") {
			t.Errorf("%s: asked the network although a file was given:\n%s", p, r.calls)
		}
		if r.file(t, spatialPath(t, "linux_amd64")) != string(raw) {
			t.Errorf("%s: not installed:\n%s", p, r.out)
		}
		if !strings.Contains(r.out, "from "+p+", checked against the SHA-256 this installer has for it") {
			t.Errorf("%s: does not say where it came from:\n%s", p, r.out)
		}
		if _, err := os.Stat(p); err != nil {
			t.Errorf("the given file was removed: %v", err)
		}
		// Packed or not, the copy is capped one byte past 256 MB, so a huge
		// file is refused without filling the disk first.
		if countLines(r.calls, "head -c 268435457") != 1 {
			t.Errorf("%s: not copied with a cap of 256 MB + 1 byte:\n%s", p, r.calls)
		}
		mustFind(t, r, "linux_amd64")
	}
	bad := filepath.Join(stub, "bad.gz")
	putFile(t, bad, string(gzipped(t, []byte("not the extension"))))
	notGz := filepath.Join(stub, "half.gz")
	putFile(t, notGz, string(gzipped(t, raw)[:200]))
	// One byte more than the cap, packed and unpacked: refused without
	// keeping any of it.
	hugeGz := filepath.Join(stub, "huge.gz")
	f, err := os.Create(hugeGz)
	if err != nil {
		t.Fatal(err)
	}
	w := gzip.NewWriter(f)
	if _, err := io.CopyN(w, zeros{}, 256<<20+1); err != nil {
		t.Fatal(err)
	}
	w.Close()
	f.Close()
	hugeRaw := filepath.Join(stub, "huge.raw")
	f, _ = os.Create(hugeRaw)
	f.Truncate(256<<20 + 1)
	f.Close()
	for _, c := range []struct{ file, says string }{
		{filepath.Join(stub, "nowhere.gz"), "DBTRAIL_SPATIAL_FILE names " + filepath.Join(stub, "nowhere.gz") + ", which is not a file this installer can read"},
		{stub, "which is not a file this installer can read"},
		{bad, bad + " is not the build of DuckDB's spatial extension for DuckDB " + goModEngine(t) + " on linux_amd64 that this installer has the SHA-256 of (its SHA-256, unpacked, is " + sha([]byte("not the extension"))},
		{notGz, notGz + " is not a whole gzip file (cut short, or damaged"},
		{hugeGz, hugeGz + " unpacks to more than 256 MB, which is not DuckDB's spatial extension, so it was not added."},
		{hugeRaw, hugeRaw + " unpacks to more than 256 MB, which is not DuckDB's spatial extension, so it was not added."},
	} {
		r := mustInstall(t, newServerRoot(t), "DBTRAIL_SPATIAL_FILE="+c.file)
		if !strings.Contains(r.out, c.says) || !strings.Contains(r.out, spatialLater) {
			t.Errorf("%s: no warning saying %q:\n%s", c.file, c.says, r.out)
		}
		if r.exists(spatialPath(t, "linux_amd64")) || len(leftovers(t, r.root)) > 0 || strings.Contains(r.calls, "extensions.duckdb.org") {
			t.Errorf("%s: something was installed, left behind or downloaded", c.file)
		}
	}
	r := mustInstall(t, newServerRoot(t), "DBTRAIL_SPATIAL_FILE=")
	if countLines(r.calls, spatialURL(t, "linux_amd64")) != 1 {
		t.Errorf("an empty DBTRAIL_SPATIAL_FILE did not download")
	}
}

// The installer owns /var/lib/dbtrail-duckdb: it refuses it, changing
// nothing, when another account could have put something in it, and never
// touches /var/lib/dbtrail.
func TestServerSpatial_theFolder(t *testing.T) {
	const fresh = "  sudo rm -rf /var/lib/dbtrail-duckdb  then run it again."
	refused := func(t *testing.T, r serverRun, found string) {
		t.Helper()
		says := "this installer keeps /var/lib/dbtrail-duckdb for DuckDB's spatial extension and only root may change anything there, but it found " + found + ", so the extension was not added. To let the installer start the folder over:" + fresh
		if !strings.Contains(r.out, says) {
			t.Errorf("no refusal saying %q:\n%s", says, r.out)
		}
		if strings.Contains(r.out, spatialLater) || countLines(r.calls, spatialURL(t, "linux_amd64")) != 0 {
			t.Errorf("downloaded, or says a re-run helps:\n%s", r.out)
		}
		// The shell's own words about a list that was never made.
		for _, raw := range []string{"cannot open", "No such file"} {
			if strings.Contains(r.out, raw) {
				t.Errorf("the output has %q:\n%s", raw, r.out)
			}
		}
		noBanned(t, r)
	}
	t.Run("another account's", func(t *testing.T) {
		root := newServerRoot(t)
		os.MkdirAll(filepath.Join(root, spatialBase), 0o755)
		r := mustInstall(t, root, "STUB_FOREIGN="+spatialBase)
		refused(t, r, spatialBase+", owned by uid 1234")
		if ents, _ := os.ReadDir(filepath.Join(root, spatialBase)); len(ents) != 0 {
			t.Errorf("wrote in it: %v", ents)
		}
	})
	t.Run("a file of another account's inside", func(t *testing.T) {
		root := newServerRoot(t)
		in := filepath.Join(root, spatialPath(t, "linux_amd64"))
		putFile(t, in, string(spatialFixture(t, "linux_amd64")))
		os.Chmod(in, 0o600)
		r := mustInstall(t, root, "STUB_FOREIGN="+spatialPath(t, "linux_amd64"))
		refused(t, r, spatialPath(t, "linux_amd64")+", owned by uid 1234")
		if m := modeOf(t, in); m != 0o600 {
			t.Errorf("the other account's file became %o", m)
		}
	})
	t.Run("the group can write in it", func(t *testing.T) {
		root := newServerRoot(t)
		d := filepath.Join(root, spatialBase)
		os.MkdirAll(d, 0o755)
		os.Chmod(d, 0o775)
		r := mustInstall(t, root)
		refused(t, r, spatialBase+", which group or others can write (mode 775)")
		if m := modeOf(t, d); m != 0o775 {
			t.Errorf("changed to %o", m)
		}
	})
	t.Run("a file others can write inside", func(t *testing.T) {
		root := newServerRoot(t)
		in := filepath.Join(root, spatialPath(t, "linux_amd64"))
		putFile(t, in, "x")
		os.Chmod(in, 0o666)
		r := mustInstall(t, root)
		refused(t, r, spatialPath(t, "linux_amd64")+", which group or others can write (mode 666)")
	})
	t.Run("a link", func(t *testing.T) {
		root := newServerRoot(t)
		elsewhere := filepath.Join(root, "srv", "ext")
		os.MkdirAll(elsewhere, 0o700)
		os.MkdirAll(filepath.Join(root, "var/lib"), 0o755)
		if err := os.Symlink(elsewhere, filepath.Join(root, spatialBase)); err != nil {
			t.Fatal(err)
		}
		r := mustInstall(t, root)
		refused(t, r, spatialBase+" itself, a link")
		if modeOf(t, elsewhere) != 0o700 {
			t.Errorf("what the link points to was changed")
		}
		if ents, _ := os.ReadDir(elsewhere); len(ents) != 0 {
			t.Errorf("wrote through the link: %v", ents)
		}
	})
	t.Run("a link inside", func(t *testing.T) {
		root := newServerRoot(t)
		os.MkdirAll(filepath.Join(root, spatialBase, goModEngine(t)), 0o755)
		target := filepath.Join(root, "srv")
		os.MkdirAll(target, 0o755)
		os.Symlink(target, filepath.Join(root, spatialBase, goModEngine(t), "linux_amd64"))
		r := mustInstall(t, root)
		refused(t, r, spatialBase+"/"+goModEngine(t)+"/linux_amd64, a link")
		if ents, _ := os.ReadDir(target); len(ents) != 0 {
			t.Errorf("wrote through the link: %v", ents)
		}
	})
	t.Run("a file in its place", func(t *testing.T) {
		root := newServerRoot(t)
		putFile(t, filepath.Join(root, spatialBase), "a file")
		r := mustInstall(t, root)
		refused(t, r, spatialBase+" itself, which is not a folder")
	})
	t.Run("/var/lib another account could change", func(t *testing.T) {
		root := newServerRoot(t)
		os.MkdirAll(filepath.Join(root, "var/lib"), 0o755)
		r := mustInstall(t, root, "STUB_FOREIGN=/var/lib")
		if !strings.Contains(r.out, "/var/lib is not a folder only root can change (owner uid 1234, mode 755), so DuckDB's spatial extension was not put in /var/lib/dbtrail-duckdb.") {
			t.Errorf("no refusal:\n%s", r.out)
		}
		if r.exists(spatialBase) {
			t.Errorf("made the folder anyway")
		}
	})
	t.Run("/var/lib/dbtrail is not the installer's", func(t *testing.T) {
		root := newServerRoot(t)
		own := filepath.Join(root, "var/lib/dbtrail")
		putFile(t, filepath.Join(own, "baselines", "keep"), "x")
		os.Chmod(own, 0o750)
		r := mustInstall(t, root, "STUB_FOREIGN=/var/lib/dbtrail")
		if modeOf(t, own) != 0o750 {
			t.Errorf("/var/lib/dbtrail was changed")
		}
		mustFind(t, r, "linux_amd64")
	})
}

// The CI guard: go.mod's DuckDB (the version the programs link) has a
// SHA-256 line for both platforms. A duckdb-go upgrade that leaves the
// table behind fails here, not on a server being installed.
func TestServerSpatial_tableFollowsGoMod(t *testing.T) {
	gomod, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	engine := func(module string) string {
		m := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(module) + ` v(\d+)\.(\d+)\.\d+`).FindStringSubmatch(string(gomod))
		if m == nil {
			t.Fatalf("go.mod requires no %s", module)
		}
		minor, _ := strconv.Atoi(m[2])
		return "v" + strconv.Itoa(minor/10000) + "." + strconv.Itoa(minor/100%100) + "." + strconv.Itoa(minor%100)
	}
	fp := fingerprints(t)
	for _, mod := range []string{"github.com/duckdb/duckdb-go-bindings", "github.com/duckdb/duckdb-go/v2"} {
		v := engine(mod)
		for _, plat := range []string{"linux_amd64", "linux_arm64"} {
			if _, ok := fp[v+" "+plat]; !ok {
				t.Errorf("go.mod's %s is DuckDB %s, and install-server.sh has no SHA-256 of the spatial extension for it on %s.\n"+
					"Add SPATIAL_SHA_%s_%s to install-server.sh: download\n"+
					"  https://extensions.duckdb.org/%s/%s/spatial.duckdb_extension.gz,\n"+
					"unpack it and take its sha256sum; add its last 512 bytes to internal/duckdbext/testdata; then run\n"+
					"  go test -tags spatial_fingerprints ./test/installer/ -run TestSpatialFingerprintsMatchDuckDB",
					mod, v, plat, strings.ReplaceAll(v, ".", "_"), plat, v, plat)
			}
		}
	}
	for k, s := range fp {
		if !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(s) {
			t.Errorf("the SHA-256 for %s is %q", k, s)
		}
	}
	if u := pinned(t, "SPATIAL_URL"); u != "https://extensions.duckdb.org" {
		t.Errorf("SPATIAL_URL is %s, not DuckDB's own repository", u)
	}
}

// The programs whose DuckDB the installer reads are where the packages put
// them.
func TestServerSpatial_programsAreWhereThePackagesPutThem(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^SPATIAL_PROGS="([^"]*)"$`).FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("install-server.sh has no SPATIAL_PROGS")
	}
	gr, err := os.ReadFile(filepath.Join("..", "..", "build", ".goreleaser.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	// Each nfpm package: its name, the builds it carries, and its bindir.
	pkgs := regexp.MustCompile(`(?ms)^  - id: \S+\n    package_name: (\S+)\n    ids:\n((?:      - \S+\n)+).*?    bindir: (\S+)`).FindAllStringSubmatch(string(gr), -1)
	where := map[string]string{} // program → its path
	for _, p := range pkgs {
		for _, id := range regexp.MustCompile(`- (\S+)`).FindAllStringSubmatch(p[2], -1) {
			where[id[1]] = p[3] + "/" + id[1]
		}
	}
	for _, prog := range strings.Fields(m[1]) {
		name := filepath.Base(prog)
		if where[name] != prog {
			t.Errorf("install-server.sh reads %s, and build/.goreleaser.yaml puts %s at %q", prog, name, where[name])
		}
	}
	if len(strings.Fields(m[1])) != 2 {
		t.Errorf("SPATIAL_PROGS is %q; want the services' program and bintrail", m[1])
	}
}
