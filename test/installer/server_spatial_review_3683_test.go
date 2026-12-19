package installer

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// shellFunc is install-server.sh's function NAME, as written there, so a test
// runs the script's own code and not a copy of it.
func shellFunc(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "install-server.sh"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?ms)^` + regexp.QuoteMeta(name) + `\(\) \{\n.*?\n\}\n`).FindString(string(b))
	if m == "" {
		t.Fatalf("install-server.sh has no function %s", name)
	}
	return m
}

// stat's words for a file's type are translated (German, Spanish...) under
// the LANG that sudo keeps, so the step must not read them: with a stat that
// prints German, a fresh install and a re-run over the folder still work.
func TestServerSpatial_aTranslatedStat(t *testing.T) {
	root := newServerRoot(t)
	env := []string{"STUB_STAT_TRANSLATED=1", "LANG=de_DE.UTF-8"}
	r := mustInstall(t, root, env...)
	mustFind(t, r, "linux_amd64")
	if strings.Contains(r.out, "!  ") {
		t.Errorf("a translated stat made the step warn:\n%s", r.out)
	}
	again := mustInstall(t, root, env...)
	if !strings.Contains(again.out, "not downloaded again") || strings.Contains(again.out, "!  ") {
		t.Errorf("the re-run over the folder, with a translated stat:\n%s", again.out)
	}
}

// More of what the folder check refuses: a /var/lib the services cannot go
// through, a file with a second name, something that is neither a folder nor
// a file, and a file where one of the step's own folders goes.
func TestServerSpatial_theFolderMore(t *testing.T) {
	const fresh = "  sudo rm -rf /var/lib/dbtrail-duckdb  then run it again."
	notAgain := func(t *testing.T, r serverRun) {
		t.Helper()
		if strings.Contains(r.out, spatialLater) || countLines(r.calls, spatialURL(t, "linux_amd64")) != 0 {
			t.Errorf("downloaded, or says a re-run helps:\n%s", r.out)
		}
		if !strings.Contains(r.out, spatialSummary) {
			t.Errorf("the end does not repeat that the step warned:\n%s", r.out)
		}
		noBanned(t, r)
	}
	t.Run("/var/lib others cannot go through", func(t *testing.T) {
		root := newServerRoot(t)
		vl := filepath.Join(root, "var/lib")
		os.MkdirAll(vl, 0o755)
		os.Chmod(vl, 0o750)
		t.Cleanup(func() { os.Chmod(vl, 0o755) })
		r := mustInstall(t, root)
		says := "other accounts cannot go through /var/lib (mode 750), so the DBTrail services, which do not run as root, could not reach /var/lib/dbtrail-duckdb; DuckDB's spatial extension was not put there."
		if !strings.Contains(r.out, says) {
			t.Errorf("no refusal saying %q:\n%s", says, r.out)
		}
		if r.exists(spatialBase) {
			t.Errorf("made the folder anyway")
		}
		notAgain(t, r)
	})
	refusal := func(found string) string {
		return "this installer keeps /var/lib/dbtrail-duckdb for DuckDB's spatial extension and only root may change anything there, but it found " + found + ", so the extension was not added. To let the installer start the folder over:" + fresh
	}
	t.Run("a file with a second name", func(t *testing.T) {
		root := newServerRoot(t)
		in := filepath.Join(root, spatialPath(t, "linux_amd64"))
		putFile(t, in, string(spatialFixture(t, "linux_amd64")))
		os.Chmod(in, 0o644)
		if err := os.Link(in, filepath.Join(root, "elsewhere")); err != nil {
			t.Fatal(err)
		}
		r := mustInstall(t, root)
		if says := refusal(spatialPath(t, "linux_amd64") + ", a file with 2 names (hard links), so it can be changed through another name"); !strings.Contains(r.out, says) {
			t.Errorf("no refusal saying %q:\n%s", says, r.out)
		}
		notAgain(t, r)
	})
	t.Run("neither a folder nor a file", func(t *testing.T) {
		root := newServerRoot(t)
		os.MkdirAll(filepath.Join(root, spatialBase), 0o755)
		if err := syscall.Mkfifo(filepath.Join(root, spatialBase, "pipe"), 0o644); err != nil {
			t.Fatal(err)
		}
		r := mustInstall(t, root)
		if says := refusal(spatialBase + "/pipe, which is neither a folder nor a file"); !strings.Contains(r.out, says) {
			t.Errorf("no refusal saying %q:\n%s", says, r.out)
		}
		notAgain(t, r)
	})
	for _, where := range []string{spatialBase + "/" + goModEngine(t), spatialBase + "/" + goModEngine(t) + "/linux_amd64"} {
		t.Run("a file where "+where+" goes", func(t *testing.T) {
			root := newServerRoot(t)
			putFile(t, filepath.Join(root, where), "an operator's file")
			os.Chmod(filepath.Join(root, where), 0o644)
			r := mustInstall(t, root)
			says := where + " is a file, where the folder for DuckDB's spatial extension " + goModEngine(t) + " goes, so the extension was not added. To let the installer start the folder over:" + fresh
			if !strings.Contains(r.out, says) {
				t.Errorf("no warning saying %q:\n%s", says, r.out)
			}
			if r.file(t, where) != "an operator's file" {
				t.Errorf("the file was changed")
			}
			notAgain(t, r)
		})
	}
}

// What fails on this machine, not upstream: each says so, names where in the
// install log the reason is, leaves nothing half-written, and says a re-run
// can help.
func TestServerSpatial_localFailures(t *testing.T) {
	const tmp = ".spatial.duckdb_extension."
	dir := filepath.Dir(spatialPath(t, "linux_amd64"))
	for _, c := range []struct {
		name, env, says string
	}{
		{"the sum cannot be computed", "STUB_SPATIAL_SHA_FAIL=1", "could not compute the SHA-256 of what was written to " + dir + " (why is in "},
		{"chmod fails", "STUB_FAIL_CHMOD=" + tmp, "could not make DuckDB's spatial extension readable by every account in " + dir + " (why is in "},
		{"the size cannot be read back", "STUB_FAIL_WC=-c", "could not read back what was written to " + dir + " (why is in "},
		{"mv fails", "STUB_FAIL_MV=" + tmp, "could not move DuckDB's spatial extension into " + dir + " (why is in "},
		{"mktemp fails", "STUB_FAIL_MKTEMP=" + tmp, "could not write in " + dir + " (why is in "},
		{"the disk fills while unpacking", "STUB_FAIL_HEAD=-c 268435457", "could not write DuckDB's spatial extension to " + dir + " (is the disk full? df -h /var/lib), so it was not added."},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := mustInstall(t, newServerRoot(t), c.env)
			if !strings.Contains(r.out, c.says) || !strings.Contains(r.out, spatialLater) {
				t.Errorf("no warning saying %q and how to add it later:\n%s", c.says, r.out)
			}
			if strings.Contains(c.says, "(why is in ") && !strings.Contains(r.out, "/var/log/dbtrail-install.log, below the last line == spatial extension ==)") {
				t.Errorf("does not say where in the log the reason is:\n%s", r.out)
			}
			if strings.Contains(r.out, "integer expression expected") || strings.Contains(r.out, "DuckDB may have published") {
				t.Errorf("a local failure read as something else:\n%s", r.out)
			}
			if r.exists(spatialPath(t, "linux_amd64")) {
				t.Errorf("a file was left where doctor looks")
			}
			if strings.Contains(r.out, "stub failure") {
				t.Errorf("a command's own words reached the screen:\n%s", r.out)
			}
			if l := spatialLog(t, r); !strings.Contains(l, "warning: "+c.says) {
				t.Errorf("the install log does not have the warning below the separator:\n%s", l)
			}
			if l := leftovers(t, r.root); len(l) > 0 {
				t.Errorf("left behind: %v", l)
			}
			if !strings.Contains(r.out, spatialSummary) {
				t.Errorf("the end does not repeat that the step warned:\n%s", r.out)
			}
			noBanned(t, r)
		})
	}
	t.Run("a build that is not used cannot be removed", func(t *testing.T) {
		root := newServerRoot(t)
		old := filepath.Join(root, spatialBase, "v1.4.9", "linux_amd64", "spatial.duckdb_extension")
		putFile(t, old, "old build")
		r := mustInstall(t, root, "STUB_FAIL_RM=v1.4.9")
		if !strings.Contains(r.out, "could not remove /var/lib/dbtrail-duckdb/v1.4.9, the extension for DuckDB v1.4.9, which none of the programs DBTrail's packages put in /usr/bin links (why is in ") {
			t.Errorf("does not say it could not remove it:\n%s", r.out)
		}
		if strings.Contains(r.out, "removed /var/lib/dbtrail-duckdb/v1.4.9") {
			t.Errorf("says it removed it:\n%s", r.out)
		}
		if !strings.Contains(r.out, spatialSummary) {
			t.Errorf("the end does not repeat that the step warned:\n%s", r.out)
		}
		mustFind(t, r, "linux_amd64")
	})
}

// A failure the step does not check does not stop the installation. The
// step is called as `spatial_install || true`, and set -e still applies
// inside it otherwise: here the removal of the step's own marker files in
// its working folder fails, which the step does not check (rm -f of files
// that are not there succeeds; nothing else can make it fail but the folder
// itself). The end text is printed, and the extension is still added.
func TestServerSpatial_anUncheckedFailureDoesNotStopTheInstall(t *testing.T) {
	r := installServer(t, newServerRoot(t), "STUB_FAIL_RM=spatial.unpack-failed")
	if r.failed || !serverUpRE.MatchString(r.out) {
		t.Fatalf("the installation stopped:\n%s", r.out)
	}
	mustFind(t, r, "linux_amd64")
}

// An empty leftover (the run was killed before it wrote anything) goes too.
// A bintrail newer than the package, put there by hand and left as it is
// because apt refuses to downgrade it, is read: its build is not removed,
// and it is named as having no SHA-256 here.
func TestServerSpatial_leftoversAndAHandInstalledBintrail(t *testing.T) {
	root := newServerRoot(t)
	empty := filepath.Join(root, filepath.Dir(spatialPath(t, "linux_amd64")), ".spatial.duckdb_extension.Zz9Yy8")
	putFile(t, empty, "")
	r := mustInstall(t, root)
	if _, err := os.Stat(empty); err == nil {
		t.Errorf("the empty leftover is still there")
	}
	mustFind(t, r, "linux_amd64")

	other := otherBindings(t)
	root = newServerRoot(t)
	putFile(t, filepath.Join(root, "usr/bin/bintrail"), "ELF stand-in\x00path\tgithub.com/dbtrail/dbtrail/cmd/bintrail\ndep\tgithub.com/duckdb/duckdb-go-bindings\t"+other+"\th1:x=\n")
	os.Chmod(filepath.Join(root, "usr/bin/bintrail"), 0o755)
	its := filepath.Join(root, spatialBase, engineOf(t, other), "linux_amd64", "spatial.duckdb_extension")
	putFile(t, its, "the build for the hand-installed bintrail")
	os.Chmod(its, 0o644)
	r = mustInstall(t, root, "STUB_BINTRAIL_NEWER=1")
	if !strings.Contains(r.out, "/usr/bin/bintrail links DuckDB "+engineOf(t, other)+", and this installer has no SHA-256") {
		t.Errorf("the hand-installed bintrail's DuckDB is not named:\n%s", r.out)
	}
	if strings.Contains(r.out, "DBTrail runs without it") {
		t.Errorf("says DBTrail runs without the extension, which the services have:\n%s", r.out)
	}
	if _, err := os.Stat(its); err != nil || strings.Contains(r.out, "removed "+spatialBase+"/"+engineOf(t, other)) {
		t.Errorf("the build the hand-installed bintrail links was removed:\n%s", r.out)
	}
	mustFind(t, r, "linux_amd64")
}

// duckdb_of, the script's own: duckdb-go-bindings' minor component is the
// DuckDB version, two digits each for minor and patch.
func TestServerSpatial_duckdbOf(t *testing.T) {
	fn := shellFunc(t, "duckdb_of")
	for in, want := range map[string]string{
		"v0.10506.0":   "v1.5.6",
		"v0.10600.0":   "v1.6.0",
		"v0.20000.0":   "v2.0.0",
		"v0.10506.1":   "v1.5.6",
		"v0.100102.0":  "v10.1.2",
		"v0.1056.0":    "",
		"v0.1050600.0": "",
		"v0.010506.0":  "",
		"v0.abc.0":     "",
		"v1.10506.0":   "",
		"":             "",
	} {
		out, err := exec.Command("sh", "-c", fn+`duckdb_of "$1"`, "sh", in).Output()
		got := string(out)
		if want == "" {
			if err == nil {
				t.Errorf("duckdb_of %q = %q, want a refusal", in, got)
			}
			continue
		}
		if err != nil || got != want {
			t.Errorf("duckdb_of %q = %q, %v; want %s", in, got, err, want)
		}
		if g := engineOf(t, in); g != want {
			t.Errorf("the tests' engineOf(%q) = %s, the script's %s", in, g, want)
		}
	}
}

// The script reads the first duckdb-go-bindings line of the program. A
// replace of that module in go.mod would put a second one (=>) in the
// program, which may be the one that counts, so go.mod has none.
func TestServerSpatial_goModReplacesNoBindings(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(string(b), "\n") {
		if strings.Contains(l, "duckdb-go-bindings") && strings.Contains(l, "=>") {
			t.Errorf("go.mod replaces duckdb-go-bindings (%s); install-server.sh's spatial_engine_of reads the first version in the program, so teach it to read the replacement's", strings.TrimSpace(l))
		}
	}
}

// Users run install-server.sh from main and install the newest release, so
// main must keep the SHA-256 lines for the DuckDB that release links, on both
// platforms. The release's go.mod is read from its tag; CI fetches that tag
// (ci.yml, before the unit tests), and a clone without tags fails here, not
// passes.
func TestServerSpatial_theNewestReleaseIsInTheTable(t *testing.T) {
	repo := filepath.Join("..", "..")
	out, err := exec.Command("git", "-C", repo, "tag", "-l", "v*").Output()
	if err != nil {
		t.Fatalf("git tag: %v", err)
	}
	type ver struct {
		tag string
		n   [3]int
	}
	var tags []ver
	for _, tg := range strings.Fields(string(out)) {
		m := regexp.MustCompile(`^v(\d+)\.(\d+)\.(\d+)$`).FindStringSubmatch(tg)
		if m == nil {
			continue
		}
		var v ver
		v.tag = tg
		for i := range 3 {
			v.n[i], _ = strconv.Atoi(m[i+1])
		}
		tags = append(tags, v)
	}
	if len(tags) == 0 {
		t.Fatal("no release tag (vX.Y.Z) in this clone, so the newest release's DuckDB cannot be checked: run git fetch --tags origin (CI fetches the newest one before the unit tests)")
	}
	sort.Slice(tags, func(i, j int) bool {
		a, b := tags[i].n, tags[j].n
		if a[0] != b[0] {
			return a[0] > b[0]
		}
		if a[1] != b[1] {
			return a[1] > b[1]
		}
		return a[2] > b[2]
	})
	newest := tags[0].tag
	gomod, err := exec.Command("git", "-C", repo, "show", newest+":go.mod").Output()
	if err != nil {
		t.Fatalf("git show %s:go.mod: %v (a shallow clone without that tag's commit? git fetch --depth=1 origin tag %s)", newest, err, newest)
	}
	m := bindingsRE.FindStringSubmatch(string(gomod))
	if m == nil {
		t.Fatalf("%s's go.mod requires no duckdb-go-bindings", newest)
	}
	v := engineOf(t, m[1])
	fp := fingerprints(t)
	for _, plat := range []string{"linux_amd64", "linux_arm64"} {
		if _, ok := fp[v+" "+plat]; !ok {
			t.Errorf("%s, the newest release, links DuckDB %s, and install-server.sh has no SPATIAL_SHA_ line for it on %s: users run this script from main against that release, so keep its lines when adding new ones", newest, v, plat)
		}
	}
	t.Logf("%s links DuckDB %s; the table has both platforms", newest, v)
}

// The script's own spatial_engine_of, on a program built the way GoReleaser
// builds the released ones (-s -w and -X), reads the DuckDB it links. A
// stripped binary still carries the module versions: -s -w drops the symbol
// table and the debug information, not the build information.
func TestServerSpatial_readsAReleaseBuild(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a program that links DuckDB")
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Fatalf("no go to build with: %v", err)
	}
	fns := shellFunc(t, "duckdb_of") + shellFunc(t, "spatial_engine_of")
	bin := filepath.Join(t.TempDir(), "printengine")
	build := exec.Command("go", "build", "-ldflags", "-s -w -X main.Version=0.0.0-test -X main.CommitSHA=abc -X main.BuildDate=2026-01-01", "-o", bin, "./internal/duckdbext/engine/testdata/printengine")
	build.Dir = filepath.Join("..", "..")
	build.Env = append(os.Environ(), "CGO_ENABLED=1")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	out, err := exec.Command("sh", "-c", "LOG=/dev/null\n"+fns+`spatial_engine_of "$1"`, "sh", bin).Output()
	if err != nil || string(out) != goModEngine(t) {
		t.Fatalf("spatial_engine_of on a release-style build = %q, %v; want %s", out, err, goModEngine(t))
	}
	if run, err := exec.Command(bin).Output(); err != nil || string(run) != goModEngine(t) {
		t.Errorf("the program itself says %q, %v", run, err)
	}
}

// spatialLog is what the install log holds below the spatial step's last
// separator line.
func spatialLog(t *testing.T, r serverRun) string {
	t.Helper()
	log := r.file(t, "var/log/dbtrail-install.log")
	i := strings.LastIndex(log, "\n== spatial extension ==\n")
	if i < 0 {
		t.Fatalf("the install log has no spatial separator:\n%s", log)
	}
	return log[i:]
}

// Failures of the folder step's own commands, and a /var or /var/lib that
// is not root's alone: each one is said, the install log has the same words
// below the step's separator, and the installation finishes.
func TestServerSpatial_folderFailures(t *testing.T) {
	const where = "(why is in /var/log/dbtrail-install.log, below the last line == spatial extension ==)"
	gone := func(a, why string) string {
		return a + " is not a folder only root can change (" + why + "), so DuckDB's spatial extension was not put in /var/lib/dbtrail-duckdb."
	}
	dir := filepath.Dir(spatialPath(t, "linux_amd64"))
	for _, c := range []struct {
		name  string
		rerun bool // over a folder a first run made
		setup func(t *testing.T, root string)
		env   string
		says  string
		later bool // says a re-run adds it
	}{
		{name: "the modes cannot be set", rerun: true, env: "STUB_FAIL_CHMOD=0755",
			says: "could not set the modes in /var/lib/dbtrail-duckdb " + where + ", so DuckDB's spatial extension was not added.", later: true},
		{name: "the folder cannot be made", env: "STUB_FAIL_INSTALL=dbtrail-duckdb",
			says: "could not make the folder /var/lib/dbtrail-duckdb " + where + ", so DuckDB's spatial extension was not added.", later: true},
		{name: "the version's folder cannot be made", env: "STUB_FAIL_INSTALL=dbtrail-duckdb/v",
			says: "could not make the folder " + dir + " " + where + ", so DuckDB's spatial extension " + goModEngine(t) + " was not added.", later: true},
		{name: "the platform's folder cannot be made", env: "STUB_FAIL_INSTALL=/linux_amd64",
			says: "could not make the folder " + dir + " " + where + ", so DuckDB's spatial extension " + goModEngine(t) + " was not added.", later: true},
		{name: "the folder cannot be listed", rerun: true, env: "STUB_FAIL_FIND=dbtrail-duckdb",
			says: "this installer keeps /var/lib/dbtrail-duckdb for DuckDB's spatial extension and only root may change anything there, but it found /var/lib/dbtrail-duckdb (it could not be listed; why is in /var/log/dbtrail-install.log, below the last line == spatial extension ==), so the extension was not added."},
		{name: "/var is another account's", env: "STUB_FOREIGN=/var",
			setup: func(t *testing.T, root string) { os.Chmod(filepath.Join(root, "var"), 0o755) },
			says:  gone("/var", "owner uid 1234, mode 755")},
		{name: "the group can write /var/lib",
			setup: func(t *testing.T, root string) {
				vl := filepath.Join(root, "var/lib")
				os.MkdirAll(vl, 0o755)
				os.Chmod(vl, 0o775)
			},
			says: gone("/var/lib", "owner uid 0, mode 775")},
		{name: "/var/lib is a link",
			setup: func(t *testing.T, root string) {
				real := filepath.Join(root, "var/lib.real")
				os.MkdirAll(real, 0o755)
				if err := os.Symlink(real, filepath.Join(root, "var/lib")); err != nil {
					t.Fatal(err)
				}
			},
			says: gone("/var/lib", "a link")},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := newServerRoot(t)
			if c.rerun {
				mustInstall(t, root)
			}
			if c.setup != nil {
				c.setup(t, root)
			}
			r := mustInstall(t, root, c.env)
			if !strings.Contains(r.out, c.says) {
				t.Errorf("does not say %q:\n%s", c.says, r.out)
			}
			if c.later != strings.Contains(r.out, spatialLater) {
				t.Errorf("says a re-run adds it: %v, want %v:\n%s", !c.later, c.later, r.out)
			}
			if !strings.Contains(r.out, spatialSummary) {
				t.Errorf("the end does not repeat that the step warned:\n%s", r.out)
			}
			if l := spatialLog(t, r); !strings.Contains(l, "warning: "+c.says) {
				t.Errorf("the install log does not have the warning %q below the separator:\n%s", c.says, l)
			}
			if strings.Contains(r.out, "stub failure") {
				t.Errorf("a command's own words reached the screen:\n%s", r.out)
			}
			if !c.rerun && r.exists(spatialPath(t, "linux_amd64")) {
				t.Errorf("the extension was added anyway")
			}
			noBanned(t, r)
		})
	}
	// What a run that was cut short left cannot be removed: a note, and the
	// step goes on.
	t.Run("leftovers cannot be removed", func(t *testing.T) {
		root := newServerRoot(t)
		mustInstall(t, root)
		left := filepath.Join(root, dir, ".spatial.duckdb_extension.Aa1Bb2")
		putFile(t, left, "half")
		r := mustInstall(t, root, "STUB_FAIL_FIND=.spatial.duckdb_extension.??????")
		says := "could not remove what a run that was cut short left in /var/lib/dbtrail-duckdb " + where
		if !strings.Contains(r.out, says) {
			t.Errorf("does not say %q:\n%s", says, r.out)
		}
		if !strings.Contains(r.out, "not downloaded again") {
			t.Errorf("the step did not go on:\n%s", r.out)
		}
		if l := spatialLog(t, r); !strings.Contains(l, says) {
			t.Errorf("the install log does not have the note:\n%s", l)
		}
	})
}

// A file already there whose SHA-256 cannot be read is replaced, and the
// note says it could not be read, not that it was another build.
func TestServerSpatial_anUnreadableFileThere(t *testing.T) {
	root := newServerRoot(t)
	putFile(t, filepath.Join(root, spatialPath(t, "linux_amd64")), "old")
	r := mustInstall(t, root, "STUB_SPATIAL_SHA_FAIL_FOR=spatial.duckdb_extension")
	says := "DuckDB's spatial extension " + goModEngine(t) + " put in " + filepath.Dir(spatialPath(t, "linux_amd64")) + " in place of what was there, whose SHA-256 could not be read (why is in /var/log/dbtrail-install.log, below the last line == spatial extension ==)"
	if !strings.Contains(r.out, says) || strings.Contains(r.out, "which was not that build") {
		t.Errorf("does not say %q:\n%s", says, r.out)
	}
	if strings.Contains(r.out, "Input/output error") {
		t.Errorf("sha256sum's own words reached the screen:\n%s", r.out)
	}
	if !strings.Contains(spatialLog(t, r), "Input/output error") {
		t.Errorf("sha256sum's own words are not in the install log")
	}
	mustFind(t, r, "linux_amd64")
}

// The step's words go to the install log as well as the screen, below its
// separator: a warning and the lines after it, and a note.
func TestServerSpatial_theLogHasTheWords(t *testing.T) {
	r := mustInstall(t, newServerRoot(t), "STUB_SPATIAL_ANSWER=503")
	l := spatialLog(t, r)
	for _, want := range []string{
		"warning: DuckDB's extension repository answered HTTP 503 for https://extensions.duckdb.org/" + goModEngine(t) + "/linux_amd64/spatial.duckdb_extension.gz, so DuckDB's spatial extension was not added.",
		spatialLater,
		spatialFile,
	} {
		if !strings.Contains(l, want) {
			t.Errorf("the install log does not have %q:\n%s", want, l)
		}
	}
	ok := mustInstall(t, newServerRoot(t))
	if l := spatialLog(t, ok); !strings.Contains(l, "DuckDB's spatial extension "+goModEngine(t)+", in "+filepath.Dir(spatialPath(t, "linux_amd64"))) {
		t.Errorf("the install log does not have where the extension was put:\n%s", l)
	}
}

// /usr/bin/bintrail on another DuckDB this installer knows, whose download
// is not that build: a warning about bintrail, and nothing says DBTrail runs
// without the extension, which the services' program has.
func TestServerSpatial_bintrailOnAnotherKnownDuckDB(t *testing.T) {
	other := otherBindings(t)
	v := engineOf(t, other)
	key := "SPATIAL_SHA_" + strings.ReplaceAll(v, ".", "_") + "_linux_amd64"
	r := mustInstall(t, newServerRoot(t), "STUB_BINDINGS_CLI="+other, key+"="+strings.Repeat("0", 64))
	says := "the file at https://extensions.duckdb.org/" + v + "/linux_amd64/spatial.duckdb_extension.gz is not the build of DuckDB's spatial extension this installer has the SHA-256 of"
	if !strings.Contains(r.out, says) {
		t.Errorf("does not say %q:\n%s", says, r.out)
	}
	if strings.Contains(r.out, "DBTrail runs without it") {
		t.Errorf("says DBTrail runs without the extension, which the services have:\n%s", r.out)
	}
	mustFind(t, r, "linux_amd64")
}
