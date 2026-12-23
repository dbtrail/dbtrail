package installer

import (
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// #3714: with the Helm chart for MySQL and MariaDB, dbtrail-0's
// duckdb-spatial step downloads DuckDB's spatial extension into a folder of
// the state volume. Its script is a file of the chart, run here as it is, by
// the same harness as the compose service's (runSpatial). Where it is mounted
// is deploy/helm/test.sh's, which needs helm.

const chartSpatialFile = "deploy/helm/dbtrail/files/duckdb-spatial.sh"

const chartAgain = "It is tried again each time this pod starts. By hand, or with no internet: docs/kubernetes.md, DuckDB's spatial extension."

func chartSpatialScript(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(chartSpatialFile)))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// put writes content where the extension of engine goes on linux_amd64.
func put(t *testing.T, engine string, content []byte) func(string) {
	return func(vol string) {
		p := extPath(vol, engine, "linux_amd64")
		mustDo(t, os.MkdirAll(filepath.Dir(p), 0o755))
		mustDo(t, os.WriteFile(p, content, 0o644))
	}
}

func TestChartSpatial_addsTheExtension(t *testing.T) {
	raw, gz := fakeExtension(t)
	for arch, plat := range map[string]string{"x86_64": "linux_amd64", "aarch64": "linux_arm64"} {
		r := runSpatial(t, sha(raw), spatialEnv{chart: true, arch: arch, body: gz})
		if got, want := r.lastLine(t), spatialLast+"DuckDB v9.9.9's build for "+plat+" added, from https://extensions.duckdb.org, checked against its SHA-256."; got != want || r.exit != 0 {
			t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
		}
		if calls := r.wgetCalls(t); !slices.Equal(calls, []string{"https://extensions.duckdb.org/v9.9.9/" + plat + "/spatial.duckdb_extension.gz"}) {
			t.Errorf("wget was asked for %v", calls)
		}
		p := extPath(r.vol, fakeEngine, plat)
		if b, err := os.ReadFile(p); err != nil || !bytes.Equal(b, raw) {
			t.Fatalf("the extension is not in place, unpacked (%v)", err)
		}
		for path, mode := range map[string]fs.FileMode{p: 0o644, filepath.Dir(p): 0o755 | fs.ModeDir, filepath.Dir(filepath.Dir(p)): 0o755 | fs.ModeDir} {
			if fi, err := os.Lstat(path); err != nil || fi.Mode() != mode {
				t.Errorf("%s: %v (%v), want %v", path, fi, err, mode)
			}
		}
		if l := volumeLeftovers(t, r.vol); len(l) != 0 {
			t.Errorf("left behind: %v", l)
		}
	}
}

// A pod restart: the file is on the volume, and nothing is asked of the
// network.
func TestChartSpatial_alreadyInPlaceIsNotDownloaded(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, prep: put(t, fakeEngine, raw)})
	if got, want := r.lastLine(t), spatialLast+"DuckDB v9.9.9's build for linux_amd64 is already in place, checked against its SHA-256; not downloaded again."; got != want {
		t.Errorf("last line:\n got %s\nwant %s", got, want)
	}
	if calls := r.wgetCalls(t); len(calls) != 0 {
		t.Errorf("wget was asked for %v; a restart must need no network", calls)
	}
}

// What is in the folder and is not this image's checked build: another
// DuckDB version's goes, another file in its place is replaced, and goes too
// when the download fails; links and temporary files of a run cut short go.
func TestChartSpatial_whatIsInTheFolder(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, prep: func(vol string) {
		put(t, "v1.0.0", raw)(vol)
		put(t, fakeEngine, []byte("an older build"))(vol)
		mustDo(t, os.WriteFile(filepath.Join(vol, fakeEngine, "linux_amd64", ".spatial.download.abc123"), []byte("half"), 0o600))
		mustDo(t, os.Symlink("/etc/passwd", filepath.Join(vol, "link")))
	}})
	if !strings.HasSuffix(r.lastLine(t), " added, from https://extensions.duckdb.org, checked against its SHA-256.") {
		t.Error("not added")
	}
	for _, w := range []string{"removed DuckDB's spatial extension v1.0.0: this image's DBTrail links DuckDB v9.9.9\n", "removed the file in "} {
		if !strings.Contains(r.out, w) {
			t.Errorf("not said: %q", w)
		}
	}
	if b, _ := os.ReadFile(extPath(r.vol, fakeEngine, "linux_amd64")); !bytes.Equal(b, raw) {
		t.Error("the file was not replaced")
	}
	if _, err := os.Lstat(filepath.Join(r.vol, "v1.0.0")); err == nil {
		t.Error("the build for another DuckDB was left")
	}
	if l := volumeLeftovers(t, r.vol); len(l) != 0 {
		t.Errorf("left behind: %v", l)
	}
	r = runSpatial(t, sha(raw), spatialEnv{chart: true, wgetExit: "4", prep: put(t, fakeEngine, []byte("an older build"))})
	if !strings.HasPrefix(r.lastLine(t), spatialLast+"warning: could not download ") {
		t.Error("no warning")
	}
	if _, err := os.Lstat(extPath(r.vol, fakeEngine, "linux_amd64")); err == nil {
		t.Error("an unchecked file was left in place")
	}
}

// Every way it can fail: exit code 0, so the pod starts, a warning as the
// last line, nothing installed and nothing left behind.
func TestChartSpatial_failuresNeverStopThePod(t *testing.T) {
	raw, gz := fakeExtension(t)
	other, otherGz := fakeExtension(t)
	url := "https://extensions.duckdb.org/v9.9.9/linux_amd64/spatial.duckdb_extension.gz"
	const notAdded = ", so DuckDB's spatial extension was not added. " + spatialRuns
	for _, tc := range []struct {
		name string
		env  spatialEnv
		want string
	}{
		{"another build", spatialEnv{body: otherGz},
			"the file at " + url + " is not the build of DuckDB's spatial extension this chart has the SHA-256 of (its SHA-256, unpacked, is " + sha(other) + "; that one is " + sha(raw) + "), so it was not added. DuckDB may have published a new build for v9.9.9; the chart of a newer release may know it. " + spatialRuns},
		{"no fingerprint for the version", spatialEnv{bindings: "v0.90910.0", body: gz, prep: put(t, "v9.9.10", raw)},
			"this image's DBTrail links DuckDB v9.9.10, and this chart has no SHA-256 of DuckDB's spatial extension for it, so it was not added. The chart of the release you run has it. What was there for v9.9.10 was removed, since it could not be checked. " + spatialRuns},
		{"no DuckDB version", spatialEnv{noBind: true, body: gz},
			`could not tell which DuckDB this image's DBTrail links (read: "")` + notAdded},
		{"no internet", spatialEnv{wgetExit: "4"},
			"could not download " + url + " (wget's words are above; no way out of the cluster, or a connection cut short)" + notAdded + " " + chartAgain},
		{"an HTTP error", spatialEnv{wgetExit: "8"},
			"DuckDB's extension repository answered " + url + " with an error (wget's words are above)" + notAdded + " " + chartAgain},
		{"cut short", spatialEnv{body: gz[:len(gz)/2]},
			url + " is not a whole gzip file (cut short, or damaged)" + notAdded + " " + chartAgain},
		{"a proxy's page", spatialEnv{body: []byte("<html>blocked</html>")},
			"the answer from " + url + " is not a gzip file (a proxy's page, most likely)" + notAdded + " " + chartAgain},
		{"too large", spatialEnv{body: gz, max: "1024"},
			"the file at " + url + " is larger than 0 MB, which is not DuckDB's spatial extension, so it was not added. " + spatialRuns},
		{"another machine", spatialEnv{arch: "riscv64", body: gz},
			"DuckDB publishes no build of DuckDB's spatial extension for this machine (riscv64), so it was not added. " + spatialRuns},
		{"no wget", spatialEnv{noWget: true, body: gz},
			"this image has no wget, so DuckDB's spatial extension was not downloaded. " + spatialRuns},
		{"a folder it cannot write", spatialEnv{body: gz, failCmd: "mktemp"},
			"could not write in %VOL%/v9.9.9/linux_amd64 (is the state volume full?)" + notAdded + " " + chartAgain},
		{"the SHA-256 cannot be computed", spatialEnv{body: gz, failCmd: "sha256sum"},
			"could not compute the SHA-256 of what was unpacked in %VOL%/v9.9.9/linux_amd64 (the words are above)" + notAdded + " " + chartAgain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.env.chart = true
			r := runSpatial(t, sha(raw), tc.env)
			if r.exit != 0 {
				t.Errorf("exit %d: the pod would not start", r.exit)
			}
			if got, want := r.lastLine(t), spatialLast+"warning: "+strings.ReplaceAll(tc.want, "%VOL%", r.vol); got != want {
				t.Errorf("last line:\n got %s\nwant %s", got, want)
			}
			if found, _ := filepath.Glob(filepath.Join(r.vol, "v*", "*", "spatial.duckdb_extension")); len(found) != 0 {
				t.Errorf("an extension is in place: %v", found)
			}
			if l := volumeLeftovers(t, r.vol); len(l) != 0 {
				t.Errorf("left behind: %v", l)
			}
		})
	}
}

// A file that is not the build and cannot be removed is said to be there.
func TestChartSpatial_aFileItCannotRemove(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, failCmd: "rm", failArg: "spatial.duckdb_extension", prep: put(t, fakeEngine, []byte("another"))})
	if got, want := r.lastLine(t), spatialLast+"warning: could not remove the file in "+filepath.Join(r.vol, fakeEngine, "linux_amd64")+", which is not the build this chart has the SHA-256 of (the words are above). What "+r.vol+" already holds was left there unchecked, and the web interface could load it."; got != want || r.exit != 0 {
		t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
	}
}

// The pod waits for this step, so a download that never ends is stopped.
func TestChartSpatial_aSlowDownloadIsStopped(t *testing.T) {
	raw, gz := fakeExtension(t)
	start := time.Now()
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, wgetSleep: "30", limit: "1"})
	if d := time.Since(start); d > 15*time.Second {
		t.Errorf("the step took %s with a limit of 1 second", d)
	}
	if got, want := r.lastLine(t), spatialLast+"warning: the download of https://extensions.duckdb.org/v9.9.9/linux_amd64/spatial.duckdb_extension.gz was not done in 1 seconds, so DuckDB's spatial extension was not added. "+spatialRuns+" "+chartAgain; got != want || r.exit != 0 {
		t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
	}
	if l := volumeLeftovers(t, r.vol); len(l) != 0 {
		t.Errorf("left behind: %v", l)
	}
}

// Kubernetes rewrites a container's args: $$ becomes $. And the step runs as
// user 999, which cannot give files to root.
func TestChartSpatial_whatKubernetesWouldChange(t *testing.T) {
	s := chartSpatialScript(t)
	if strings.Contains(s, "$$") {
		t.Error("the script has $$, which Kubernetes turns into $")
	}
	if strings.Contains(s, "chown ") {
		t.Error("the script runs chown, and it does not run as root")
	}
	if out, err := exec.Command("sh", "-n", "-c", s).CombinedOutput(); err != nil {
		t.Errorf("sh -n: %v\n%s", err, out)
	}
}

// The PostgreSQL chart does not download it.
func TestChartSpatial_notInThePostgresChart(t *testing.T) {
	n := 0
	err := filepath.WalkDir(filepath.Join("..", "..", "deploy", "helm", "dbtrail-postgres"), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		n++
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for _, w := range []string{"spatial", "dbtrail-duckdb", "extensions.duckdb.org"} {
			if bytes.Contains(bytes.ToLower(b), []byte(w)) {
				t.Errorf("%s holds %q", p, w)
			}
		}
		return nil
	})
	if err != nil || n == 0 {
		t.Fatalf("%d files read: %v", n, err)
	}
}
