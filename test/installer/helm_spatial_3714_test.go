package installer

import (
	"bytes"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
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

const (
	chartImage = "Run the image this chart comes with (image.repository and image.tag in your values change it)."
	chartEmpty = "To empty that folder: kubectl exec dbtrail-0 -- sh -c 'rm -rf /var/lib/bintrail/dbtrail-duckdb/v*' (add -n and the namespace), then delete the pod so that it starts again."
)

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
			`could not tell which DuckDB this image's DBTrail links (read: "")` + notAdded + " " + chartImage},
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
		{"too large once unpacked", spatialEnv{body: gzipped(t, make([]byte, 4<<20)), max: "1048576"},
			url + " unpacks to more than 1 MB, which is not DuckDB's spatial extension, so it was not added. " + spatialRuns},
		{"a folder it cannot write", spatialEnv{body: gz, failCmd: "mktemp"},
			"could not write in %VOL%/v9.9.9/linux_amd64 (is the state volume full?)" + notAdded + " " + chartAgain},
		{"no second temporary file", spatialEnv{body: gz, failCmd: "mktemp", failArg: ".spatial.flag."},
			"could not write in %VOL%/v9.9.9/linux_amd64 (is the state volume full?)" + notAdded + " " + chartAgain},
		{"a folder it can write and not make", spatialEnv{body: gz, failCmd: "mkdir"},
			"could not make the folder %VOL%/v9.9.9 (the words are above)" + notAdded + " " + chartAgain},
		{"leftovers it cannot look for", spatialEnv{body: gz, failCmd: "find"},
			"could not put %VOL% in order (the words are above)" + notAdded + " " + chartAgain},
		{"a download it cannot read back", spatialEnv{body: gz, failCmd: "wc"},
			"could not read back the download in %VOL%/v9.9.9/linux_amd64 (the words are above)" + notAdded + " " + chartAgain},
		{"a file it cannot move", spatialEnv{body: gz, failCmd: "mv"},
			"could not move DuckDB's spatial extension into %VOL%/v9.9.9/linux_amd64 (the words are above), so it was not added. " + spatialRuns + " " + chartAgain},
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
	if got, want := r.lastLine(t), spatialLast+"warning: could not remove the file in "+filepath.Join(r.vol, fakeEngine, "linux_amd64")+", which is not the build this chart has the SHA-256 of (the words are above). It is still there, and the web interface could load it. "+chartEmpty; got != want || r.exit != 0 {
		t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
	}
}

// The command to empty the folder names the pod it is said in.
func TestChartSpatial_theCommandNamesThisPod(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, hostname: "copies-dbtrail-0", noBind: true, prep: put(t, fakeEngine, raw)})
	if got, want := r.lastLine(t), strings.Replace(chartEmpty, "exec dbtrail-0 ", "exec copies-dbtrail-0 ", 1); !strings.HasSuffix(got, " "+want) {
		t.Errorf("last line:\n got %s\nwant it to end %s", got, want)
	}
}

// A file whose SHA-256 cannot be computed is not known to be wrong. It is kept,
// under a name DBTrail does not load, and the next start checks it first.
func TestChartSpatial_aFileItCannotCheckIsSetAside(t *testing.T) {
	raw, gz := fakeExtension(t)
	place := func(vol string) string { return extPath(vol, fakeEngine, "linux_amd64") }
	aside := func(content []byte) func(string) {
		return func(vol string) {
			mustDo(t, os.MkdirAll(filepath.Dir(place(vol)), 0o755))
			mustDo(t, os.WriteFile(place(vol)+".unchecked", content, 0o644))
		}
	}
	could := func(r spatialRun) string {
		return spatialLast + "warning: could not compute the SHA-256 of the file in " + filepath.Dir(place(r.vol))
	}

	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, failCmd: "sha256sum", prep: put(t, fakeEngine, raw)})
	if got, want := r.lastLine(t), could(r)+" (the words are above), so it was set aside there as spatial.duckdb_extension.unchecked, a name nothing loads. "+spatialRuns+" It is checked again each time this pod starts: delete the pod to try now."; got != want || r.exit != 0 {
		t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
	}
	if _, err := os.Lstat(place(r.vol)); err == nil {
		t.Error("a file nothing checked is where DBTrail loads it from")
	}
	if b, _ := os.ReadFile(place(r.vol) + ".unchecked"); !bytes.Equal(b, raw) {
		t.Error("the file was not kept")
	}
	if len(r.wgetCalls(t)) != 0 {
		t.Error("it was downloaded again")
	}

	r = runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, failCmd: "sha256sum mv", prep: put(t, fakeEngine, raw)})
	if got, want := r.lastLine(t), could(r)+", nor set that file aside (the words are above). What "+r.vol+" already holds was left there unchecked, and the web interface could load it. "+chartEmpty; got != want || r.exit != 0 {
		t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
	}

	// The next start.
	for _, tc := range []struct {
		name  string
		prep  func(string)
		calls int
	}{
		{"it was right", aside(raw), 0},
		{"it was wrong", aside([]byte("another build")), 1},
		{"a checked file is there", func(vol string) { aside([]byte("another build"))(vol); put(t, fakeEngine, raw)(vol) }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, prep: tc.prep})
			if !strings.Contains(r.lastLine(t), ", checked against its SHA-256") {
				t.Error("no checked file")
			}
			if b, _ := os.ReadFile(place(r.vol)); !bytes.Equal(b, raw) {
				t.Error("the build is not in place")
			}
			if _, err := os.Lstat(place(r.vol) + ".unchecked"); err == nil {
				t.Error("the file set aside is still there")
			}
			if got := len(r.wgetCalls(t)); got != tc.calls {
				t.Errorf("%d downloads, want %d", got, tc.calls)
			}
		})
	}
}

// An image without one of the programs the script needs is said as such, not
// as a damaged download or a proxy's page.
func TestChartSpatial_aProgramTheImageLacks(t *testing.T) {
	raw, gz := fakeExtension(t)
	for _, prog := range []string{"wget", "timeout", "sha256sum", "gzip", "od", "find", "mktemp"} {
		r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, missing: []string{prog}})
		if got, want := r.lastLine(t), spatialLast+"warning: this image has no "+prog+", so DuckDB's spatial extension was not downloaded. "+spatialRuns+" "+chartImage; got != want || r.exit != 0 {
			t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
		}
	}
	// With a file there, the line says so, without find too, and still says
	// what to do about the program.
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, missing: []string{"find"}, prep: put(t, fakeEngine, raw)})
	if got := r.lastLine(t); !strings.HasSuffix(got, " could load it. "+chartImage+" "+chartEmpty) {
		t.Errorf("last line: %s", got)
	}
}

// A folder user 999 cannot write in, for real: nothing in it, and a folder of
// another DuckDB version in it.
func TestChartSpatial_aReadOnlyFolder(t *testing.T) {
	if os.Geteuid() == 0 {
		if os.Getenv("CI") != "" {
			t.Fatal("run by root, who writes anywhere: this test must not be skipped in CI")
		}
		t.Skip("root writes anywhere")
	}
	raw, gz := fakeExtension(t)
	for name, prep := range map[string]func(string){"empty": func(string) {}, "another version": put(t, "v1.0.0", raw)} {
		t.Run(name, func(t *testing.T) {
			r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, prep: func(vol string) {
				prep(vol)
				mustDo(t, os.Chmod(vol, 0o555))
				t.Cleanup(func() { os.Chmod(vol, 0o755) })
			}})
			if got, want := r.lastLine(t), spatialLast+"warning: user 999, which this step runs as, cannot write in the folder "+r.vol+" (the words are above), so DuckDB's spatial extension was not added. "+spatialRuns+" Every start ends the same way until it can: on the state volume that is the folder dbtrail-duckdb; give it to user 999, then delete the pod."; got != want || r.exit != 0 {
				t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
			}
		})
	}
}

// The script's own wget command, run by the machine's wget against a server
// here: the other tests' wget is a stand-in that takes any option.
func TestChartSpatial_aRealWget(t *testing.T) {
	if _, err := exec.LookPath("wget"); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatal("no wget here: this test must not be skipped in CI")
		}
		t.Skip("no wget here")
	}
	raw, gz := fakeExtension(t)
	const path = "/v9.9.9/linux_amd64/spatial.duckdb_extension.gz"
	cut := func(w http.ResponseWriter) {
		w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
		w.Header().Set("Accept-Ranges", "bytes")
		w.Write(gz[:len(gz)/2])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	var ranged atomic.Value // the Range header of the last request
	for _, tc := range []struct {
		name     string
		serve    func(w http.ResponseWriter, r *http.Request, n int32)
		want     string // %URL% is the file's
		requests int32
	}{
		{"served", func(w http.ResponseWriter, _ *http.Request, _ int32) { w.Write(gz) }, "", 1},
		{"redirected", func(w http.ResponseWriter, r *http.Request, _ int32) {
			if r.URL.Path == path {
				http.Redirect(w, r, "/elsewhere.gz", http.StatusFound)
				return
			}
			w.Write(gz)
		}, "", 2},
		{"cut once", func(w http.ResponseWriter, r *http.Request, n int32) {
			if n == 1 {
				cut(w)
			}
			// wget asks for the rest, and gets it with a 206.
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(gz))
		}, "", 2},
		{"404", func(w http.ResponseWriter, r *http.Request, _ int32) { http.NotFound(w, r) },
			"warning: DuckDB's extension repository answered %URL% with an error (wget's words are above), so DuckDB's spatial extension was not added. " + spatialRuns + " " + chartAgain, 1},
		{"always cut", func(w http.ResponseWriter, _ *http.Request, _ int32) { cut(w) },
			"warning: could not download %URL% (wget's words are above; no way out of the cluster, or a connection cut short), so DuckDB's spatial extension was not added. " + spatialRuns + " " + chartAgain, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var n atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ranged.Store(r.Header.Get("Range"))
				tc.serve(w, r, n.Add(1))
			}))
			defer srv.Close()
			r := runSpatial(t, sha(raw), spatialEnv{chart: true, base: srv.URL})
			want := tc.want
			if want == "" {
				want = "DuckDB v9.9.9's build for linux_amd64 added, from " + srv.URL + ", checked against its SHA-256."
			}
			want = spatialLast + strings.ReplaceAll(want, "%URL%", srv.URL+path)
			if got := r.lastLine(t); got != want || r.exit != 0 {
				t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
			}
			if b, _ := os.ReadFile(extPath(r.vol, fakeEngine, "linux_amd64")); bytes.Equal(b, raw) != (tc.want == "") {
				t.Errorf("the extension in place: %d bytes", len(b))
			}
			if want := "bytes=" + strconv.Itoa(len(gz)/2) + "-"; tc.name == "cut once" && ranged.Load() != want {
				t.Errorf("the second request asked for %q, want %q", ranged.Load(), want)
			}
			if got := n.Load(); got != tc.requests {
				t.Errorf("%d requests, want %d", got, tc.requests)
			}
			if l := volumeLeftovers(t, r.vol); len(l) != 0 {
				t.Errorf("left behind: %v", l)
			}
		})
	}
	// A server that takes the connection and never answers.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var taken atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			taken.Add(1)
			defer c.Close()
		}
	}()
	base := "http://" + ln.Addr().String()
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, base: base, limit: "3"})
	if got, want := r.lastLine(t), spatialLast+"warning: the download of "+base+path+" was not done in 3 seconds, so DuckDB's spatial extension was not added. "+spatialRuns+" "+chartAgain; got != want || r.exit != 0 {
		t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
	}
	if taken.Load() != 1 {
		t.Errorf("%d connections, want 1", taken.Load())
	}
}

// stopSpatial runs cmd, sends it TERM once wget was started, and returns how
// it ended. The output goes to a file: what the script leaves running, which
// in a container ends with it, would hold a pipe open.
func stopSpatial(t *testing.T, cmd *exec.Cmd, vol, wgetLog string) spatialRun {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "out")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cmd.Stdout, cmd.Stderr = f, f
	mustDo(t, cmd.Start())
	for i := 0; ; i++ {
		if _, err := os.Stat(wgetLog); err == nil {
			break
		}
		if i == 200 {
			cmd.Process.Kill()
			t.Fatal("wget was not started in 10 seconds")
		}
		time.Sleep(50 * time.Millisecond)
	}
	mustDo(t, cmd.Process.Signal(syscall.SIGTERM))
	cmd.Wait()
	b, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the step printed:\n%s", b)
	return spatialRun{out: string(b), vol: vol, wgetLog: wgetLog, exit: cmd.ProcessState.ExitCode()}
}

// A pod deleted during the download does not wait for its end.
func TestChartSpatial_aStoppedPodDoesNotWait(t *testing.T) {
	raw, gz := fakeExtension(t)
	start := time.Now()
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, wgetSleep: "20", stop: true})
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("it took %s to stop", d)
	}
	if got, want := r.lastLine(t), spatialLast+"warning: this pod was stopped before the step was done. "+chartAgain; got != want || r.exit != 0 {
		t.Errorf("exit %d, last line:\n got %s\nwant %s", r.exit, got, want)
	}
	if l := volumeLeftovers(t, r.vol); len(l) != 0 {
		t.Errorf("left behind: %v", l)
	}
}

// A stop signal while the checked file is being moved into place: the last line
// is about the file that is there.
func TestChartSpatial_aStopAtTheEnd(t *testing.T) {
	raw, gz := fakeExtension(t)
	r := runSpatial(t, sha(raw), spatialEnv{chart: true, body: gz, stopAt: "mv"})
	if got := r.lastLine(t); !strings.HasSuffix(got, " added, from https://extensions.duckdb.org, checked against its SHA-256.") || r.exit != 0 {
		t.Errorf("exit %d, last line: %s", r.exit, got)
	}
	if b, _ := os.ReadFile(extPath(r.vol, fakeEngine, "linux_amd64")); !bytes.Equal(b, raw) {
		t.Error("the extension is not in place")
	}
}

// docs/kubernetes.md's commands for a file put there by hand name the newest
// DuckDB the chart has a SHA-256 for, and the folder the chart mounts.
func TestChartSpatial_theDocsCommands(t *testing.T) {
	read := func(p string) string {
		b, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(p)))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	_, section, ok := strings.Cut(read("docs/kubernetes.md"), `<a id="duckdbs-spatial-extension"></a>`)
	section, _, ok2 := strings.Cut(section, "\n**A history store of your own**")
	if !ok || !ok2 {
		t.Fatal("docs/kubernetes.md: the section on DuckDB's spatial extension is not where this test looks")
	}
	version := func(v string) []int {
		var n []int
		for _, p := range strings.Split(strings.TrimPrefix(v, "v"), ".") {
			i, err := strconv.Atoi(p)
			if err != nil {
				t.Fatal(err)
			}
			n = append(n, i)
		}
		return n
	}
	newest := "v0.0.0"
	for k := range scriptFingerprints(t, chartSpatialScript(t), chartSpatialFile) {
		if v, _, _ := strings.Cut(k, " "); slices.Compare(version(v), version(newest)) > 0 {
			newest = v
		}
	}
	found := regexp.MustCompile(`v\d+[._]\d+[._]\d+`).FindAllString(section, -1)
	if len(found) < 4 {
		t.Errorf("only %d DuckDB versions in the section: %v", len(found), found)
	}
	for _, v := range found {
		if strings.ReplaceAll(v, "_", ".") != newest {
			t.Errorf("docs/kubernetes.md says %s, and the newest DuckDB the chart has a SHA-256 for is %s", v, newest)
		}
	}
	helpers := read("deploy/helm/dbtrail/templates/_helpers.tpl")
	m := regexp.MustCompile(`- \{name: state, mountPath: /var/lib/dbtrail-duckdb, subPath: ([a-z-]+)`).FindStringSubmatch(helpers)
	state := regexp.MustCompile(`- \{name: state, mountPath: (/[a-z/]+)\}`).FindStringSubmatch(helpers)
	if m == nil || state == nil {
		t.Fatal("_helpers.tpl: no mount of the state volume, or none of the extension's folder")
	}
	folder := state[1] + "/" + m[1]
	if want := "d=" + folder + "/" + newest + "/linux_amd64\n"; !strings.Contains(section, want) {
		t.Errorf("docs/kubernetes.md does not write to %s", want)
	}
	// A copy cut short leaves a name the step clears at the next start.
	if !strings.Contains(section, `gzip -dc > "$d/.spatial.new" && mv "$d/.spatial.new" "$d/spatial.duckdb_extension"`) {
		t.Error("docs/kubernetes.md does not unpack to a .spatial. name and then move it")
	}
	// The same folder everywhere else it is written out.
	for p, want := range map[string]string{
		// A change to one of these files alone runs this test.
		".github/workflows/ci.yml":                   "              - 'deploy/helm/dbtrail/templates/**'\n              - 'docs/kubernetes.md'\n",
		"deploy/helm/dbtrail/templates/_helpers.tpl": "mkdir -p " + folder + " ||",
		"deploy/helm/dbtrail/templates/server.yaml":  `"BINTRAIL_DUCKDB_EXTENSION_DIR" "` + folder + `"`,
		chartSpatialFile:                             "'rm -rf " + folder + "/v*'",
	} {
		if !strings.Contains(read(p), want) {
			t.Errorf("%s does not have %s", p, want)
		}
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
