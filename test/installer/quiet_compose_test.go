package installer

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Docker's own lines, as the stand-in Docker prints them: container and
// service names a person installing has no use for, and on the PostgreSQL
// path names of a database that installation does not use (#3319).
var dockerLines = []string{"index-mysql Pulling", "router Pulled", "Container dbtrail-", "manifest unknown", "is unhealthy"}

func dockerOnScreen(out string) []string {
	var hits []string
	for _, l := range dockerLines {
		if strings.Contains(out, l) {
			hits = append(hits, l)
		}
	}
	return hits
}

func installLog(t *testing.T, r run) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(r.dir, "install.log"))
	if err != nil {
		t.Fatalf("no install.log in the stack folder: %v\n%s", err, r.out)
	}
	return string(b)
}

// A good install shows none of Docker's lines on either path: they are in
// install.log, stdout and stderr both, under the command that printed them,
// and the screen says in one line where that log is.
func TestInstaller_dockersMessagesGoToTheLog(t *testing.T) {
	for _, forWhom := range []string{"mysql", "postgres"} {
		t.Run(forWhom, func(t *testing.T) {
			r := install(t, "DBTRAIL_FOR="+forWhom)
			if r.failed || !strings.Contains(r.out, "DBTrail is up.") {
				t.Fatalf("the install did not finish:\n%s", r.out)
			}
			for _, h := range dockerOnScreen(r.out) {
				t.Errorf("Docker's line %q is on the screen:\n%s", h, r.out)
			}
			log := installLog(t, r)
			for _, want := range []string{"$ docker compose pull", "index-mysql Pulling", "router Pulled", "$ docker compose up -d", "Container dbtrail-index-mysql-1  Started", "Container dbtrail-router-1  Started"} {
				if !strings.Contains(log, want) {
					t.Errorf("install.log lacks %q:\n%s", want, log)
				}
			}
			if !strings.Contains(r.out, "Docker's messages go to "+filepath.Join(r.dir, "install.log")) {
				t.Errorf("the screen does not say where Docker's messages went:\n%s", r.out)
			}
		})
	}
}

// A failure names the log and shows none of it, on both paths: the end of
// the log is Docker's words (daemon, the container names, index-mysql among
// them), outside the installer's word list, and on the PostgreSQL path they
// name another database. A failed pull still goes on with the images here;
// a failed start stops.
func TestInstaller_aDockerFailureNamesTheLogOnly(t *testing.T) {
	for _, forWhom := range []string{"mysql", "postgres"} {
		for _, tc := range []struct {
			env, inLog string
			wantFail   bool
		}{{"STUB_PULL_FAIL=1", "manifest unknown", false}, {"STUB_UP_FAIL=1", "dbtrail-index-mysql-1 is unhealthy", true}} {
			t.Run(forWhom+" "+tc.env, func(t *testing.T) {
				r := install(t, "DBTRAIL_FOR="+forWhom, tc.env)
				if r.failed != tc.wantFail {
					t.Fatalf("failed=%v, want %v:\n%s", r.failed, tc.wantFail, r.out)
				}
				if forWhom == "postgres" {
					for _, h := range otherDatabaseLines(r.out, r.dir) {
						t.Errorf("a Docker failure on the PostgreSQL path names another database: %q", h)
					}
				}
				for _, h := range sentenceHits(t, r.out, r.dir) {
					t.Errorf("banned in a sentence the installer prints: %s", h)
				}
				for _, h := range dockerOnScreen(r.out) {
					t.Errorf("Docker's line %q is on the screen:\n%s", h, r.out)
				}
				if !strings.Contains(r.out, "What went wrong is at the end of "+filepath.Join(r.dir, "install.log")) {
					t.Errorf("the failure does not name the log:\n%s", r.out)
				}
				if !strings.Contains(installLog(t, r), tc.inLog) {
					t.Errorf("Docker's error %q is not in the log", tc.inLog)
				}
			})
		}
	}
}

// A second run adds to the log; the first run's lines stay.
func TestInstaller_aRerunAddsToTheLog(t *testing.T) {
	r := installWith(t, func(dir string) {
		if err := os.WriteFile(filepath.Join(dir, "install.log"), []byte("an earlier run\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	})
	if r.failed {
		t.Fatalf("the install failed:\n%s", r.out)
	}
	if log := installLog(t, r); !strings.HasPrefix(log, "an earlier run\n") || !strings.Contains(log, "$ docker compose up -d") {
		t.Errorf("the log of an earlier run was not kept, or this run's not added:\n%s", log)
	}
}

// With Docker's lines off the screen, a slow download or start says it is
// still going, once a second, and no line for a step that ends at once. A
// slow failure still fails. On the PostgreSQL path the lines name no other
// database and keep to the word list.
func TestInstaller_aSlowDockerStepSaysItIsStillGoing(t *testing.T) {
	for _, forWhom := range []string{"mysql", "postgres"} {
		t.Run(forWhom, func(t *testing.T) {
			r := install(t, "DBTRAIL_FOR="+forWhom, "STUB_PULL_SLEEP=3", "STUB_UP_SLEEP=3")
			if r.failed {
				t.Fatalf("the install failed:\n%s", r.out)
			}
			wait := strings.Index(r.out, "==> Waiting for DBTrail")
			for _, want := range []string{"...still downloading (1s)", "...still downloading (2s)", "...still starting (1s)"} {
				if i := strings.Index(r.out, want); i < 0 || i > wait {
					t.Errorf("no %q before the wait for DBTrail:\n%q", want, r.out)
				}
			}
			if forWhom == "postgres" {
				for _, h := range otherDatabaseLines(r.out, r.dir) {
					t.Errorf("names another database: %q", h)
				}
			}
			for _, h := range sentenceHits(t, r.out, r.dir) {
				t.Errorf("banned in a sentence the installer prints: %s", h)
			}
		})
	}
	t.Run("quick", func(t *testing.T) {
		r := install(t)
		if strings.Contains(r.out, "...still downloading") || strings.Contains(r.out[:strings.Index(r.out, "==> Waiting for DBTrail")], "...still starting") {
			t.Errorf("a step that ended at once printed a progress line:\n%q", r.out)
		}
	})
	t.Run("slow failure", func(t *testing.T) {
		r := install(t, "STUB_UP_SLEEP=2", "STUB_UP_FAIL=1")
		if !r.failed || !strings.Contains(r.out, "...still starting (1s)") {
			t.Errorf("a slow failed start: failed=%v\n%q", r.failed, r.out)
		}
	})
}

// Ctrl-C while the images download stops the download too: a command the
// installer starts with & ignores Ctrl-C, so it would otherwise go on alone.
func TestInstaller_ctrlCStopsTheDownload(t *testing.T) {
	cmd, _, log, _ := installerCmd(t, "install.sh", nil, "STUB_PULL_SLEEP=4")
	var out lockedBuf
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for !strings.Contains(out.String(), "...still downloading (1s)") {
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatalf("the download never started:\n%s", out.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = cmd.Process.Signal(os.Interrupt)
	err := cmd.Wait()
	if err == nil {
		t.Errorf("the installer went on after Ctrl-C:\n%s", out.String())
	}
	time.Sleep(5 * time.Second) // past the download's own end
	if calls, _ := os.ReadFile(log); strings.Contains(string(calls), "pull finished") {
		t.Errorf("the download went on after Ctrl-C:\n%s", calls)
	}
	if strings.Contains(out.String(), "==> Starting containers") {
		t.Errorf("the installer started the containers after Ctrl-C:\n%s", out.String())
	}
}

// lockedBuf is the installer's output, written by exec's copying goroutine
// while the test reads it.
type lockedBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}
