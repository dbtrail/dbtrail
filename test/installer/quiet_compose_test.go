package installer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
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

// A failure on the PostgreSQL path names the log and shows none of it: the
// end of the log is Docker's names for the containers, index-mysql among them.
// A failed pull still goes on with the images here; a failed start stops.
func TestInstallerPostgres_aDockerFailureNamesTheLogOnly(t *testing.T) {
	for _, tc := range []struct {
		env      string
		wantFail bool
	}{{"STUB_PULL_FAIL=1", false}, {"STUB_UP_FAIL=1", true}} {
		t.Run(tc.env, func(t *testing.T) {
			r := install(t, "DBTRAIL_FOR=postgres", tc.env)
			if r.failed != tc.wantFail {
				t.Fatalf("failed=%v, want %v:\n%s", r.failed, tc.wantFail, r.out)
			}
			for _, h := range otherDatabaseLines(r.out, r.dir) {
				t.Errorf("a Docker failure on the PostgreSQL path names another database: %q", h)
			}
			for _, h := range dockerOnScreen(r.out) {
				t.Errorf("Docker's line %q is on the screen:\n%s", h, r.out)
			}
			if !strings.Contains(r.out, "What went wrong is at the end of "+filepath.Join(r.dir, "install.log")) {
				t.Errorf("the failure does not name the log:\n%s", r.out)
			}
			if !strings.Contains(installLog(t, r), "index-mysql") {
				t.Errorf("Docker's error is not in the log")
			}
		})
	}
}

// On the MySQL path a failure shows the end of the log, Docker's error
// included, since there its names say nothing out of place.
func TestInstaller_aDockerFailureShowsTheEndOfTheLog(t *testing.T) {
	for _, tc := range []struct{ env, line string }{
		{"STUB_PULL_FAIL=1", "manifest unknown"},
		{"STUB_UP_FAIL=1", "dbtrail-index-mysql-1 is unhealthy"},
	} {
		t.Run(tc.env, func(t *testing.T) {
			r := install(t, tc.env)
			if !strings.Contains(r.out, "The last lines of "+filepath.Join(r.dir, "install.log")) || !strings.Contains(r.out, tc.line) {
				t.Errorf("the failure does not show the end of the log with %q:\n%s", tc.line, r.out)
			}
		})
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
