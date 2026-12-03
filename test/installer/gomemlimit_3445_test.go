package installer

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// #3445: install-server.sh gives the capture service and the PostgreSQL port
// a Go memory limit each (GOMEMLIMIT), a fifth and a quarter of the machine,
// in a drop-in per service: the two read one settings file, so a line there
// would give both the same limit. Only an installation for PostgreSQL gets
// them; a MySQL one is left as it was.

const (
	consoleGoMem  = "etc/systemd/system/bintrail-console.service.d/go-memory.conf"
	pgRouterGoMem = "etc/systemd/system/bintrail-pg-router.service.d/go-memory.conf"
)

func goMemLimitOf(t *testing.T, r serverRun, path string) string {
	t.Helper()
	for _, line := range strings.Split(r.file(t, path), "\n") {
		if v, ok := strings.CutPrefix(line, "Environment=GOMEMLIMIT="); ok {
			return v
		}
	}
	t.Fatalf("%s has no Environment=GOMEMLIMIT= line:\n%s", path, r.file(t, path))
	return ""
}

func TestServerInstaller_goMemoryLimitsFollowTheMachine(t *testing.T) {
	for _, c := range []struct {
		mem               uint64
		console, pgRouter string
	}{
		{16 * gib, "3276MiB", "4096MiB"},
		{8 * gib, "1638MiB", "2048MiB"},
		{7868 * mib, "1573MiB", "1967MiB"},
		{4 * gib, "819MiB", "1024MiB"},
		// Below the floor, 512 MiB each.
		{2 * gib, "512MiB", "512MiB"},
		{900 * mib, "512MiB", "512MiB"},
		{256 * gib, "52428MiB", "65536MiB"},
	} {
		t.Run(strconv.FormatUint(c.mem, 10), func(t *testing.T) {
			root := newServerRoot(t)
			setMem(t, root, c.mem)
			r := mustInstall(t, root, "DBTRAIL_FOR=postgres")
			if got := goMemLimitOf(t, r, consoleGoMem); got != c.console {
				t.Errorf("console: GOMEMLIMIT=%s, want %s", got, c.console)
			}
			if got := goMemLimitOf(t, r, pgRouterGoMem); got != c.pgRouter {
				t.Errorf("PostgreSQL port: GOMEMLIMIT=%s, want %s", got, c.pgRouter)
			}
			for _, p := range []string{consoleGoMem, pgRouterGoMem} {
				if !strings.Contains(r.file(t, p), "\n[Service]\n") {
					t.Errorf("%s is not a [Service] drop-in:\n%s", p, r.file(t, p))
				}
				if m := r.mode(t, p); m != 0o644 {
					t.Errorf("%s mode %o, want 644", p, m)
				}
			}
			want := "Go memory limits: " + c.console + " for capture and the web interface, " + c.pgRouter + " for the PostgreSQL port"
			if !strings.Contains(r.out, want) {
				t.Errorf("the installer does not say %q:\n%s", want, r.out)
			}
			// The package started the port before the limit existed.
			if !strings.Contains(r.calls, "systemctl try-restart bintrail-pg-router.service\n") {
				t.Errorf("the PostgreSQL port was not started again on its limit:\n%s", r.calls)
			}
			if !strings.Contains(r.calls, "systemctl restart bintrail-console.service\n") {
				t.Errorf("the console was not started again on its limit:\n%s", r.calls)
			}
			// The limit is in place before the services start again on it.
			reload := strings.Index(r.calls, "systemctl daemon-reload\n")
			if i := strings.Index(r.calls, "systemctl try-restart bintrail-pg-router.service\n"); reload < 0 || i < reload {
				t.Errorf("the port started again before systemd read its drop-in:\n%s", r.calls)
			}
		})
	}
}

// A machine whose memory cannot be read gets no limit, and no line saying one.
func TestServerInstaller_noGoMemoryLimitWithoutTheMemory(t *testing.T) {
	for name, meminfo := range map[string]string{
		"missing": "",
		"zero":    "MemTotal:       0 kB\n",
		"garbage": "MemTotal:       lots kB\n",
		"absent":  "MemFree:        1000 kB\n",
	} {
		t.Run(name, func(t *testing.T) {
			root := newServerRoot(t)
			p := filepath.Join(root, "proc/meminfo")
			if meminfo == "" {
				os.Remove(p)
			} else {
				putFile(t, p, meminfo)
			}
			r := mustInstall(t, root, "DBTRAIL_FOR=postgres", "INDEX_DSN=app:s3cret@tcp(db.example.com:3306)/bintrail_index")
			for _, f := range []string{consoleGoMem, pgRouterGoMem} {
				if r.exists(f) {
					t.Errorf("%s written for a machine of unknown memory:\n%s", f, r.file(t, f))
				}
			}
			if strings.Contains(r.out, "Go memory limits") {
				t.Errorf("a limit was named:\n%s", r.out)
			}
			if strings.Contains(r.calls, "try-restart") {
				t.Errorf("a service was started again for nothing:\n%s", r.calls)
			}
		})
	}
}

// A re-run on the same machine changes nothing and starts nothing again; one
// after the memory changed writes the new limits and starts both again.
func TestServerInstaller_goMemoryReRun(t *testing.T) {
	root := newServerRoot(t)
	setMem(t, root, 16*gib)
	mustInstall(t, root, "DBTRAIL_FOR=postgres")
	r := mustInstall(t, root, "DBTRAIL_FOR=postgres")
	if strings.Contains(r.calls, "systemctl restart") || strings.Contains(r.calls, "try-restart") {
		t.Errorf("a re-run with nothing changed started a service again:\n%s", r.calls)
	}
	if got := goMemLimitOf(t, r, pgRouterGoMem); got != "4096MiB" {
		t.Errorf("re-run: PostgreSQL port GOMEMLIMIT=%s, want 4096MiB", got)
	}
	setMem(t, root, 32*gib)
	r = mustInstall(t, root, "DBTRAIL_FOR=postgres")
	if got := goMemLimitOf(t, r, consoleGoMem); got != "6553MiB" {
		t.Errorf("after the memory grew: console GOMEMLIMIT=%s, want 6553MiB", got)
	}
	for _, want := range []string{"systemctl try-restart bintrail-pg-router.service\n", "systemctl restart bintrail-console.service\n"} {
		if !strings.Contains(r.calls, want) {
			t.Errorf("after the memory grew, no %q:\n%s", want, r.calls)
		}
	}
}

// A MySQL installation gets no limit: its behaviour is unchanged. A drop-in
// an earlier PostgreSQL run wrote is removed, and the services start again
// without it; nothing else in those folders is touched.
func TestServerInstaller_mySQLGetsNoGoMemoryLimit(t *testing.T) {
	root := newServerRoot(t)
	r := mustInstall(t, root)
	for _, f := range []string{consoleGoMem, pgRouterGoMem} {
		if r.exists(f) {
			t.Errorf("a MySQL installation got %s", f)
		}
	}
	if strings.Contains(r.out, "Go memory limits") || strings.Contains(r.calls, "try-restart") {
		t.Errorf("a MySQL installation was given a Go memory limit:\n%s\n%s", r.out, r.calls)
	}

	root = newServerRoot(t)
	mustInstall(t, root, "DBTRAIL_FOR=postgres")
	own := filepath.Join(root, "etc/systemd/system/bintrail-pg-router.service.d/override.conf")
	putFile(t, own, "[Service]\nMemoryMax=8G\n")
	r = mustInstall(t, root)
	for _, f := range []string{consoleGoMem, pgRouterGoMem} {
		if r.exists(f) {
			t.Errorf("a MySQL re-run left %s", f)
		}
	}
	if !r.exists("etc/systemd/system/bintrail-pg-router.service.d/override.conf") {
		t.Errorf("the operator's own drop-in was removed")
	}
	if !r.exists("etc/systemd/system/bintrail-console.service.d/history-store.conf") {
		t.Errorf("the history store's drop-in was removed")
	}
	for _, want := range []string{"systemctl try-restart bintrail-pg-router.service\n", "systemctl restart bintrail-console.service\n"} {
		if !strings.Contains(r.calls, want) {
			t.Errorf("the services were not started again without their limit, no %q:\n%s", want, r.calls)
		}
	}
}
