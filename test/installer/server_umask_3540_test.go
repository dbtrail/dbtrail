package installer

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// #3540: under a root umask of 077 the history store's programs were unpacked
// into a folder its own account could not enter, so it never started; and the
// re-run refused the data directory the failed run had left, as nothing
// recorded it. What the installer makes now takes the same modes whatever the
// caller's umask, the files with a secret stay root only, and the history
// store is recorded before its first start, so a re-run continues.

// hsModes are the modes a run must leave, whatever its umask.
var hsModes = map[string]os.FileMode{
	"opt/dbtrail-history":                                              0o755,
	"opt/dbtrail-history/8.4.9":                                        0o755,
	"opt/dbtrail-history/8.4.9/bin":                                    0o755,
	"opt/dbtrail-history/8.4.9/bin/mysqld":                             0o755,
	"opt/dbtrail-history/8.4.9/lib/compat":                             0o755,
	"etc/dbtrail-history":                                              0o755,
	"etc/dbtrail-history/my.cnf":                                       0o644,
	"etc/dbtrail-history/state":                                        0o644,
	"etc/systemd/system/dbtrail-history.service":                       0o644,
	"etc/systemd/system/bintrail-console.service.d/history-store.conf": 0o644,
	// Secrets: root only.
	"etc/dbtrail-history/client.cnf":    0o600,
	"etc/bintrail/bintrail-console.env": 0o600,
	"var/log/dbtrail-install.log":       0o600,
	"var/lib/dbtrail-history":           0o750,
}

func checkModes(t *testing.T, r serverRun) {
	t.Helper()
	for p, want := range hsModes {
		if got := r.mode(t, p); got != want {
			t.Errorf("%s is %o, want %o", p, got, want)
		}
	}
}

func TestServerInstaller_aStrictUmaskStillLeavesARunnableHistoryStore(t *testing.T) {
	for _, u := range []string{"077", "027", "022"} {
		t.Run(u, func(t *testing.T) {
			checkModes(t, mustInstall(t, newServerRoot(t), "UMASK="+u))
		})
	}
}

// A folder an earlier run unpacked under a strict umask is mended by a re-run.
func TestServerInstaller_aReRunMendsProgramsUnpackedUnderAStrictUmask(t *testing.T) {
	root := newServerRoot(t)
	mustInstall(t, root)
	for _, p := range []string{"opt/dbtrail-history/8.4.9", "opt/dbtrail-history/8.4.9/bin/mysqld"} {
		if err := os.Chmod(filepath.Join(root, p), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	checkModes(t, mustInstall(t, root, "UMASK=077"))
}

// The history store did not answer on its first start: the re-run knows the
// data directory is its own and continues, giving DBTrail's account a new
// password, as the settings file did not name the history store yet.
func TestServerInstaller_aFirstStartThatDidNotAnswerContinuesOnReRun(t *testing.T) {
	root := newServerRoot(t)
	first := installServer(t, root, "STUB_STORE_DOWN=1")
	if !first.failed || !strings.Contains(first.out, "the history store did not answer within 3 minutes") ||
		!strings.Contains(first.out, "Once the cause is fixed, run the installer again: it continues from here.") {
		t.Fatalf("the failure does not say a re-run continues:\n%s", first.out)
	}
	if !first.exists("etc/dbtrail-history/state") {
		t.Fatalf("the history store was not recorded before its first start")
	}
	if dsnRE.MatchString(first.file(t, "etc/bintrail/bintrail-console.env")) {
		t.Errorf("DBTrail was pointed at a history store that did not answer")
	}
	r := mustInstall(t, root)
	if strings.Contains(r.out, "no record of") || strings.Contains(r.calls, "--initialize") {
		t.Errorf("the re-run refused or initialised again:\n%s\n%s", r.out, r.calls)
	}
	if !strings.Contains(r.calls, "ALTER USER 'dbtrail'@'127.0.0.1' IDENTIFIED BY") {
		t.Errorf("DBTrail's account was not given a new password:\n%s", r.calls)
	}
	if !dsnRE.MatchString(r.file(t, "etc/bintrail/bintrail-console.env")) {
		t.Errorf("the settings file does not name the history store")
	}
	if !regexp.MustCompile(`systemctl restart bintrail-console`).MatchString(r.calls) {
		t.Errorf("the console was not started again on the new setting:\n%s", r.calls)
	}
}

// What an earlier version left after such a failure (its data directory and
// login, no record) is named, with the one folder to remove; a data
// directory with DBTrail's tables in it, or one this installer never made,
// gets the refusal it always had.
func TestServerInstaller_whatAnEarlierFailedRunLeftIsNamed(t *testing.T) {
	const leftMsg = "an earlier run of this installer stopped before the history store first answered"
	for _, c := range []struct {
		name  string
		files []string
		left  bool
	}{
		{"left by an earlier run", []string{"etc/dbtrail-history/client.cnf"}, true},
		{"holding DBTrail's tables", []string{"etc/dbtrail-history/client.cnf", "var/lib/dbtrail-history/bintrail_index/binlog_events.ibd"}, false},
		{"never made here", nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := newServerRoot(t)
			putFile(t, filepath.Join(root, "var/lib/dbtrail-history/ibdata1"), "data\n")
			if err := os.MkdirAll(filepath.Join(root, "var/lib/dbtrail-history/bintrail_index"), 0o750); err != nil {
				t.Fatal(err)
			}
			for _, f := range c.files {
				putFile(t, filepath.Join(root, f), "x\n")
			}
			r := installServer(t, root)
			if !r.failed {
				t.Fatalf("not refused:\n%s", r.out)
			}
			if got := strings.Contains(r.out, leftMsg) && strings.Contains(r.out, "sudo rm -rf "); got != c.left {
				t.Errorf("named as left by an earlier run: %v, want %v:\n%s", got, c.left, r.out)
			}
			if !c.left && !strings.Contains(r.out, "holds files this installer has no record of") {
				t.Errorf("not the refusal it always had:\n%s", r.out)
			}
			if strings.Contains(r.calls, "mysqld") || regexp.MustCompile(`systemctl (enable|start|restart)`).MatchString(r.calls) {
				t.Errorf("the refusal still ran something:\n%s", r.calls)
			}
			if got := r.file(t, "var/lib/dbtrail-history/ibdata1"); got != "data\n" {
				t.Errorf("the folder was changed")
			}
		})
	}
}
