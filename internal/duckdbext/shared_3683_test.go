package duckdbext

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The tests of this package that expect the home folder must not depend on
// whether the machine running them has a /var/lib/dbtrail-duckdb: none is
// looked for unless a test names one.
func TestMain(m *testing.M) {
	SetSystemDir("")
	os.Exit(m.Run())
}

// useShared makes dir the shared folder for this test, with a home folder
// of its own and no override.
func useShared(t *testing.T, dir string) (home string) {
	t.Helper()
	prev := SetSystemDir(dir)
	t.Cleanup(func() { SetSystemDir(prev) })
	home = t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv(DirEnv, "")
	os.Unsetenv(DirEnv)
	return home
}

func TestSharedFolderDefault(t *testing.T) {
	want := ""
	if runtime.GOOS == "linux" {
		want = SystemDir
	}
	if got := defaultSystemDir(); got != want {
		t.Errorf("on %s the shared folder is %q, want %q", runtime.GOOS, got, want)
	}
	if SystemDir != "/var/lib/dbtrail-duckdb" {
		t.Errorf("SystemDir is %s; install-server.sh fills /var/lib/dbtrail-duckdb", SystemDir)
	}
}

// BaseDir's order: the override, then the shared folder when it is there,
// then the home folder.
func TestSharedFolderOrder(t *testing.T) {
	root := t.TempDir()
	shared := filepath.Join(root, "dbtrail-duckdb")
	if err := os.Mkdir(shared, 0o755); err != nil {
		t.Fatal(err)
	}
	asShared := "the shared folder " + shared

	t.Run("it exists", func(t *testing.T) {
		useShared(t, shared)
		d, from, err := BaseDir("")
		if err != nil || d != shared || from != asShared {
			t.Fatalf("BaseDir = %q, %q, %v; want %s from %q", d, from, err, shared, asShared)
		}
	})
	t.Run("the override comes first", func(t *testing.T) {
		useShared(t, shared)
		own := t.TempDir()
		t.Setenv(DirEnv, own)
		if d, from, err := BaseDir(""); err != nil || d != own || from != envOrigin {
			t.Fatalf("BaseDir = %q, %q, %v; want %s", d, from, err, own)
		}
		if d, from, _ := BaseDir("line 4 of /etc/dbtrail/dbtrail.cnf (duckdb-extension-dir)"); d != own || !strings.HasPrefix(from, "line 4") {
			t.Fatalf("from the option file: %q, %q", d, from)
		}
	})
	t.Run("an empty line of the option file is still refused", func(t *testing.T) {
		useShared(t, shared)
		t.Setenv(DirEnv, "")
		_, from, err := BaseDir("line 4 of /etc/dbtrail/dbtrail.cnf (duckdb-extension-dir)")
		if err == nil || !strings.HasPrefix(from, "line 4") {
			t.Fatalf("BaseDir = %q, %v; want the empty line refused", from, err)
		}
	})
	t.Run("not there", func(t *testing.T) {
		home := useShared(t, filepath.Join(root, "nothing"))
		if d, from, err := BaseDir(""); err != nil || d != filepath.Join(home, ".duckdb", "extensions") || from != FromHome {
			t.Fatalf("BaseDir = %q, %q, %v; want the home folder", d, from, err)
		}
	})
	t.Run("a file in its place", func(t *testing.T) {
		f := filepath.Join(root, "a-file")
		os.WriteFile(f, []byte("x"), 0o644)
		home := useShared(t, f)
		if d, from, _ := BaseDir(""); d != filepath.Join(home, ".duckdb", "extensions") || from != FromHome {
			t.Fatalf("BaseDir = %q, %q; want the home folder", d, from)
		}
	})
	// The installer refuses a link there, so the reader does not use one:
	// the two never disagree about which folder is the shared one.
	t.Run("a link to a folder", func(t *testing.T) {
		l := filepath.Join(root, "link")
		if err := os.Symlink(shared, l); err != nil {
			t.Fatal(err)
		}
		home := useShared(t, l)
		if d, from, _ := BaseDir(""); d != filepath.Join(home, ".duckdb", "extensions") || from != FromHome {
			t.Fatalf("BaseDir = %q, %q; want the home folder, not the link", d, from)
		}
	})
	t.Run("HOME moved to a temporary folder", func(t *testing.T) {
		home := useShared(t, shared)
		NoteHomeMoved("/home/x", home)
		t.Cleanup(func() { NoteHomeMoved("", "") })
		if d, _, err := BaseDir(""); err != nil || d != shared {
			t.Fatalf("BaseDir = %q, %v; want the shared folder, which a moved HOME does not change", d, err)
		}
	})
	t.Run("HOME unset", func(t *testing.T) {
		useShared(t, shared)
		t.Setenv("HOME", "")
		if d, _, err := BaseDir(""); err != nil || d != shared {
			t.Fatalf("BaseDir = %q, %v; want the shared folder", d, err)
		}
	})
	t.Run("made while the process runs", func(t *testing.T) {
		later := filepath.Join(root, "later")
		home := useShared(t, later)
		if d, _, _ := BaseDir(""); d != filepath.Join(home, ".duckdb", "extensions") {
			t.Fatalf("before: %q", d)
		}
		if err := os.Mkdir(later, 0o755); err != nil {
			t.Fatal(err)
		}
		if d, _, _ := BaseDir(""); d != later {
			t.Fatalf("after the folder was made: %q, want %s with no restart", d, later)
		}
	})
}

func TestSharedFolderProbe(t *testing.T) {
	shared := filepath.Join(t.TempDir(), "dbtrail-duckdb")
	os.Mkdir(shared, 0o755)
	useShared(t, shared)
	p := filepath.Join(shared, "v1.5.6", "linux_arm64", "spatial.duckdb_extension")

	r := Probe("spatial", Options{Engine: arm})
	want := "not installed: looked for " + p + "; DBTrail puts the build for DuckDB v1.5.6 on linux_arm64 in this folder only when it knows that DuckDB version, and not with DBTRAIL_SKIP_SPATIAL=1. Without Docker, its installer does, for the programs of its packages, in /usr/bin; if its step \"Adding DuckDB's spatial extension\" said to run the installer again (no network, a full disk), doing that adds the file. With Docker Compose, the stack's duckdb-spatial service does, for its image, each time the stack starts, and it may still be downloading: docker compose logs duckdb-spatial says how its last run ended, and docker compose up duckdb-spatial runs it again. On Kubernetes, the Helm chart's duckdb-spatial step does, each time the pod with the web interface starts: kubectl logs dbtrail-0 -c duckdb-spatial says how it ended (dbtrail is the release's name; add -n and its namespace). With duckdbSpatial.download set to false that step does not exist, and the file is put there by hand: docs/kubernetes.md, DuckDB's spatial extension, has the commands; folder from the shared folder " + shared
	if r.State != StateMissing || r.Summary() != want {
		t.Errorf("missing:\n got %s\nwant %s", r.Summary(), want)
	}
	t.Logf("doctor and status say: %s", r.Summary())

	extFile(t, p, 4096, "4", "linux_arm64", "v1.5.6", "CPP")
	r = Probe("spatial", Options{Engine: arm})
	if r.State != StateFound || r.Summary() != "found at "+p+"; folder from the shared folder "+shared {
		t.Errorf("found: %s", r.Summary())
	}
	t.Logf("doctor and status say: %s", r.Summary())
}

// A shared folder this user may not look into is used, and the probe says
// which folder keeps the user out, instead of quietly looking in HOME.
func TestSharedFolderOutOfReach(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every folder, so no folder can keep it out")
	}
	closed := filepath.Join(t.TempDir(), "closed")
	shared := filepath.Join(closed, "dbtrail-duckdb")
	os.MkdirAll(shared, 0o755)
	os.Chmod(closed, 0o000)
	t.Cleanup(func() { os.Chmod(closed, 0o755) })
	useShared(t, shared)
	r := Probe("spatial", Options{Engine: arm})
	if r.State != StateUnreadable || !strings.Contains(r.Reason, "the folder "+closed+" does not let this user in") {
		t.Errorf("Probe = %+v", r)
	}
}

// The shared folder, once it is there, is where the file is looked for even
// when it holds nothing for this engine and the home folder has the file:
// it is where the installer would put it, and one place to look is easier
// to explain than two. Deliberate, so pinned.
func TestSharedFolderWinsWhenEmpty(t *testing.T) {
	shared := filepath.Join(t.TempDir(), "dbtrail-duckdb")
	os.Mkdir(shared, 0o755)
	home := useShared(t, shared)
	extFile(t, filepath.Join(home, ".duckdb", "extensions", "v1.5.6", "linux_arm64", "spatial.duckdb_extension"), 4096, "4", "linux_arm64", "v1.5.6", "CPP")
	r := Probe("spatial", Options{Engine: arm})
	if r.State != StateMissing || r.From != "the shared folder "+shared {
		t.Errorf("Probe = %s; want missing from the shared folder", r.Summary())
	}
}

// A link or a file where the shared folder goes is not used, and when the
// file is then missing from the home folder the probe says why that folder
// was not the shared one.
func TestSharedFolderIgnoredIsSaid(t *testing.T) {
	root := t.TempDir()
	real := filepath.Join(root, "real")
	os.Mkdir(real, 0o755)
	link := filepath.Join(root, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "file")
	os.WriteFile(file, []byte("x"), 0o644)
	for dir, why := range map[string]string{link: link + " is a link, so it was not used", file: file + " is not a folder, so it was not used"} {
		useShared(t, dir)
		r := Probe("spatial", Options{Engine: arm})
		if r.State != StateMissing || r.From != FromHome || r.Reason != why {
			t.Errorf("Probe = %+v; want missing from HOME because %q", r, why)
		}
		t.Logf("doctor and status say: %s", r.Summary())
	}
}
