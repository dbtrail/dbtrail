package installer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// installFrom runs script with the person's shell in cwd (PWD says so, as a
// shell would) and the stack in stackDir, or in the default ./dbtrail when
// stackDir is empty. It returns the run with dir set to where the stack is.
func installFrom(t *testing.T, script, cwd, stackDir string, env ...string) run {
	t.Helper()
	cmd, _, log, _ := installerCmd(t, script, nil, env...)
	var kept []string
	for _, e := range cmd.Env {
		if !strings.HasPrefix(e, "DBTRAIL_DIR=") && !strings.HasPrefix(e, "PWD=") {
			kept = append(kept, e)
		}
	}
	kept = append(kept, "PWD="+cwd)
	if stackDir != "" {
		kept = append(kept, "DBTRAIL_DIR="+stackDir)
	}
	cmd.Env = kept
	cmd.Dir = cwd
	out, err := cmd.CombinedOutput()
	calls, _ := os.ReadFile(log)
	dir := stackDir
	if dir == "" {
		dir = "./dbtrail"
	}
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(cwd, dir)
	}
	return run{out: string(out), failed: err != nil, dir: dir, upCalls: strings.Count(string(calls), "compose up"), calls: string(calls)}
}

// The steps say ./dbtrail, as the quickstart guide types it in the stack's
// folder (and the program's own messages since #3518). `curl ... | sh` runs
// in a shell of its own, so the person's shell stays where it was: when that
// is not the stack's folder, the sentence before the steps says how to get
// there, `cd` and the folder relative to the shell's when the stack hangs
// from it (the guide's `cd dbtrail`), its full path otherwise. The link line
// keeps the full path in every case: a link to ./dbtrail points nowhere.
func TestInstaller_stepsSayDotSlashAndHowToGetThere(t *testing.T) {
	type tc struct {
		name string
		// setup makes the folders under tmp and returns the shell's folder,
		// DBTRAIL_DIR ("" = not set), and the way to the stack the sentence
		// must name ("" = no way: the shell is already there).
		setup func(t *testing.T, tmp string) (cwd, stackDir, way string)
	}
	mkdir := func(t *testing.T, p string) string {
		t.Helper()
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, c := range []tc{
		{"the guide: the default folder, from the folder above it", func(t *testing.T, tmp string) (string, string, string) {
			return tmp, "", "cd dbtrail"
		}},
		{"already in the stack's folder", func(t *testing.T, tmp string) (string, string, string) {
			return mkdir(t, filepath.Join(tmp, "here")), ".", ""
		}},
		{"a folder further down", func(t *testing.T, tmp string) (string, string, string) {
			return tmp, "a/b", "cd a/b"
		}},
		{"a folder further down, with a space and a quote", func(t *testing.T, tmp string) (string, string, string) {
			return tmp, "it's here", `cd "it's here"`
		}},
		{"a folder whose name starts with a dash", func(t *testing.T, tmp string) (string, string, string) {
			return tmp, "./-x", "cd ./-x"
		}},
		{"a folder beside the shell's", func(t *testing.T, tmp string) (string, string, string) {
			return mkdir(t, filepath.Join(tmp, "w")), "../s", "cd " + filepath.Join(tmp, "s")
		}},
		{"a folder whose name starts with the shell's", func(t *testing.T, tmp string) (string, string, string) {
			return mkdir(t, filepath.Join(tmp, "a")), filepath.Join(tmp, "ab"), "cd " + filepath.Join(tmp, "ab")
		}},
		{"an absolute path elsewhere", func(t *testing.T, tmp string) (string, string, string) {
			return mkdir(t, filepath.Join(tmp, "home")), filepath.Join(tmp, "opt", "dbtrail"), "cd " + filepath.Join(tmp, "opt", "dbtrail")
		}},
		{"from the root folder", func(t *testing.T, tmp string) (string, string, string) {
			return "/", filepath.Join(tmp, "s"), "cd " + filepath.Join(tmp, "s")
		}},
		{"the shell in a linked folder, the stack named by the real path below it", func(t *testing.T, tmp string) (string, string, string) {
			real := mkdir(t, filepath.Join(tmp, "real"))
			link := filepath.Join(tmp, "link")
			if err := os.Symlink(real, link); err != nil {
				t.Fatal(err)
			}
			return link, filepath.Join(real, "dbtrail"), "cd dbtrail"
		}},
		{"the shell in a linked folder that is the stack's", func(t *testing.T, tmp string) (string, string, string) {
			real := mkdir(t, filepath.Join(tmp, "real"))
			link := filepath.Join(tmp, "link")
			if err := os.Symlink(real, link); err != nil {
				t.Fatal(err)
			}
			return link, real, ""
		}},
	} {
		for _, script := range []string{"install.sh", "install-postgres.sh"} {
			t.Run(c.name+"/"+script, func(t *testing.T) {
				tmp, err := filepath.EvalSymlinks(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				cwd, stackDir, way := c.setup(t, tmp)
				var env []string
				opening := "Connect your MySQL server. "
				if script == "install-postgres.sh" {
					root, err := filepath.Abs(filepath.Join("..", ".."))
					if err != nil {
						t.Fatal(err)
					}
					env = append(env, "DBTRAIL_INSTALLER="+filepath.Join(root, "install.sh"))
					opening = "Connect your PostgreSQL. "
				}
				r := installFrom(t, script, cwd, stackDir, env...)
				if r.failed || !isUp(r.out) {
					t.Fatalf("install failed:\n%s", r.out)
				}
				want := opening + "Copy and paste each command:\n"
				if way != "" {
					want = opening + "In DBTrail's folder (" + way + "), copy and paste each command:\n"
				}
				if !strings.Contains(r.out, want) {
					t.Errorf("the steps do not open with %q:\n%s", want, r.out)
				}
				if way == "" && strings.Contains(r.out, "In DBTrail's folder") {
					t.Errorf("the shell is in the stack's folder, yet the end text says to go there:\n%s", r.out)
				}
				if !strings.Contains(r.out, "\n       ./dbtrail snapshot run <") {
					t.Errorf("the steps do not say ./dbtrail:\n%s", r.out)
				}
				// No step names the command by any other path.
				for _, line := range strings.Split(r.out, "\n") {
					if strings.Contains(line, "/dbtrail ") && !strings.Contains(line, "./dbtrail ") && !strings.Contains(line, "/usr/local/bin/dbtrail") {
						t.Errorf("a line names the command by its path: %q", line)
					}
				}
				link := "To type just dbtrail, link it once: sudo ln -s \""
				i := strings.Index(r.out, link)
				if i < 0 {
					t.Fatalf("no link line:\n%s", r.out)
				}
				target, _, _ := strings.Cut(r.out[i+len(link):], "\"")
				if !filepath.IsAbs(target) || filepath.Base(target) != "dbtrail" {
					t.Errorf("the link line does not name the command by its full path: %q", target)
				}
				got, err := filepath.EvalSymlinks(filepath.Dir(target))
				if err != nil {
					t.Fatalf("the link line names a folder that is not there: %q: %v", target, err)
				}
				wantDir, _ := filepath.EvalSymlinks(r.dir)
				if got != wantDir {
					t.Errorf("the link line names %q, the stack is in %q", got, wantDir)
				}
				if script == "install-postgres.sh" {
					for _, h := range otherDatabaseLines(r.out, r.dir) {
						t.Errorf("the install for PostgreSQL names another database: %q", h)
					}
				}
			})
		}
	}
}
