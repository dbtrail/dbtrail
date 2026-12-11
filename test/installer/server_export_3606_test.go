package installer

import (
	"os"
	"strings"
	"testing"
)

// #3606: the installer brings the program `dbtrail export iceberg` runs, the
// bintrail package of the same release, checked against the same
// checksums.txt as bintrail-console. An installation for PostgreSQL servers
// does not download it: the export does not read a PostgreSQL server.

const (
	exportPkgURL3606  = "curl https://github.com/dbtrail/dbtrail/releases/download/v0.130.0/bintrail_0.130.0_linux_"
	consolePkgURL3606 = "curl https://github.com/dbtrail/dbtrail/releases/download/v0.130.0/bintrail-console_0.130.0_linux_"
)

func TestServerInstaller_bringsTheExportProgram3606(t *testing.T) {
	t.Run("apt", func(t *testing.T) {
		root := newServerRoot(t)
		r := mustInstall(t, root)
		for _, want := range []string{exportPkgURL3606 + "amd64.deb\n", consolePkgURL3606 + "amd64.deb\n"} {
			if !strings.Contains(r.calls, want) {
				t.Errorf("no %q in:\n%s", want, r.calls)
			}
		}
		// Each in a call of its own, the services first.
		var lines []string
		for _, l := range strings.Split(r.calls, "\n") {
			if strings.HasPrefix(l, "apt-get install -y -q "+root+"/var/tmp/") {
				lines = append(lines, l[strings.LastIndex(l, "/")+1:])
			}
		}
		if len(lines) != 2 || lines[0] != "bintrail-console_0.130.0_linux_amd64.deb" || lines[1] != "bintrail_0.130.0_linux_amd64.deb" {
			t.Errorf("apt-get did not install bintrail-console, then bintrail: %q\n%s", lines, r.calls)
		}
		if !strings.Contains(r.out, "bintrail-console and bintrail (the Iceberg export) 0.130.0, checked against the release's checksums.txt") {
			t.Errorf("the step does not say what it installed:\n%s", r.out)
		}
	})

	t.Run("rpm", func(t *testing.T) {
		root := newAL2023Root(t)
		r := mustInstall(t, root, alEnv(t, "x86_64")...)
		var lines []string
		for _, l := range strings.Split(r.calls, "\n") {
			if strings.HasPrefix(l, "rpm -U ") && strings.Contains(l, "bintrail") {
				lines = append(lines, l)
			}
		}
		if len(lines) != 2 || !strings.HasSuffix(lines[0], "/bintrail-console_0.130.0_linux_amd64.rpm") || !strings.HasSuffix(lines[1], "/bintrail_0.130.0_linux_amd64.rpm") {
			t.Errorf("rpm did not install bintrail-console, then bintrail: %q\n%s", lines, r.calls)
		}
		// The export program is never moved back to an older version.
		if len(lines) == 2 && strings.Contains(lines[1], "--oldpackage") {
			t.Errorf("rpm may move the bintrail package back: %s", lines[1])
		}
		// A re-run of the same release installs neither again.
		again := mustInstall(t, root, alEnv(t, "x86_64")...)
		if strings.Contains(again.calls, "rpm -U") {
			t.Errorf("a re-run installed a package again:\n%s", again.calls)
		}
	})

	// A bintrail newer than the release, installed by hand: apt and rpm
	// refuse to move it back. DBTrail itself is installed all the same, and
	// the installer says what was left out.
	t.Run("a newer bintrail already here", func(t *testing.T) {
		for _, c := range []struct {
			name string
			run  func() serverRun
		}{
			{"apt", func() serverRun { return mustInstall(t, newServerRoot(t), "STUB_BINTRAIL_NEWER=1") }},
			{"rpm", func() serverRun {
				return mustInstall(t, newAL2023Root(t), alEnv(t, "x86_64", "STUB_BINTRAIL_NEWER=1")...)
			}},
		} {
			r := c.run()
			if !strings.Contains(r.out, "the bintrail package 0.130.0, the program dbtrail export iceberg runs, was not installed") {
				t.Errorf("%s: the installer does not say the export program was left out:\n%s", c.name, r.out)
			}
			// The refusal is expected here and said in the installer's own
			// words: apt's and rpm's stay in the log.
			for _, not := range []string{"Packages were downgraded", "is already installed", "The last lines of"} {
				if strings.Contains(r.out, not) {
					t.Errorf("%s: the installer shows the package tool's own words (%q):\n%s", c.name, not, r.out)
				}
			}
			if !strings.Contains(r.out, "A bintrail package newer than 0.130.0, already on this machine, is the usual reason, and it is left as it is. DBTrail 0.130.0 itself is installed") {
				t.Errorf("%s: the installer does not say why, or that DBTrail is installed:\n%s", c.name, r.out)
			}
			if strings.Contains(r.out, "and bintrail (the Iceberg export)") {
				t.Errorf("%s: the step says it installed the export program:\n%s", c.name, r.out)
			}
			if !strings.Contains(r.out, "bintrail-console 0.130.0, checked against the release's checksums.txt") {
				t.Errorf("%s: the step does not say what it installed:\n%s", c.name, r.out)
			}
		}
	})

	t.Run("an install made before this one gets the program on a re-run", func(t *testing.T) {
		root := newAL2023Root(t)
		mustInstall(t, root, alEnv(t, "x86_64")...)
		// As an older installer left it: the console package alone.
		if err := os.Remove(root + "/var/lib/rpm-stub/bintrail"); err != nil {
			t.Fatal(err)
		}
		r := mustInstall(t, root, alEnv(t, "x86_64")...)
		var lines []string
		for _, l := range strings.Split(r.calls, "\n") {
			if strings.HasPrefix(l, "rpm -U ") && strings.Contains(l, "bintrail") {
				lines = append(lines, l)
			}
		}
		if len(lines) != 1 || !strings.HasSuffix(lines[0], "/bintrail_0.130.0_linux_amd64.rpm") || strings.Contains(lines[0], "bintrail-console_") {
			t.Errorf("want one rpm -U, of the bintrail package alone: %q", lines)
		}
	})

	t.Run("PostgreSQL", func(t *testing.T) {
		for _, c := range []struct {
			name string
			run  func() serverRun
		}{
			{"apt", func() serverRun { return mustInstall(t, newServerRoot(t), "DBTRAIL_FOR=postgres") }},
			{"rpm", func() serverRun {
				return mustInstall(t, newAL2023Root(t), alEnv(t, "x86_64", "DBTRAIL_FOR=postgres")...)
			}},
		} {
			r := c.run()
			if strings.Contains(r.calls, "/bintrail_0.130.0") {
				t.Errorf("%s: an installation for PostgreSQL downloaded or installed the export program:\n%s", c.name, r.calls)
			}
			if !strings.Contains(r.calls, consolePkgURL3606) {
				t.Errorf("%s: bintrail-console was not downloaded:\n%s", c.name, r.calls)
			}
			if strings.Contains(r.out, "Iceberg") {
				t.Errorf("%s: an installation for PostgreSQL names the export:\n%s", c.name, r.out)
			}
		}
	})

	// A release whose checksums.txt does not list the package stops before
	// anything of DBTrail's is installed.
	t.Run("not in checksums.txt", func(t *testing.T) {
		r := installServer(t, newServerRoot(t), "STUB_RELEASE_PKGS=bintrail-console")
		if !r.failed || !strings.Contains(r.out, "the release's checksums.txt does not list bintrail_0.130.0_linux_amd64.deb, so it is not installed.") {
			t.Errorf("a package missing from checksums.txt was not refused:\n%s", r.out)
		}
		for _, l := range strings.Split(r.calls, "\n") {
			if strings.HasPrefix(l, "apt-get install") && strings.Contains(l, "bintrail") {
				t.Errorf("a package was installed all the same: %s", l)
			}
		}
	})
}
