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
		// One apt-get call installs the two files, each by its path.
		var line string
		for _, l := range strings.Split(r.calls, "\n") {
			if strings.HasPrefix(l, "apt-get install -y -q "+root+"/var/tmp/") {
				line = l
			}
		}
		if !strings.Contains(line, "/bintrail_0.130.0_linux_amd64.deb ") || !strings.HasSuffix(line, "/bintrail-console_0.130.0_linux_amd64.deb") {
			t.Errorf("apt-get did not install the two packages in one call: %q\n%s", line, r.calls)
		}
		if !strings.Contains(r.out, "bintrail-console and bintrail (the Iceberg export) 0.130.0, checked against the release's checksums.txt") {
			t.Errorf("the step does not say what it installed:\n%s", r.out)
		}
	})

	t.Run("rpm", func(t *testing.T) {
		root := newAL2023Root(t)
		r := mustInstall(t, root, alEnv(t, "x86_64")...)
		var line string
		for _, l := range strings.Split(r.calls, "\n") {
			if strings.HasPrefix(l, "rpm -U --oldpackage --replacepkgs ") && strings.Contains(l, "bintrail") {
				line = l
			}
		}
		if !strings.Contains(line, "/bintrail_0.130.0_linux_amd64.rpm ") || !strings.HasSuffix(line, "/bintrail-console_0.130.0_linux_amd64.rpm") {
			t.Errorf("rpm did not install the two packages in one call: %q\n%s", line, r.calls)
		}
		// A re-run of the same release installs neither again.
		again := mustInstall(t, root, alEnv(t, "x86_64")...)
		if strings.Contains(again.calls, "rpm -U") {
			t.Errorf("a re-run installed a package again:\n%s", again.calls)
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
