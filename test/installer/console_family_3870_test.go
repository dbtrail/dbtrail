package installer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v2"
)

// #3870: an installation for PostgreSQL servers tells the web interface so,
// which until the first server is added has nothing else to go by and opened
// the MySQL connection form. The Docker installer writes CONSOLE_FAMILY to
// .env and the compose file passes it on; install-server.sh writes
// BINTRAIL_CONSOLE_FAMILY to the service's settings file.

func familyLines(env string) []string {
	var out []string
	for _, l := range strings.Split(env, "\n") {
		if strings.Contains(l, "CONSOLE_FAMILY") && !strings.HasPrefix(l, "#") {
			out = append(out, l)
		}
	}
	return out
}

func TestInstaller_aPostgresInstallSaysItsFamily_3870(t *testing.T) {
	for _, script := range []string{"install.sh", "install-postgres.sh"} {
		env := []string{}
		if script == "install.sh" {
			env = append(env, "DBTRAIL_FOR=postgres")
		}
		r := installScript(t, script, nil, env...)
		if r.failed {
			t.Fatalf("%s failed:\n%s", script, r.out)
		}
		if got := strings.Join(familyLines(envFile(t, r)), "\n"); got != "CONSOLE_FAMILY=postgres" {
			t.Errorf("%s: .env holds %q, want CONSOLE_FAMILY=postgres", script, got)
		}
		if strings.Contains(r.out, "CONSOLE_FAMILY") {
			t.Errorf("%s names the setting to the person:\n%s", script, r.out)
		}
	}
}

// Nothing is written for a MySQL installation or a re-run, and a value the
// operator already set, in .env or in this shell, is kept.
func TestInstaller_theFamilyIsLeftAlone_3870(t *testing.T) {
	for name, c := range map[string]struct {
		env  []string
		prep func(dir string)
		want string
	}{
		"mysql": {},
		"in .env": {
			env: []string{"DBTRAIL_FOR=postgres"},
			prep: func(dir string) {
				os.WriteFile(filepath.Join(dir, ".env"), []byte("export CONSOLE_FAMILY=mysql"), 0o600)
			},
			want: "export CONSOLE_FAMILY=mysql",
		},
		"in the shell":       {env: []string{"DBTRAIL_FOR=postgres", "CONSOLE_FAMILY=mysql"}},
		"empty in the shell": {env: []string{"DBTRAIL_FOR=postgres", "CONSOLE_FAMILY="}},
	} {
		t.Run(name, func(t *testing.T) {
			r := installWith(t, c.prep, c.env...)
			if r.failed {
				t.Fatalf("install failed:\n%s", r.out)
			}
			if got := strings.Join(familyLines(envFile(t, r)), "\n"); got != c.want {
				t.Errorf(".env holds %q, want %q", got, c.want)
			}
		})
	}

	// A re-run over a PostgreSQL stack from before this setting adds nothing:
	// a new line would start the service again in the middle of capture.
	r := install(t, "DBTRAIL_FOR=postgres")
	if r.failed {
		t.Fatalf("install failed:\n%s", r.out)
	}
	r2 := installWith(t, func(dir string) {
		b, _ := os.ReadFile(filepath.Join(r.dir, "docker-compose.yml"))
		os.WriteFile(filepath.Join(dir, "docker-compose.yml"), b, 0o600)
		os.WriteFile(filepath.Join(dir, ".env"), []byte("BINTRAIL_TAG=latest\n"), 0o600)
	}, "DBTRAIL_FOR=postgres")
	if r2.failed {
		t.Fatalf("re-run failed:\n%s", r2.out)
	}
	if got := familyLines(envFile(t, r2)); len(got) != 0 {
		t.Errorf("a re-run wrote %q to .env", got)
	}
}

// The compose file hands the value to the service that runs the web
// interface, empty when unset, and to no other.
func TestCompose_theFamilyReachesTheConsoleOnly_3870(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "docker-compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Services map[string]struct {
			Environment map[string]any `yaml:"environment"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	for name, s := range f.Services {
		v, has := s.Environment["BINTRAIL_CONSOLE_FAMILY"]
		if name == "bintrail" {
			if !has || v != "${CONSOLE_FAMILY:-}" {
				t.Errorf("service bintrail: BINTRAIL_CONSOLE_FAMILY = %v, want ${CONSOLE_FAMILY:-}", v)
			}
			continue
		}
		if has {
			t.Errorf("service %s is given BINTRAIL_CONSOLE_FAMILY (%v): only bintrail reads it", name, v)
		}
	}
}

func TestServerInstaller_aPostgresInstallSaysItsFamily_3870(t *testing.T) {
	const path = "etc/bintrail/bintrail-console.env"
	root := newServerRoot(t)
	first := mustInstall(t, root, "DBTRAIL_FOR=postgres")
	env1 := first.file(t, path)
	if got := strings.Join(familyLines(env1), "\n"); got != "BINTRAIL_CONSOLE_FAMILY=postgres" {
		t.Fatalf("the settings file holds %q, want BINTRAIL_CONSOLE_FAMILY=postgres:\n%s", got, env1)
	}
	if !strings.HasSuffix(env1, "\n") {
		t.Error("the settings file does not end with a newline")
	}
	// A re-run writes it once.
	if got := mustInstall(t, root, "DBTRAIL_FOR=postgres").file(t, path); got != env1 {
		t.Errorf("a re-run changed the settings file:\n%s\nwas\n%s", got, env1)
	}

	// A MySQL installation gets no line.
	if got := familyLines(mustInstall(t, newServerRoot(t)).file(t, path)); len(got) != 0 {
		t.Errorf("a MySQL installation was given %q", got)
	}

	// A line already there is the operator's.
	root = newServerRoot(t)
	env := filepath.Join(root, path)
	b, err := os.ReadFile(filepath.Join("..", "..", "build/packaging/bintrail-console/bintrail-console.env"))
	if err != nil {
		t.Fatal(err)
	}
	putFile(t, env, string(b)+"BINTRAIL_CONSOLE_FAMILY=mysql\n")
	if got := strings.Join(familyLines(mustInstall(t, root, "DBTRAIL_FOR=postgres").file(t, path)), "\n"); got != "BINTRAIL_CONSOLE_FAMILY=mysql" {
		t.Errorf("a line already there became %q", got)
	}
}
