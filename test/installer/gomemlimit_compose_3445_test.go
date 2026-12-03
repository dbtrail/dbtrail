package installer

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v2"
)

// #3445, the Docker side of gomemlimit_3445_test.go: a fresh install for
// PostgreSQL servers writes DAEMON_GOMEMLIMIT and PG_ROUTER_GOMEMLIMIT into
// .env from the memory Docker reports, and the compose file passes each to
// its own service as GOMEMLIMIT.

func goMemLines(env string) []string {
	var out []string
	for _, l := range strings.Split(env, "\n") {
		if strings.Contains(l, "GOMEMLIMIT") {
			out = append(out, l)
		}
	}
	return out
}

func TestInstaller_goMemoryLimitsForPostgres(t *testing.T) {
	for _, c := range []struct {
		mem              uint64
		daemon, pgRouter string
	}{
		{16 * gib, "3276MiB", "4096MiB"},
		{15932 * mib, "3186MiB", "3983MiB"},
		{2 * gib, "512MiB", "512MiB"},
	} {
		t.Run(strconv.FormatUint(c.mem, 10), func(t *testing.T) {
			r := install(t, "DBTRAIL_FOR=postgres", "STUB_MEM_TOTAL="+strconv.FormatUint(c.mem, 10))
			if r.failed {
				t.Fatalf("install failed:\n%s", r.out)
			}
			got := strings.Join(goMemLines(envFile(t, r)), "\n")
			want := "DAEMON_GOMEMLIMIT=" + c.daemon + "\nPG_ROUTER_GOMEMLIMIT=" + c.pgRouter
			if got != want {
				t.Errorf(".env holds\n%s\nwant\n%s", got, want)
			}
			say := "Go memory limits written to .env: DAEMON_GOMEMLIMIT=" + c.daemon + " PG_ROUTER_GOMEMLIMIT=" + c.pgRouter
			if !strings.Contains(r.out, say) {
				t.Errorf("the installer does not say %q:\n%s", say, r.out)
			}
		})
	}
}

// Nothing is written for a MySQL installation, a machine whose memory Docker
// did not report, or a re-run; and a value the operator already set, in .env
// or in this shell, is kept.
func TestInstaller_goMemoryLimitsLeftAlone(t *testing.T) {
	for name, c := range map[string]struct {
		env  []string
		prep func(dir string)
		want string
	}{
		"mysql":            {env: []string{"STUB_MEM_TOTAL=" + strconv.FormatUint(16*gib, 10)}},
		"memory not known": {env: []string{"DBTRAIL_FOR=postgres", "STUB_MEM_TOTAL=0"}},
		"in .env": {
			env: []string{"DBTRAIL_FOR=postgres", "STUB_MEM_TOTAL=" + strconv.FormatUint(16*gib, 10)},
			prep: func(dir string) {
				os.WriteFile(filepath.Join(dir, ".env"), []byte("export DAEMON_GOMEMLIMIT=1GiB"), 0o600)
			},
			want: "export DAEMON_GOMEMLIMIT=1GiB\nPG_ROUTER_GOMEMLIMIT=4096MiB",
		},
		"in the shell": {
			env:  []string{"DBTRAIL_FOR=postgres", "STUB_MEM_TOTAL=" + strconv.FormatUint(16*gib, 10), "PG_ROUTER_GOMEMLIMIT=2GiB"},
			want: "DAEMON_GOMEMLIMIT=3276MiB",
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := installWith(t, c.prep, c.env...)
			if r.failed {
				t.Fatalf("install failed:\n%s", r.out)
			}
			if got := strings.Join(goMemLines(envFile(t, r)), "\n"); got != c.want {
				t.Errorf(".env holds\n%s\nwant\n%s", got, c.want)
			}
			if c.want == "" && strings.Contains(r.out, "Go memory limits") {
				t.Errorf("a limit was named:\n%s", r.out)
			}
		})
	}

	// A re-run over the stack the first run left adds nothing.
	r := install(t, "DBTRAIL_FOR=postgres", "STUB_MEM_TOTAL="+strconv.FormatUint(16*gib, 10))
	if r.failed {
		t.Fatalf("install failed:\n%s", r.out)
	}
	first := envFile(t, r)
	r2 := installWith(t, func(dir string) {
		for _, f := range []string{".env", "docker-compose.yml"} {
			b, _ := os.ReadFile(filepath.Join(r.dir, f))
			os.WriteFile(filepath.Join(dir, f), b, 0o600)
		}
	}, "DBTRAIL_FOR=postgres", "STUB_MEM_TOTAL="+strconv.FormatUint(32*gib, 10))
	if r2.failed {
		t.Fatalf("re-run failed:\n%s", r2.out)
	}
	if got := strings.Join(goMemLines(envFile(t, r2)), "\n"); got != strings.Join(goMemLines(first), "\n") {
		t.Errorf("a re-run changed the limits in .env:\n%s\nwas\n%s", got, strings.Join(goMemLines(first), "\n"))
	}
}

// The compose file hands each value to its own service, empty when unset (Go
// reads an empty GOMEMLIMIT as no limit), and to no other service.
func TestCompose_goMemoryLimitPerService(t *testing.T) {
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
	want := map[string]string{
		"bintrail":  "${DAEMON_GOMEMLIMIT:-}",
		"pg-router": "${PG_ROUTER_GOMEMLIMIT:-}",
	}
	for name, s := range f.Services {
		v, has := s.Environment["GOMEMLIMIT"]
		if w, ok := want[name]; ok {
			if !has || v != w {
				t.Errorf("service %s: GOMEMLIMIT = %v, want %s", name, v, w)
			}
			continue
		}
		if has {
			t.Errorf("service %s is given GOMEMLIMIT (%v): only bintrail and pg-router are", name, v)
		}
	}
}
