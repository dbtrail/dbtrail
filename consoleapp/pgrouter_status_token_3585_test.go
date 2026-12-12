package consoleapp

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v2"
)

// #3585: which status addresses serve this machine only.
func TestStatusAddrLocal(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:9092": true, "127.9.9.9:9092": true, "[::1]:9092": true, "localhost:9092": true, "LOCALHOST:9092": true,
		":9092": false, "0.0.0.0:9092": false, "[::]:9092": false, "10.0.0.5:9092": false, "pg-router:9092": false,
		"localhost.example.com:9092": false, "": false, "127.0.0.1": false,
	} {
		if got := statusAddrLocal(addr); got != want {
			t.Errorf("statusAddrLocal(%q) = %v, want %v", addr, got, want)
		}
	}
}

func TestReadStatusToken(t *testing.T) {
	dir := t.TempDir()
	file := func(name, content string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, c := range []struct {
		name, val, file, want, says string
	}{
		{name: "none"},
		{name: "value", val: "abc", want: "abc"},
		{name: "value with spaces around", val: "  abc \n", want: "abc"},
		{name: "only spaces", val: "   ", says: "only spaces"},
		{name: "file", file: file("t1", "tok-from-file\n"), want: "tok-from-file"},
		{name: "file with CRLF", file: file("t2", "tok\r\n"), want: "tok"},
		{name: "empty file", file: file("t3", "\n  \n"), says: "holds no token"},
		{name: "missing file", file: filepath.Join(dir, "nope"), says: "cannot be read"},
		{name: "both", val: "a", file: file("t4", "b"), says: "set one"},
		{name: "file of two lines", file: file("t5", "first-secret\nsecond-secret\n"), says: "more than one line"},
		{name: "value of two lines", val: "first-secret\r\nsecond-secret", says: "more than one line"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(pgStatusTokenEnv, c.val)
			t.Setenv(pgStatusTokenFileEnv, c.file)
			got, err := readStatusToken(pgStatusTokenEnv, pgStatusTokenFileEnv)
			if c.says != "" {
				if err == nil || !strings.Contains(err.Error(), c.says) || got != "" {
					t.Fatalf("got %q, %v: want a refusal that says %q", got, err, c.says)
				}
				if strings.Contains(err.Error(), "secret") {
					t.Errorf("the refusal repeats the value: %v", err)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("got %q, %v: want %q", got, err, c.want)
			}
		})
	}
}

// What /status, /metrics and /readyz answer under each guard.
func TestGuardPGRouterStatus(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	handlers := map[string]http.Handler{"GET " + routerStatusPath: ok, "GET /readyz": ok}
	ask := func(h map[string]http.Handler, pattern, auth string) int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, strings.TrimPrefix(pattern, "GET "), nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		h[pattern].ServeHTTP(rec, req)
		return rec.Code
	}
	status := "GET " + routerStatusPath

	t.Run("this machine, no token: open as before", func(t *testing.T) {
		t.Setenv(pgStatusTokenEnv, "")
		t.Setenv(pgStatusTokenFileEnv, "")
		var out bytes.Buffer
		h := guardPGRouterStatus("127.0.0.1:9092", handlers, &out)
		if ask(h, status, "") != 200 || out.Len() != 0 {
			t.Errorf("code %d, said %q", ask(h, status, ""), out.String())
		}
	})
	t.Run("beyond this machine, no token: 403, readyz open", func(t *testing.T) {
		t.Setenv(pgStatusTokenEnv, "")
		t.Setenv(pgStatusTokenFileEnv, "")
		var out bytes.Buffer
		h := guardPGRouterStatus(":9092", handlers, &out)
		if c := ask(h, status, ""); c != http.StatusForbidden {
			t.Errorf("status %d", c)
		}
		if c := ask(h, "GET /readyz", ""); c != 200 {
			t.Errorf("readyz %d", c)
		}
		if !strings.Contains(out.String(), "403") || !strings.Contains(out.String(), pgStatusTokenEnv) {
			t.Errorf("said %q", out.String())
		}
	})
	t.Run("a token, any address", func(t *testing.T) {
		t.Setenv(pgStatusTokenEnv, "the-token")
		t.Setenv(pgStatusTokenFileEnv, "")
		for _, addr := range []string{":9092", "127.0.0.1:9092"} {
			h := guardPGRouterStatus(addr, handlers, &bytes.Buffer{})
			for auth, want := range map[string]int{
				"": 401, "Bearer wrong": 401, "Bearer the-token": 200, "bearer the-token": 200, "Bearer  the-token ": 200,
				"Basic the-token": 401, "Bearer the-token2": 401, "Bearer the-toke": 401, "Bearer": 401,
			} {
				if c := ask(h, status, auth); c != want {
					t.Errorf("%s, Authorization %q: %d, want %d", addr, auth, c, want)
				}
			}
			if c := ask(h, "GET /readyz", ""); c != 200 {
				t.Errorf("readyz asks for the token: %d", c)
			}
		}
	})
	t.Run("a token file that cannot be read: refused on this machine too", func(t *testing.T) {
		t.Setenv(pgStatusTokenEnv, "")
		t.Setenv(pgStatusTokenFileEnv, filepath.Join(t.TempDir(), "missing"))
		var out bytes.Buffer
		h := guardPGRouterStatus("127.0.0.1:9092", handlers, &out)
		rec := httptest.NewRecorder()
		h[status].ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
		if rec.Code != http.StatusForbidden || strings.Contains(rec.Body.String(), "missing") || !strings.Contains(out.String(), "cannot be read") {
			t.Errorf("code %d body %q said %q", rec.Code, rec.Body.String(), out.String())
		}
	})
	// The map given is not changed: its /status still answers with no token.
	if c := ask(handlers, status, ""); c != 200 {
		t.Errorf("the handlers given were changed: %d", c)
	}
}

// The startup lines say what the status address asks for, as it is.
func TestPGStatusGuardWords(t *testing.T) {
	t.Setenv(pgStatusTokenFileEnv, "")
	t.Setenv(pgStatusTokenEnv, "")
	if w := newPGStatusGuard("127.0.0.1:9092").words(); !strings.Contains(w, "asks for no password") {
		t.Errorf("local: %s", w)
	}
	if w := newPGStatusGuard(":9092").words(); !strings.Contains(w, "403") {
		t.Errorf("beyond: %s", w)
	}
	t.Setenv(pgStatusTokenEnv, "x")
	if w := newPGStatusGuard(":9092").words(); !strings.Contains(w, "asks for the token") || strings.Contains(w, "x ") {
		t.Errorf("token: %s", w)
	}
}

// docker-compose.yml serves the pg-router's status on the compose network,
// beyond the container's own machine, so it must ask for a token (#3585):
// index-init makes it before it may exit early (an existing installation's
// password is already there), and both sides read the same file.
func TestCompose_pgRouterStatusToken(t *testing.T) {
	data, err := os.ReadFile("../docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Services map[string]struct {
			Command     []string       `yaml:"command"`
			Environment map[string]any `yaml:"environment"`
			Volumes     []string       `yaml:"volumes"`
			DependsOn   map[string]struct {
				Condition string `yaml:"condition"`
			} `yaml:"depends_on"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	const path = "${PG_ROUTER_STATUS_TOKEN_FILE-/run/router-token/router_status_token}"
	pg, console := doc.Services["pg-router"], doc.Services["bintrail"]
	if addr := fmt.Sprint(pg.Environment["BINTRAIL_PG_ROUTER_STATUS_ADDR"]); statusAddrLocal(strings.TrimSuffix(strings.TrimPrefix(addr, "${PG_ROUTER_STATUS_ADDR-"), "}")) {
		t.Fatalf("the compose status address is local (%s): this test no longer guards anything", addr)
	}
	if pg.Environment[pgStatusTokenFileEnv] != path || console.Environment["BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE"] != path {
		t.Errorf("pg-router %v, bintrail %v: both must read %s", pg.Environment[pgStatusTokenFileEnv], console.Environment["BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE"], path)
	}
	for name, vols := range map[string][]string{"pg-router": pg.Volumes, "bintrail": console.Volumes} {
		if !slices.Contains(vols, "bintrail-router-token:/run/router-token:ro") {
			t.Errorf("%s does not mount the token volume read-only: %v", name, vols)
		}
	}
	if !slices.Contains(doc.Services["index-init"].Volumes, "bintrail-router-token:/router-token") {
		t.Errorf("index-init does not mount the token volume to write it: %v", doc.Services["index-init"].Volumes)
	}
	if pg.DependsOn["index-init"].Condition != "service_completed_successfully" {
		t.Errorf("pg-router starts before index-init made the token: %+v", pg.DependsOn)
	}
	script := strings.Join(doc.Services["index-init"].Command, "\n")
	made, exit := strings.Index(script, "/router-token/router_status_token"), strings.Index(script, "exit 0")
	if made < 0 || exit < 0 || made > exit {
		t.Errorf("index-init must make the token before its early exit:\n%s", script)
	}
	for _, want := range []string{"chown 999:999 \"$$t\"", "chmod 0600 \"$$t\"", "[ ! -s \"$$t\" ]"} {
		if !strings.Contains(script, want) {
			t.Errorf("index-init lacks %s", want)
		}
	}
}

// The index password is read only by the services that connect to the index
// with it (#3585): the token beside it moved to a volume of its own so the
// pg-router, which needs the token, does not get the password with it. A new
// service that mounts bintrail-index-secret must be added here on purpose.
func TestCompose_onlyIndexUsersMountThePassword(t *testing.T) {
	data, err := os.ReadFile("../docker-compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Services map[string]struct {
			Volumes []string `yaml:"volumes"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{"index-init": true, "index-mysql": true, "bintrail": true, "shim": true, "baseline": true, "iceberg-export": true, "iceberg-export-loop": true}
	seen := 0
	for name, svc := range doc.Services {
		for _, v := range svc.Volumes {
			if !strings.HasPrefix(v, "bintrail-index-secret:") {
				continue
			}
			seen++
			if !allowed[name] {
				t.Errorf("service %s mounts the index password volume (%s), and does not connect to the index with it", name, v)
			}
		}
	}
	if seen < 2 {
		t.Fatalf("found %d mounts of bintrail-index-secret: the file's shape changed under this test", seen)
	}
}

// The router's status server itself guards /status: the guard is wired where
// the address is opened, not only defined.
func TestStartPGRouterStatusGuards(t *testing.T) {
	t.Setenv(pgStatusTokenEnv, "wired-token")
	t.Setenv(pgStatusTokenFileEnv, "")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	stop := startPGRouterStatus(addr, map[string]http.Handler{"GET " + routerStatusPath: ok}, &bytes.Buffer{})
	defer stop()
	get := func(auth string) int {
		req, _ := http.NewRequest(http.MethodGet, "http://"+addr+routerStatusPath, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		for range 50 {
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				resp.Body.Close()
				return resp.StatusCode
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("the status server did not answer on %s", addr)
		return 0
	}
	if c := get(""); c != http.StatusUnauthorized {
		t.Errorf("no token: %d", c)
	}
	if c := get("Bearer wired-token"); c != http.StatusOK {
		t.Errorf("the token: %d", c)
	}
}
