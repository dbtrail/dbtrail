package consoleapp

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(pgStatusTokenEnv, c.val)
			t.Setenv(pgStatusTokenFileEnv, c.file)
			got, err := readStatusToken(pgStatusTokenEnv, pgStatusTokenFileEnv)
			if c.says != "" {
				if err == nil || !strings.Contains(err.Error(), c.says) || got != "" {
					t.Fatalf("got %q, %v: want a refusal that says %q", got, err, c.says)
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
