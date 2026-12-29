package consoleapp

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/copymirror"
)

func TestWatchTurnLockName_3888(t *testing.T) {
	a, b := watchTurnLockName("bintrail_index"), watchTurnLockName("other")
	if a == b {
		t.Fatal("two history databases share a turn")
	}
	if len(a) > 64 || !strings.HasPrefix(a, "bintrail_watch_") {
		t.Fatalf("lock name %q: over MySQL's 64 characters, or not named for the turn", a)
	}
	if a == bootStreamLockName("bintrail_index") {
		t.Fatal("the turn and the main stream's capture lock are one lock: the daemon would wait for itself")
	}
}

// What a process that takes turns is refused for, before it waits: each is a
// setting someone typed.
func TestReadStandbySettings_3888(t *testing.T) {
	base := map[string]string{
		"BINTRAIL_CONSOLE_SERVERS": "/var/lib/bintrail/console-servers.yaml",
		followFromEnv:              "https://dbtrail-follow:8443",
		followClientTokenEnv:       "tok",
	}
	for _, tc := range []struct {
		name string
		set  map[string]string
		want string // "" = accepted
	}{
		{"all set", nil, ""},
		{"no address", map[string]string{followFromEnv: ""}, followFromEnv},
		{"http on another machine", map[string]string{followFromEnv: "http://dbtrail-follow:8443"}, "https"},
		{"no token", map[string]string{followClientTokenEnv: ""}, "no token"},
		{"a relative server list", map[string]string{"BINTRAIL_CONSOLE_SERVERS": "servers.yaml"}, "absolute"},
		{"a round too often", map[string]string{followEveryEnv: "10ms"}, followEveryEnv},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range base {
				t.Setenv(k, v)
			}
			t.Setenv(followClientTokenFile, "")
			t.Setenv(followEveryEnv, "")
			for k, v := range tc.set {
				t.Setenv(k, v)
			}
			st, err := readStandbySettings(&cobra.Command{})
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("err = %v, want one that says %q", err, tc.want)
			case tc.want == "" && (st.every != defaultFollowEvery || st.token != "tok"):
				t.Fatalf("settings = %+v", st)
			}
		})
	}
}

// A waiting process is alive and not ready: 200 on /api/healthz, 503 on the
// readiness path and on the web interface; and the address is free the
// moment stop returns, for the daemon that starts next.
func TestServeStandbyAlive_3888(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	stop, err := serveStandbyAlive(addr)
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{"/api/healthz": 200, "/api/active": 503, "/": 503, "/api/auth": 503} {
		resp, err := http.Get("http://" + addr + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s = %d, want %d (%s)", path, resp.StatusCode, want, body)
		}
		// The dbtrail command prints "error" of a JSON answer as it is.
		if path == "/api/auth" {
			var e struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(body, &e); err != nil || !strings.Contains(e.Error, "waits for its turn") {
				t.Errorf("%s answered %q, which the dbtrail command cannot show: %v", path, body, err)
			}
		}
	}
	stop()
	again, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("the address is still taken after stop: %v", err)
	}
	again.Close()
}

// The process that takes the turn makes the snapshots in folders that were
// mirrors while it waited: the mirror's name comes off those, and off no
// other folder.
func TestReleaseStandbyMirrors_3888(t *testing.T) {
	t.Setenv(followFromEnv, "https://dbtrail-follow:8443/")
	reg := liveRegistry(t)
	mine, other, plain := t.TempDir(), t.TempDir(), t.TempDir()
	ids := map[string]string{}
	for name, dir := range map[string]string{"mine": mine, "other": other, "plain": plain} {
		e, err := reg.Add(console.ServerEntry{Name: name, DSN: "u:p@tcp(127.0.0.1:1)/" + name, BaselineDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		ids[name] = e.ID
	}
	write := func(dir, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, copymirror.SourceFile), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(mine, "https://dbtrail-follow:8443/"+ids["mine"]+"\n")
	write(other, "s3://bucket/snapshots\n")

	releaseStandbyMirrors(reg)

	if _, err := os.Stat(filepath.Join(mine, copymirror.SourceFile)); !os.IsNotExist(err) {
		t.Errorf("the folder this process followed still names its source (stat: %v)", err)
	}
	if b, err := os.ReadFile(filepath.Join(other, copymirror.SourceFile)); err != nil || string(b) != "s3://bucket/snapshots\n" {
		t.Errorf("the mirror of another source lost its name: %q, %v", b, err)
	}
}
