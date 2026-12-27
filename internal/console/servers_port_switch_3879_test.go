package console

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

// TestServersListSaysPortSwitch_3879: GET /api/servers tells the monitoring
// token, which may not read GET /api/flashback, whether the port for SQL
// clients is set to on, and nothing else about it. The history and
// registration tokens' short list does not carry it.
func TestServersListSaysPortSwitch_3879(t *testing.T) {
	clearStores(t)
	const histTok = "history-token-3879"
	path := filepath.Join(t.TempDir(), "state", FlashbackFileName)
	srv, err := New(Config{
		Listen:          monTestHost,
		Token:           monTestAccess,
		MonitoringToken: monTestToken,
		HistoryToken:    histTok,
		FlashbackPath:   path,
		AuthPath:        filepath.Join(t.TempDir(), "auth.yaml"),
	})
	if err != nil {
		t.Fatal(err)
	}
	// list reads GET /api/servers with tok and returns the answer's keys.
	list := func(tok string) map[string]json.RawMessage {
		t.Helper()
		rec := monDo(t, srv, "GET", "/api/servers", tok, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/servers = %d %s", rec.Code, rec.Body)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	want := func(when, word string) {
		t.Helper()
		for _, tok := range []string{monTestToken, monTestAccess} {
			got, ok := list(tok)["sql_port_on"]
			if word == "" {
				if ok {
					t.Errorf("%s: sql_port_on = %s, want it left out", when, got)
				}
				continue
			}
			if string(got) != word {
				t.Errorf("%s: sql_port_on = %q, want %s", when, got, word)
			}
		}
		if got, ok := list(histTok)["sql_port_on"]; ok {
			t.Errorf("%s: the history token's list carries sql_port_on = %s", when, got)
		}
	}

	// No controller yet: this console runs no port, so it does not say.
	want("no port to run", "")

	srv.ManageFlashback(&fakeFlashbackControl{fail: map[string]error{}})
	want("nothing saved", "false")

	if rec := monDo(t, srv, "PUT", "/api/flashback", monTestAccess, `{"enabled":true}`); rec.Code != http.StatusOK {
		t.Fatalf("turning the port on = %d %s", rec.Code, rec.Body)
	}
	want("turned on", "true")

	if rec := monDo(t, srv, "PUT", "/api/flashback", monTestAccess, `{"enabled":false}`); rec.Code != http.StatusOK {
		t.Fatalf("turning the port off = %d %s", rec.Code, rec.Body)
	}
	want("turned off", "false")

	// The monitoring token is still refused the port's own route, and its
	// list names no address, login or password of the port.
	if rec := monDo(t, srv, "GET", "/api/flashback", monTestToken, ""); rec.Code != http.StatusForbidden {
		t.Errorf("monitoring token GET /api/flashback = %d, want 403", rec.Code)
	}
	for k := range list(monTestToken) {
		switch k {
		case "family", "mixed", "servers", "default_id", "sql_port_on":
		default:
			t.Errorf("GET /api/servers has a key %q this test does not know", k)
		}
	}
}

// TestServersListPortSwitchUnknown_3879: an address given where DBTrail is
// started is "on"; a settings file that cannot be read leaves the word out,
// so a program does not say "off" on a guess.
func TestServersListPortSwitchUnknown_3879(t *testing.T) {
	clearStores(t)
	startup, err := New(Config{Listen: monTestHost, Token: monTestAccess, FlashbackListen: "127.0.0.1:3308",
		AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if on := startup.sqlPortOn(); on == nil || !*on {
		t.Errorf("address set at startup: sqlPortOn = %v, want true", on)
	}

	path := filepath.Join(t.TempDir(), FlashbackFileName)
	if err := os.WriteFile(path, []byte("enabled: [not a bool\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	broken, err := New(Config{Listen: monTestHost, Token: monTestAccess, FlashbackPath: path,
		AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	broken.ManageFlashback(&fakeFlashbackControl{fail: map[string]error{}})
	if on := broken.sqlPortOn(); on != nil {
		t.Errorf("unreadable settings file: sqlPortOn = %v, want nil", *on)
	}
}
