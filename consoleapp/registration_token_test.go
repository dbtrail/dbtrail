package consoleapp

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/console"
)

// The registration token's command-line side, read the history token's way:
// where the value comes from, the charts' .off file and its codes, an
// unusable value (an error in the log and the token off, never a stop), and
// that serve and watch both hand it to the web interface.

func clearRegistrationEnv(t *testing.T) {
	t.Helper()
	t.Setenv(registrationTokenEnv, "")
	t.Setenv(registrationTokenFileEnv, "")
}

func TestReadRegistrationToken(t *testing.T) {
	src := "the file " + registrationTokenFileEnv + " names (console-registration-token-file in dbtrail.cnf)"
	for _, c := range []struct {
		name        string
		env         string
		token, off  *string
		wantTok     string
		wantProblem string
	}{
		{name: "nothing set"},
		{name: "env value", env: "reg-tok", wantTok: "reg-tok"},
		{name: "env with a space inside", env: "reg tok", wantProblem: registrationTokenEnv + " (console-registration-token in dbtrail.cnf) holds a character"},
		{name: "file", token: histPtr("reg-tok\n"), wantTok: "reg-tok"},
		{name: "file of two lines", token: histPtr("a\nb\n"), wantProblem: "more than one line"},
		{name: "file non-ASCII", token: histPtr("rég\n"), wantProblem: "U+00E9"},
		{name: "missing, no .off", wantProblem: registrationTokenFileEnv + " names a file that cannot be read"},
		{name: "missing, empty .off", off: histPtr("")},
		{name: "missing, .off same-as history-token", off: histPtr("same-as:history-token\n"), wantProblem: "the key registration-token of the Secret is the same as its history-token: give registration-token a value of its own"},
		{name: "missing, .off same-as monitoring-token", off: histPtr("same-as:monitoring-token"), wantProblem: "the same as its monitoring-token"},
		{name: "missing, .off empty-value", off: histPtr("empty-value\n"), wantProblem: "the key registration-token of the Secret is empty"},
		{name: "missing, .off copy-failed", off: histPtr("copy-failed\n"), wantProblem: "the key registration-token could not be copied"},
		{name: "missing, .off misnamed key", off: histPtr("misnamed-key:Registration_Token\n"), wantProblem: "has no key registration-token but has Registration_Token"},
		{name: "missing, .off misnamed key of the other token", off: histPtr("misnamed-key:history_token\n"), wantProblem: "turned off by "},
		{name: "missing, .off with the token in it", off: histPtr("Qz9leaked9value\n"), wantProblem: "turned off by "},
	} {
		t.Run(c.name, func(t *testing.T) {
			clearRegistrationEnv(t)
			clearHistoryEnv(t)
			if c.env != "" {
				t.Setenv(registrationTokenEnv, c.env)
			} else if c.name != "nothing set" {
				p := filepath.Join(t.TempDir(), "registration-token")
				if c.token != nil {
					if err := os.WriteFile(p, []byte(*c.token), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				if c.off != nil {
					if err := os.WriteFile(p+".off", []byte(*c.off), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				t.Setenv(registrationTokenFileEnv, p)
			}
			var buf lockedBuffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
			t.Cleanup(func() { slog.SetDefault(prev) })
			tok, source, problem := resolveRegistrationToken()
			if tok != c.wantTok {
				t.Errorf("token = %q, want %q", tok, c.wantTok)
			}
			if c.wantProblem == "" {
				if problem != "" || strings.Contains(buf.String(), "registration token") {
					t.Errorf("problem %q, log %q; want none", problem, buf.String())
				}
				if tok == "" && source != "" {
					t.Errorf("off, source = %q, want \"\"", source)
				}
				return
			}
			if !strings.Contains(problem, c.wantProblem) {
				t.Errorf("problem %q, want %q", problem, c.wantProblem)
			}
			if c.env == "" && !strings.HasPrefix(problem, src) {
				t.Errorf("problem %q does not name %s", problem, src)
			}
			log := buf.String()
			if !strings.Contains(log, "level=ERROR") || !strings.Contains(log, "the registration token is set but cannot be used") {
				t.Errorf("log = %q, want an ERROR", log)
			}
			if strings.Contains(log, "Qz9leaked9value") || strings.Contains(problem, "Qz9leaked9value") {
				t.Errorf("the .off file's bytes reached the log or the problem")
			}
		})
	}
}

// watch hands the token to the web interface, and starts with it off when
// it equals the monitoring token.
func TestWatchHandsTheRegistrationTokenToTheConsole(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	clearHistoryEnv(t)
	clearRegistrationEnv(t)
	saved, savedProblem, savedSource := upRegToken, upRegTokenProblem, upRegTokenSource
	savedMon, savedTok := upMonitoringToken, upConsoleToken
	t.Cleanup(func() {
		upRegToken, upRegTokenProblem, upRegTokenSource = saved, savedProblem, savedSource
		upMonitoringToken, upConsoleToken = savedMon, savedTok
	})
	const dsn = "user:pass@tcp(127.0.0.1:3306)/binlog_index"
	p := filepath.Join(t.TempDir(), "registration-token")
	if err := os.WriteFile(p, []byte("watch-reg-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(registrationTokenFileEnv, p)
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv: %v", err)
	}
	cfg, err := upConsoleConfig(nil, dsn, upConsoleOpts(), nil)
	if err != nil {
		t.Fatalf("upConsoleConfig: %v", err)
	}
	if cfg.RegistrationToken != "watch-reg-tok" || cfg.RegistrationTokenProblem != "" || !strings.Contains(cfg.RegistrationTokenSource, registrationTokenFileEnv) {
		t.Fatalf("console.Config = (%q, %q, %q)", cfg.RegistrationToken, cfg.RegistrationTokenProblem, cfg.RegistrationTokenSource)
	}

	// Equal to the monitoring token: the web interface starts, the token off.
	clearRegistrationEnv(t)
	var buf lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	t.Setenv("BINTRAIL_CONSOLE_TOKEN", "access-value")
	t.Setenv(monitoringTokenEnv, "Qz8shared8value")
	t.Setenv(registrationTokenEnv, "Qz8shared8value")
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv: %v", err)
	}
	opts := upConsoleOpts()
	opts.AuthFile = filepath.Join(t.TempDir(), "auth.yaml")
	opts.ServersFile = filepath.Join(t.TempDir(), "servers.yaml")
	cfg, err = upConsoleConfig(nil, dsn, opts, nil)
	if err != nil {
		t.Fatalf("upConsoleConfig: %v", err)
	}
	srv, err := console.New(cfg)
	if err != nil {
		t.Fatalf("console.New = %v, want watch to start with the registration token off", err)
	}
	req := httptest.NewRequest("GET", "http://"+cfg.Listen+"/api/capabilities", nil)
	req.Header.Set("Authorization", "Bearer access-value")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	var caps struct {
		Auth struct {
			RegistrationToken string `json:"registration_token"`
		} `json:"auth"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil {
		t.Fatalf("capabilities = %d %s: %v", rec.Code, rec.Body, err)
	}
	want := "invalid: the registration token from " + registrationTokenEnv + " (console-registration-token in dbtrail.cnf): it is the same as the monitoring token"
	if !strings.HasPrefix(caps.Auth.RegistrationToken, want) {
		t.Errorf("registration_token = %q, want it to start with %q", caps.Auth.RegistrationToken, want)
	}
	if log := buf.String(); !strings.Contains(log, "level=ERROR") || strings.Contains(log, "Qz8shared8value") {
		t.Errorf("log = %q, want an ERROR without the value", log)
	}
}

// serve hands the token to the web interface: equal to the access token,
// the refusal comes back.
func TestServeHandsTheRegistrationTokenToTheConsole(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	clearHistoryEnv(t)
	clearRegistrationEnv(t)
	serversPath := filepath.Join(t.TempDir(), "servers.yaml")
	reg, err := console.LoadRegistry(serversPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Add(console.ServerEntry{Name: "wiring-test", DSN: "root:x@tcp(127.0.0.1:9)/bintrail_index"}); err != nil {
		t.Fatal(err)
	}
	origIndex, origListen, origToken := conIndexDSN, conListen, conToken
	origServers, origProfile := conServersFile, conProfile
	origBaselineDir, origBaselineS3, origAuth := conBaselineDir, conBaselineS3, conAuthFile
	t.Cleanup(func() {
		conIndexDSN, conListen, conToken = origIndex, origListen, origToken
		conServersFile, conProfile = origServers, origProfile
		conBaselineDir, conBaselineS3, conAuthFile = origBaselineDir, origBaselineS3, origAuth
	})
	conIndexDSN, conListen, conToken = "", "127.0.0.1:0", "shared-value"
	conServersFile, conProfile, conBaselineDir, conBaselineS3 = serversPath, "", "", ""
	conAuthFile = filepath.Join(t.TempDir(), "auth.yaml")
	t.Setenv(registrationTokenEnv, "shared-value")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	serveCmd.SetContext(ctx)
	t.Cleanup(func() { serveCmd.SetContext(context.Background()) })
	err = runServe(serveCmd, nil)
	if err == nil || !strings.Contains(err.Error(), "the registration token from "+registrationTokenEnv+" (console-registration-token in dbtrail.cnf): it is the same as the access token") {
		t.Fatalf("runServe = %v, want the refusal for a registration token equal to the access token", err)
	}
}

// TestWatchRefusesARegistrationTokenEqualToTheAccessToken: watch does not
// start, capture included, when the two values are equal.
func TestWatchRefusesARegistrationTokenEqualToTheAccessToken(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	clearHistoryEnv(t)
	clearRegistrationEnv(t)
	saved, savedProblem, savedSource := upRegToken, upRegTokenProblem, upRegTokenSource
	savedTok := upConsoleToken
	t.Cleanup(func() {
		upRegToken, upRegTokenProblem, upRegTokenSource = saved, savedProblem, savedSource
		upConsoleToken = savedTok
	})
	t.Setenv("BINTRAIL_CONSOLE_TOKEN", "shared-value")
	t.Setenv(registrationTokenEnv, "shared-value")
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv: %v", err)
	}
	opts := upConsoleOpts()
	opts.AuthFile = filepath.Join(t.TempDir(), "auth.yaml")
	opts.ServersFile = filepath.Join(t.TempDir(), "servers.yaml")
	cfg, err := upConsoleConfig(nil, "user:pass@tcp(127.0.0.1:3306)/binlog_index", opts, nil)
	if err != nil {
		t.Fatalf("upConsoleConfig: %v", err)
	}
	_, err = console.New(cfg)
	if err == nil || !strings.Contains(err.Error(), "the registration token from "+registrationTokenEnv+" (console-registration-token in dbtrail.cnf): it is the same as the access token") {
		t.Fatalf("console.New = %v, want the refusal that stops watch", err)
	}
}
