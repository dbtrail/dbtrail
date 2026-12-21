package consoleapp

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/console"
)

// The history token's command-line side, the same cases as the monitoring
// token's: where the value comes from, what an unusable value does (an error
// in the log and the token off, never a stop), and that serve and watch both
// hand it to the web interface.

func clearHistoryEnv(t *testing.T) {
	t.Helper()
	t.Setenv(historyTokenEnv, "")
	t.Setenv(historyTokenFileEnv, "")
}

func TestReadHistoryToken(t *testing.T) {
	cases := []struct {
		name       string
		env, file  string
		noFile     bool
		want       string
		problemHas string
	}{
		{name: "nothing set", want: ""},
		{name: "env value", env: "hist-tok", want: "hist-tok"},
		{name: "env value with spaces and newline around it", env: "  hist-tok \n", want: "hist-tok"},
		{name: "file with a trailing newline", file: "hist-tok\n", want: "hist-tok"},
		{name: "file with spaces and CRLF around it", file: "  hist-tok\r\n", want: "hist-tok"},
		{name: "env of spaces only", env: "   ", problemHas: historyTokenEnv + " holds only spaces"},
		{name: "env of two lines", env: "a\nb", problemHas: "more than one line"},
		{name: "empty file", file: "\n", problemHas: "holds no token"},
		{name: "file of spaces only", file: "  \t \n", problemHas: "holds no token"},
		{name: "file of two lines", file: "a\nb\n", problemHas: "more than one line"},
		{name: "file that cannot be read", noFile: true, problemHas: historyTokenFileEnv + " names a file that cannot be read"},
		{name: "both set", env: "x", file: "y", problemHas: "both " + historyTokenEnv + " and " + historyTokenFileEnv},
		{name: "env with a space inside", env: "hist tok", problemHas: historyTokenEnv + " (console-history-token in dbtrail.cnf) holds a character"},
		{name: "env copied with its header word", env: "Bearer hist-tok", problemHas: "holds a character"},
		{name: "file with a byte-order mark", file: "\ufeffhist-tok\n", problemHas: "the file " + historyTokenFileEnv + " names"},
		{name: "file with a NUL byte", file: "hist\x00tok\n", problemHas: "U+0000"},
		{name: "file with a non-ASCII letter", file: "hïst-tok\n", problemHas: "U+00EF"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearHistoryEnv(t)
			if c.env != "" {
				t.Setenv(historyTokenEnv, c.env)
			}
			switch {
			case c.noFile:
				t.Setenv(historyTokenFileEnv, filepath.Join(t.TempDir(), "missing"))
			case c.file != "":
				t.Setenv(historyTokenFileEnv, writeTokenFile(t, c.file))
			}
			got, source, problem := readHistoryToken()
			if got != c.want {
				t.Errorf("token = %q, want %q", got, c.want)
			}
			if c.problemHas == "" {
				if problem != "" {
					t.Errorf("unexpected problem: %s", problem)
				}
				if got == "" && source != "" {
					t.Errorf("nothing set, source = %q, want \"\"", source)
				}
				return
			}
			if got != "" || !strings.Contains(problem, c.problemHas) {
				t.Errorf("token %q, problem %q; want no token and a problem containing %q", got, problem, c.problemHas)
			}
			wantSource := historyTokenEnv + " (console-history-token in dbtrail.cnf)"
			if c.file != "" || c.noFile {
				wantSource = "the file " + historyTokenFileEnv + " names (console-history-token-file in dbtrail.cnf)"
			}
			if source != wantSource || !strings.HasPrefix(problem, wantSource) {
				t.Errorf("source %q, problem %q; want both to name %q", source, problem, wantSource)
			}
		})
	}
}

func TestResolveHistoryTokenLogsTheProblem(t *testing.T) {
	var buf lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	clearHistoryEnv(t)
	if tok, _, problem := resolveHistoryToken(); tok != "" || problem != "" || strings.Contains(buf.String(), "history token") {
		t.Fatalf("nothing set: (%q, %q), log %q; want nothing", tok, problem, buf.String())
	}
	t.Setenv(historyTokenFileEnv, filepath.Join(t.TempDir(), "missing"))
	tok, _, problem := resolveHistoryToken()
	if tok != "" || problem == "" {
		t.Fatalf("(%q, %q), want off with a problem", tok, problem)
	}
	log := buf.String()
	if !strings.Contains(log, "level=ERROR") || !strings.Contains(log, "history token is set but cannot be used") || !strings.Contains(log, historyTokenFileEnv) {
		t.Errorf("log = %q, want an ERROR naming the token and %s", log, historyTokenFileEnv)
	}
}

// TestWatchHandsTheHistoryTokenToTheConsole drives watch's chain for a usable
// value and for one that is not, and checks the monitoring token is not
// mixed up with it.
func TestWatchHandsTheHistoryTokenToTheConsole(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	clearHistoryEnv(t)
	saved, savedProblem, savedSource := upHistoryToken, upHistTokenProblem, upHistTokenSource
	savedMon := upMonitoringToken
	t.Cleanup(func() {
		upHistoryToken, upHistTokenProblem, upHistTokenSource = saved, savedProblem, savedSource
		upMonitoringToken = savedMon
	})
	const dsn = "user:pass@tcp(127.0.0.1:3306)/binlog_index"

	t.Setenv(historyTokenFileEnv, writeTokenFile(t, "watch-hist-tok\n"))
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv: %v", err)
	}
	opts := upConsoleOpts()
	if opts.HistoryToken != "watch-hist-tok" || opts.HistoryTokenProblem != "" || opts.MonitoringToken != "" {
		t.Fatalf("consoleOpts = (%q, %q, monitoring %q), want (watch-hist-tok, \"\", \"\")", opts.HistoryToken, opts.HistoryTokenProblem, opts.MonitoringToken)
	}
	cfg, err := upConsoleConfig(nil, dsn, opts, nil)
	if err != nil {
		t.Fatalf("upConsoleConfig: %v", err)
	}
	if cfg.HistoryToken != "watch-hist-tok" || cfg.HistoryTokenProblem != "" || cfg.MonitoringToken != "" {
		t.Fatalf("console.Config = (%q, %q, monitoring %q), want (watch-hist-tok, \"\", \"\")", cfg.HistoryToken, cfg.HistoryTokenProblem, cfg.MonitoringToken)
	}
	if !strings.Contains(cfg.HistoryTokenSource, historyTokenFileEnv) {
		t.Fatalf("console.Config.HistoryTokenSource = %q, want it to name %s", cfg.HistoryTokenSource, historyTokenFileEnv)
	}

	t.Setenv(historyTokenFileEnv, writeTokenFile(t, "a\nb\n"))
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv with an unusable token: %v, want the token off only", err)
	}
	cfg, err = upConsoleConfig(nil, dsn, upConsoleOpts(), nil)
	if err != nil {
		t.Fatalf("upConsoleConfig: %v", err)
	}
	if cfg.HistoryToken != "" || !strings.Contains(cfg.HistoryTokenProblem, historyTokenFileEnv) {
		t.Fatalf("console.Config = (%q, %q), want off with a reason naming %s", cfg.HistoryToken, cfg.HistoryTokenProblem, historyTokenFileEnv)
	}
}

// TestWatchStartsWithAHistoryTokenEqualToTheMonitoringToken: watch's web
// interface starts (so capture does too) with the history token off, an
// error in the log without the value, and the reason in /api/capabilities. A
// request carrying the value is answered as the monitoring token.
func TestWatchStartsWithAHistoryTokenEqualToTheMonitoringToken(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	clearHistoryEnv(t)
	saved, savedMon, savedTok := upHistoryToken, upMonitoringToken, upConsoleToken
	savedProblem, savedSource := upHistTokenProblem, upHistTokenSource
	t.Cleanup(func() {
		upHistoryToken, upMonitoringToken, upConsoleToken = saved, savedMon, savedTok
		upHistTokenProblem, upHistTokenSource = savedProblem, savedSource
	})
	var buf lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	t.Setenv("BINTRAIL_CONSOLE_TOKEN", "access-value")
	t.Setenv(monitoringTokenEnv, "Qz8shared8value")
	t.Setenv(historyTokenEnv, "Qz8shared8value")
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
	srv, err := console.New(cfg)
	if err != nil {
		t.Fatalf("console.New = %v, want watch to start with the history token off", err)
	}
	get := func(path, bearer string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "http://"+cfg.Listen+path, nil)
		req.Header.Set("Authorization", "Bearer "+bearer)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}
	rec := get("/api/capabilities", "access-value")
	var caps struct {
		Auth struct {
			HistoryToken string `json:"history_token"`
		} `json:"auth"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &caps); err != nil {
		t.Fatalf("capabilities = %d %s: %v", rec.Code, rec.Body, err)
	}
	want := "invalid: the history token from " + historyTokenEnv + " (console-history-token in dbtrail.cnf): it is the same as the monitoring token"
	if !strings.HasPrefix(caps.Auth.HistoryToken, want) {
		t.Errorf("history_token = %q, want it to start with %q", caps.Auth.HistoryToken, want)
	}
	log := buf.String()
	if !strings.Contains(log, "level=ERROR") || !strings.Contains(log, "same as the monitoring token") || strings.Contains(log, "Qz8shared8value") {
		t.Errorf("log = %q, want an ERROR with the reason and without the value", log)
	}
	if rec := get("/api/events", "Qz8shared8value"); rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "monitoring token") {
		t.Errorf("GET /api/events with the shared value = %d %s, want the monitoring token's 403", rec.Code, rec.Body)
	}
}

// TestReadHistoryTokenOffFile: the .off file beside a missing token file is
// the charts' way to say the token is off on purpose. With no .off file, a
// missing token file is still a file that cannot be read (a typo in a
// hand-written path stays a problem).
func TestReadHistoryTokenOffFile(t *testing.T) {
	for _, c := range []struct {
		name        string
		token, off  *string
		wantTok     string
		wantProblem string // "" = none; else the text after the source
	}{
		{name: "missing, no .off", wantProblem: historyTokenFileEnv + " names a file that cannot be read"},
		{name: "missing, empty .off", off: histPtr("")},
		{name: "missing, .off of one newline", off: histPtr("\n")},
		{name: "missing, .off same-as", off: histPtr("same-as:web-password\n"), wantProblem: "the key history-token of the Secret is the same as its web-password: give history-token a value of its own"},
		{name: "missing, .off same-as each key", off: histPtr("same-as:monitoring-token"), wantProblem: "the same as its monitoring-token"},
		{name: "missing, .off empty-value", off: histPtr("empty-value\n"), wantProblem: "the key history-token of the Secret is empty"},
		{name: "missing, .off copy-failed", off: histPtr("copy-failed\n"), wantProblem: "could not be copied"},
		{name: "missing, .off misnamed key", off: histPtr("misnamed-key:history_token\n"), wantProblem: "has no key history-token but has history_token"},
		{name: "missing, .off same-as an unknown key", off: histPtr("same-as:Qz7x\n"), wantProblem: "turned off by "},
		{name: "missing, .off misnamed key that is no key name", off: histPtr("misnamed-key:history token=x\n"), wantProblem: "turned off by "},
		{name: "missing, .off misnamed key without history", off: histPtr("misnamed-key:Qz7abc\n"), wantProblem: "turned off by "},
		{name: "missing, .off with free text", off: histPtr("the key history-token of the Secret is the same as its web-password\n"), wantProblem: "turned off by "},
		{name: "missing, .off with control bytes", off: histPtr("bad\x1b[31m reason\x00\n"), wantProblem: "turned off by "},
		{name: "token and .off both there", token: histPtr("hist-tok\n"), off: histPtr("stale reason\n"), wantTok: "hist-tok"},
		{name: "token there, no .off", token: histPtr("hist-tok\n"), wantTok: "hist-tok"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clearHistoryEnv(t)
			p := filepath.Join(t.TempDir(), "history-token")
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
			t.Setenv(historyTokenFileEnv, p)
			var buf lockedBuffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
			t.Cleanup(func() { slog.SetDefault(prev) })
			tok, source, problem := resolveHistoryToken()
			if tok != c.wantTok {
				t.Errorf("token = %q, want %q", tok, c.wantTok)
			}
			wantSource := "the file " + historyTokenFileEnv + " names (console-history-token-file in dbtrail.cnf)"
			switch {
			case c.wantProblem == "" && c.wantTok == "":
				if problem != "" || source != "" || strings.Contains(buf.String(), "history token") {
					t.Errorf("off on purpose: (%q, %q), log %q; want nothing at all", source, problem, buf.String())
				}
			case c.wantProblem == "":
				if problem != "" || strings.Contains(buf.String(), "history token") {
					t.Errorf("problem %q, log %q; want none", problem, buf.String())
				}
			default:
				if source != wantSource || !strings.HasPrefix(problem, wantSource+": ") || !strings.Contains(problem, c.wantProblem) {
					t.Errorf("(%q, %q); want the source and %q", source, problem, c.wantProblem)
				}
				if !strings.Contains(buf.String(), "level=ERROR") {
					t.Errorf("log = %q, want an ERROR", buf.String())
				}
			}
		})
	}
	// BINTRAIL_CONSOLE_HISTORY_TOKEN set beside the file: the .off file is
	// not read, and both set is the usual problem.
	clearHistoryEnv(t)
	p := filepath.Join(t.TempDir(), "history-token")
	if err := os.WriteFile(p+".off", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(historyTokenFileEnv, p)
	t.Setenv(historyTokenEnv, "hist-tok")
	if _, _, problem := readHistoryToken(); !strings.Contains(problem, "both") {
		t.Errorf("both set with a .off file: problem %q, want the both-set problem", problem)
	}
}

func histPtr(s string) *string { return &s }

// TestServeHandsTheHistoryTokenToTheConsole drives the REAL runServe with a
// history token equal to the access token: the refusal coming back proves the
// value reached console.Config.
func TestServeHandsTheHistoryTokenToTheConsole(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	clearHistoryEnv(t)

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
	t.Setenv(historyTokenEnv, "shared-value")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	serveCmd.SetContext(ctx)
	t.Cleanup(func() { serveCmd.SetContext(context.Background()) })

	err = runServe(serveCmd, nil)
	if err == nil || !strings.Contains(err.Error(), "the history token from "+historyTokenEnv+" (console-history-token in dbtrail.cnf): it is the same as the access token") {
		t.Fatalf("runServe = %v, want the refusal for a history token equal to the access token", err)
	}
}

// TestServeShowsAnUnusableHistoryTokenFile drives the REAL runServe with a
// history token file that cannot be read: serve starts, and
// /api/capabilities reports the token as invalid with the reason.
func TestServeShowsAnUnusableHistoryTokenFile(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	clearHistoryEnv(t)

	serversPath := filepath.Join(t.TempDir(), "servers.yaml")
	reg, err := console.LoadRegistry(serversPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Add(console.ServerEntry{Name: "wiring-test", DSN: "root:x@tcp(127.0.0.1:9)/bintrail_index"}); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := l.Addr().String()
	l.Close()

	origIndex, origListen, origToken := conIndexDSN, conListen, conToken
	origServers, origProfile := conServersFile, conProfile
	origBaselineDir, origBaselineS3, origAuth := conBaselineDir, conBaselineS3, conAuthFile
	t.Cleanup(func() {
		conIndexDSN, conListen, conToken = origIndex, origListen, origToken
		conServersFile, conProfile = origServers, origProfile
		conBaselineDir, conBaselineS3, conAuthFile = origBaselineDir, origBaselineS3, origAuth
	})
	conIndexDSN, conListen, conToken = "", listen, "serve-access-value"
	conServersFile, conProfile, conBaselineDir, conBaselineS3 = serversPath, "", "", ""
	conAuthFile = filepath.Join(t.TempDir(), "auth.yaml")
	t.Setenv(historyTokenFileEnv, filepath.Join(t.TempDir(), "no-such-history-token"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveCmd.SetContext(ctx)
	t.Cleanup(func() { serveCmd.SetContext(context.Background()) })
	done := make(chan error, 1)
	go func() { done <- runServe(serveCmd, nil) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("runServe did not return after cancel")
		}
	}()

	var body []byte
	deadline := time.Now().Add(15 * time.Second)
	for {
		req, _ := http.NewRequest("GET", "http://"+listen+"/api/capabilities", nil)
		req.Header.Set("Authorization", "Bearer serve-access-value")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			var b bytes.Buffer
			_, _ = b.ReadFrom(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				body = b.Bytes()
				break
			}
		}
		select {
		case err := <-done:
			t.Fatalf("runServe returned %v, want it to keep serving", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("serve never answered /api/capabilities")
		}
		time.Sleep(10 * time.Millisecond)
	}
	var caps struct {
		Auth struct {
			HistoryToken string `json:"history_token"`
		} `json:"auth"`
	}
	if err := json.Unmarshal(body, &caps); err != nil {
		t.Fatalf("capabilities %s: %v", body, err)
	}
	want := "invalid: the file " + historyTokenFileEnv + " names (console-history-token-file in dbtrail.cnf): " + historyTokenFileEnv + " names a file that cannot be read"
	if !strings.HasPrefix(caps.Auth.HistoryToken, want) {
		t.Errorf("history_token = %q, want it to start with %q", caps.Auth.HistoryToken, want)
	}
}

// TestHistoryTokenOffFileNeverShowsItsBytes: an operator who turns the token
// off by renaming the token file to .off has the token in it. The value
// reaches neither the problem, the log, /api/capabilities, nor the reminder
// an unmatched Bearer logs.
func TestHistoryTokenOffFileNeverShowsItsBytes(t *testing.T) {
	const secret = "Qz0aB1cD2eF3gH4iJ5kL6mN7oP8qR9sT0uV1wX2yZ3aB4cD5eF6gH7iJ8kL9mN0p"
	if len(secret) != 64 {
		t.Fatalf("fixture is %d bytes, want 64", len(secret))
	}
	for _, content := range []string{secret + "\n", "misnamed-key:" + secret, "same-as:" + secret, secret[:32] + " " + secret[32:]} {
		clearConsoleEnv(t)
		clearMonitoringEnv(t)
		clearHistoryEnv(t)
		var buf lockedBuffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
		p := filepath.Join(t.TempDir(), "history-token")
		if err := os.WriteFile(p+".off", []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(historyTokenFileEnv, p)
		tok, source, problem := resolveHistoryToken()
		if tok != "" || !strings.Contains(problem, "turned off by "+p+".off") {
			t.Errorf("%q: (%q, %q), want off and a reason naming the file", content, tok, problem)
		}
		srv, err := console.New(console.Config{Listen: "127.0.0.1:8090", Token: "access-value", HistoryTokenProblem: problem, HistoryTokenSource: source, AuthPath: filepath.Join(t.TempDir(), "auth.yaml")})
		if err != nil {
			t.Fatal(err)
		}
		do := func(path, bearer string) string {
			req := httptest.NewRequest("GET", "http://127.0.0.1:8090"+path, nil)
			req.Header.Set("Authorization", "Bearer "+bearer)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			return rec.Body.String()
		}
		caps := do("/api/capabilities", "access-value")
		if !strings.Contains(caps, "invalid: ") {
			t.Errorf("%q: capabilities %s, want the token invalid", content, caps)
		}
		do("/api/events", "some-other-value")
		slog.SetDefault(prev)
		for _, part := range []string{secret, secret[:32], secret[32:]} {
			for where, s := range map[string]string{"problem": problem, "capabilities": caps, "log": buf.String()} {
				if strings.Contains(s, part) {
					t.Errorf("%q: the %s holds the file's bytes %q", content, where, part)
				}
			}
		}
	}
}
