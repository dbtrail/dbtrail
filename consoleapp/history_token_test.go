package consoleapp

import (
	"bytes"
	"context"
	"log/slog"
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
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	clearHistoryEnv(t)
	if tok, _, problem := resolveHistoryToken(); tok != "" || problem != "" || buf.Len() != 0 {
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

// TestWatchRefusesAHistoryTokenEqualToTheMonitoringToken: watch does not
// start when the two values are equal, and says which variable to edit.
func TestWatchRefusesAHistoryTokenEqualToTheMonitoringToken(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	clearHistoryEnv(t)
	saved, savedMon, savedTok := upHistoryToken, upMonitoringToken, upConsoleToken
	t.Cleanup(func() { upHistoryToken, upMonitoringToken, upConsoleToken = saved, savedMon, savedTok })
	t.Setenv("BINTRAIL_CONSOLE_TOKEN", "access-value")
	t.Setenv(monitoringTokenEnv, "shared-value")
	t.Setenv(historyTokenEnv, "shared-value")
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
	if err == nil || !strings.Contains(err.Error(), "same as the monitoring token") {
		t.Fatalf("console.New = %v, want the refusal that stops watch", err)
	}
	if !strings.Contains(err.Error(), "the history token from "+historyTokenEnv+" (console-history-token in dbtrail.cnf)") {
		t.Errorf("refusal %q does not name the variable the value came from", err)
	}
}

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
	if err == nil || !strings.Contains(err.Error(), "the history token from") || !strings.Contains(err.Error(), "same as the access token") {
		t.Fatalf("runServe = %v, want the refusal for a history token equal to the access token", err)
	}
}
