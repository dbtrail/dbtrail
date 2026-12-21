package consoleapp

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/console"
)

// The monitoring token's command-line side: where its value comes from
// (environment or file, trimmed, one line), what an unusable value does (a
// warning, never a stop), and that serve and watch both hand it to the web
// interface.

func clearMonitoringEnv(t *testing.T) {
	t.Helper()
	t.Setenv(monitoringTokenEnv, "")
	t.Setenv(monitoringTokenFileEnv, "")
}

func writeTokenFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "monitoring-token")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReadMonitoringToken(t *testing.T) {
	cases := []struct {
		name       string
		env, file  string // file is the file's CONTENT; "" = no file variable
		noFile     bool   // the file variable names a path that does not exist
		want       string
		problemHas string // "" = no problem expected
	}{
		{name: "nothing set", want: ""},
		{name: "env value", env: "mon-tok", want: "mon-tok"},
		{name: "env value with spaces and newline around it", env: "  mon-tok \n", want: "mon-tok"},
		{name: "file with a trailing newline", file: "mon-tok\n", want: "mon-tok"},
		{name: "file with spaces and CRLF around it", file: "  mon-tok\r\n", want: "mon-tok"},
		{name: "env of spaces only", env: "   ", problemHas: monitoringTokenEnv + " holds only spaces"},
		{name: "env of two lines", env: "a\nb", problemHas: "more than one line"},
		{name: "empty file", file: "\n", problemHas: "holds no token"},
		{name: "file of two lines", file: "a\nb\n", problemHas: "more than one line"},
		{name: "file that cannot be read", noFile: true, problemHas: monitoringTokenFileEnv + " names a file that cannot be read"},
		{name: "both set", env: "x", file: "y", problemHas: "both " + monitoringTokenEnv + " and " + monitoringTokenFileEnv},
		{name: "env with a space inside", env: "mon tok", problemHas: monitoringTokenEnv + " (console-monitoring-token in dbtrail.cnf) holds a character"},
		{name: "env copied with its header word", env: "Bearer mon-tok", problemHas: monitoringTokenEnv + " (console-monitoring-token in dbtrail.cnf) holds a character"},
		{name: "env with a tab inside", env: "mon\ttok", problemHas: "U+0009"},
		{name: "file with a byte-order mark", file: "\ufeffmon-tok\n", problemHas: "the file " + monitoringTokenFileEnv + " names"},
		{name: "file with a NUL byte", file: "mon\x00tok\n", problemHas: "U+0000"},
		{name: "file with a non-ASCII letter", file: "mön-tok\n", problemHas: "U+00F6"},
		{name: "file with a space inside", file: "mon tok\n", problemHas: "U+0020"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clearMonitoringEnv(t)
			if c.env != "" {
				t.Setenv(monitoringTokenEnv, c.env)
			}
			switch {
			case c.noFile:
				t.Setenv(monitoringTokenFileEnv, filepath.Join(t.TempDir(), "missing"))
			case c.file != "":
				t.Setenv(monitoringTokenFileEnv, writeTokenFile(t, c.file))
			}
			got, source, problem := readMonitoringToken()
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
			// Every problem starts with where the value came from, its
			// dbtrail.cnf key included: the file when _FILE is set, else the
			// variable.
			wantSource := monitoringTokenEnv + " (console-monitoring-token in dbtrail.cnf)"
			if c.file != "" || c.noFile {
				wantSource = "the file " + monitoringTokenFileEnv + " names (console-monitoring-token-file in dbtrail.cnf)"
			}
			if source != wantSource || !strings.HasPrefix(problem, wantSource) {
				t.Errorf("source %q, problem %q; want both to name %q", source, problem, wantSource)
			}
		})
	}
}

// TestResolveMonitoringTokenLogsTheProblem: a value that cannot be used is a
// slog warning that names the reason, and nothing is logged when none is set.
func TestResolveMonitoringTokenLogsTheProblem(t *testing.T) {
	var buf lockedBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	clearMonitoringEnv(t)
	if tok, _, problem := resolveMonitoringToken(); tok != "" || problem != "" || strings.Contains(buf.String(), "monitoring token") {
		t.Fatalf("nothing set: (%q, %q), log %q; want nothing", tok, problem, buf.String())
	}
	t.Setenv(monitoringTokenEnv, "Bearer mon-tok")
	tok, _, problem := resolveMonitoringToken()
	if tok != "" || problem == "" {
		t.Fatalf("(%q, %q), want off with a problem", tok, problem)
	}
	// ERROR, so --log-level error still shows a credential the operator set
	// and DBTrail turned off.
	log := buf.String()
	if !strings.Contains(log, "level=ERROR") || !strings.Contains(log, "monitoring token is set but cannot be used") || !strings.Contains(log, monitoringTokenEnv) {
		t.Errorf("log = %q, want an ERROR naming the token and %s", log, monitoringTokenEnv)
	}
}

// TestWatchHandsTheMonitoringTokenToTheConsole drives watch's chain: the file
// variable -> resolveUpConsoleEnv -> upConsoleOpts -> upConsoleConfig, for a
// usable value and for one that is not (off, with its reason carried along).
func TestWatchHandsTheMonitoringTokenToTheConsole(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	saved, savedProblem, savedSource := upMonitoringToken, upMonTokenProblem, upMonTokenSource
	t.Cleanup(func() { upMonitoringToken, upMonTokenProblem, upMonTokenSource = saved, savedProblem, savedSource })
	const dsn = "user:pass@tcp(127.0.0.1:3306)/binlog_index"

	t.Setenv(monitoringTokenFileEnv, writeTokenFile(t, "watch-mon-tok\n"))
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv: %v", err)
	}
	opts := upConsoleOpts()
	if opts.MonitoringToken != "watch-mon-tok" || opts.MonitoringTokenProblem != "" {
		t.Fatalf("consoleOpts = (%q, %q), want (watch-mon-tok, \"\")", opts.MonitoringToken, opts.MonitoringTokenProblem)
	}
	cfg, err := upConsoleConfig(nil, dsn, opts, nil)
	if err != nil {
		t.Fatalf("upConsoleConfig: %v", err)
	}
	if cfg.MonitoringToken != "watch-mon-tok" || cfg.MonitoringTokenProblem != "" {
		t.Fatalf("console.Config = (%q, %q), want (watch-mon-tok, \"\")", cfg.MonitoringToken, cfg.MonitoringTokenProblem)
	}
	if !strings.Contains(cfg.MonitoringTokenSource, monitoringTokenFileEnv) {
		t.Fatalf("console.Config.MonitoringTokenSource = %q, want it to name %s", cfg.MonitoringTokenSource, monitoringTokenFileEnv)
	}

	// An unusable value leaves the token off with its reason; resolving does
	// not fail (watch captures, and must start).
	t.Setenv(monitoringTokenFileEnv, writeTokenFile(t, "Bearer watch-mon-tok\n"))
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv with an unusable token: %v, want the token off only", err)
	}
	opts = upConsoleOpts()
	cfg, err = upConsoleConfig(nil, dsn, opts, nil)
	if err != nil {
		t.Fatalf("upConsoleConfig: %v", err)
	}
	if cfg.MonitoringToken != "" || !strings.Contains(cfg.MonitoringTokenProblem, monitoringTokenFileEnv) {
		t.Fatalf("console.Config = (%q, %q), want off with a reason naming %s", cfg.MonitoringToken, cfg.MonitoringTokenProblem, monitoringTokenFileEnv)
	}
}

// TestWatchRefusesAMonitoringTokenEqualToTheAccessToken pins that watch does
// not start, capture included, when the two values are equal. Intended: the
// program holding the "read-only" value would otherwise hold full access, and
// a warning in a log nobody reads would not tell its operator.
func TestWatchRefusesAMonitoringTokenEqualToTheAccessToken(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	saved, savedTok := upMonitoringToken, upConsoleToken
	t.Cleanup(func() { upMonitoringToken, upConsoleToken = saved, savedTok })
	t.Setenv("BINTRAIL_CONSOLE_TOKEN", "shared-value")
	t.Setenv(monitoringTokenEnv, "shared-value")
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
	if err == nil || !strings.Contains(err.Error(), "same as the access token") {
		t.Fatalf("console.New = %v, want the refusal that stops watch", err)
	}
	// The refusal names where the value came from, so the operator edits
	// the right place.
	if !strings.Contains(err.Error(), "the monitoring token from "+monitoringTokenEnv+" (console-monitoring-token in dbtrail.cnf)") {
		t.Errorf("refusal %q does not name the variable the value came from", err)
	}
}

// TestServeHandsTheMonitoringTokenToTheConsole drives the REAL runServe with a
// monitoring token equal to the access token. console.New refuses that, so
// the refusal coming back proves the value reached console.Config; if serve
// dropped it, runServe would start and serve until the deadline below.
func TestServeHandsTheMonitoringTokenToTheConsole(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)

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
	t.Setenv(monitoringTokenEnv, "shared-value")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	serveCmd.SetContext(ctx)
	t.Cleanup(func() { serveCmd.SetContext(context.Background()) })

	err = runServe(serveCmd, nil)
	if err == nil || !strings.Contains(err.Error(), "same as the access token") {
		t.Fatalf("runServe = %v, want the refusal for a monitoring token equal to the access token", err)
	}
}
