package consoleapp

import (
	"bytes"
	"context"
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
		name      string
		env, file string // file is the file's CONTENT; "" = no file variable
		noFile    bool   // the file variable names a path that does not exist
		want      string
		warnHas   string // "" = no warning expected
	}{
		{name: "nothing set", want: ""},
		{name: "env value", env: "mon-tok", want: "mon-tok"},
		{name: "env value with spaces and newline around it", env: "  mon-tok \n", want: "mon-tok"},
		{name: "file with a trailing newline", file: "mon-tok\n", want: "mon-tok"},
		{name: "file with spaces and CRLF around it", file: "  mon-tok\r\n", want: "mon-tok"},
		{name: "env of spaces only", env: "   ", warnHas: monitoringTokenEnv + " holds only spaces"},
		{name: "env of two lines", env: "a\nb", warnHas: "more than one line"},
		{name: "empty file", file: "\n", warnHas: "holds no token"},
		{name: "file of two lines", file: "a\nb\n", warnHas: "more than one line"},
		{name: "file that cannot be read", noFile: true, warnHas: monitoringTokenFileEnv + " names a file that cannot be read"},
		{name: "both set", env: "x", file: "y", warnHas: "both " + monitoringTokenEnv + " and " + monitoringTokenFileEnv},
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
			var warn bytes.Buffer
			got := readMonitoringToken(&warn)
			if got != c.want {
				t.Errorf("token = %q, want %q", got, c.want)
			}
			if c.warnHas == "" {
				if warn.Len() != 0 {
					t.Errorf("unexpected warning: %s", warn.String())
				}
				return
			}
			if !strings.Contains(warn.String(), c.warnHas) || !strings.Contains(warn.String(), "starts without a monitoring token") {
				t.Errorf("warning = %q, want it to contain %q and say the token is off", warn.String(), c.warnHas)
			}
		})
	}
}

// TestWatchHandsTheMonitoringTokenToTheConsole drives watch's chain: the file
// variable -> resolveUpConsoleEnv -> upConsoleOpts -> upConsoleConfig.
func TestWatchHandsTheMonitoringTokenToTheConsole(t *testing.T) {
	clearConsoleEnv(t)
	clearMonitoringEnv(t)
	saved := upMonitoringToken
	t.Cleanup(func() { upMonitoringToken = saved })

	t.Setenv(monitoringTokenFileEnv, writeTokenFile(t, "watch-mon-tok\n"))
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv: %v", err)
	}
	opts := upConsoleOpts()
	if opts.MonitoringToken != "watch-mon-tok" {
		t.Fatalf("consoleOpts.MonitoringToken = %q, want watch-mon-tok", opts.MonitoringToken)
	}
	cfg, err := upConsoleConfig(nil, "user:pass@tcp(127.0.0.1:3306)/binlog_index", opts, nil)
	if err != nil {
		t.Fatalf("upConsoleConfig: %v", err)
	}
	if cfg.MonitoringToken != "watch-mon-tok" {
		t.Fatalf("console.Config.MonitoringToken = %q, want watch-mon-tok", cfg.MonitoringToken)
	}

	// An unusable value is a warning and the token stays off; resolving does
	// not fail (watch captures, and must start).
	t.Setenv(monitoringTokenFileEnv, filepath.Join(t.TempDir(), "missing"))
	if err := resolveUpConsoleEnv(&cobra.Command{}); err != nil {
		t.Fatalf("resolveUpConsoleEnv with an unreadable token file: %v, want a warning only", err)
	}
	if upMonitoringToken != "" {
		t.Fatalf("upMonitoringToken = %q after an unreadable file, want off", upMonitoringToken)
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
