package consoleapp

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The follower listener serves each server's passwords: it is served only
// with a token, and beyond this machine only with a certificate (#3888).
func TestReadFollowExportConfig_3888(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		env     map[string]string
		on      bool
		wantErr string // "" = served
	}{
		{name: "not asked for", env: nil, on: false},
		{name: "token and certificate", on: true, env: map[string]string{
			followListenEnv: "0.0.0.0:8443", followTokenFileEnv: tokenFile, followTLSCertEnv: "c.pem", followTLSKeyEnv: "k.pem"}},
		{name: "this machine, no certificate", on: true, env: map[string]string{
			followListenEnv: "127.0.0.1:8443", followTokenEnv: "tok"}},
		{name: "no token", on: true, wantErr: "no token is set", env: map[string]string{
			followListenEnv: "127.0.0.1:8443"}},
		{name: "other machines, no certificate", on: true, wantErr: "clear text", env: map[string]string{
			followListenEnv: "0.0.0.0:8443", followTokenEnv: "tok"}},
		{name: "every address, no certificate", on: true, wantErr: "clear text", env: map[string]string{
			followListenEnv: ":8443", followTokenEnv: "tok"}},
		{name: "a certificate with no key", on: true, wantErr: "go together", env: map[string]string{
			followListenEnv: "0.0.0.0:8443", followTokenEnv: "tok", followTLSCertEnv: "c.pem"}},
		{name: "a token file that is not there", on: true, wantErr: "cannot be read", env: map[string]string{
			followListenEnv: "127.0.0.1:8443", followTokenFileEnv: filepath.Join(dir, "missing")}},
		{name: "not an address", on: true, wantErr: "is not an address", env: map[string]string{
			followListenEnv: "8443", followTokenEnv: "tok"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, k := range []string{followListenEnv, followTokenEnv, followTokenFileEnv, followTLSCertEnv, followTLSKeyEnv} {
				t.Setenv(k, tc.env[k])
			}
			cfg, on, err := readFollowExportConfig()
			if on != tc.on {
				t.Fatalf("on = %v, want %v", on, tc.on)
			}
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("err = %v, want one that says %q", err, tc.wantErr)
			}
			if tc.on && err == nil && cfg.token != "tok" {
				t.Errorf("token = %q", cfg.token)
			}
		})
	}
}

// follow asks over https, or this machine: the answers hold passwords.
func TestCheckFollowFrom_3888(t *testing.T) {
	for from, wantErr := range map[string]string{
		"https://dbtrail:8443":      "",
		"http://127.0.0.1:8443":     "",
		"http://localhost:8443":     "",
		"http://[::1]:8443":         "",
		"http://dbtrail:8443":       "Use https",
		"http://10.0.0.7:8443":      "Use https",
		"":                          "--from is required",
		"dbtrail:8443":              "is not an address",
		"ftp://dbtrail":             "is not an address",
		"https://":                  "is not an address",
		"http://127.0.0.1.evil:80/": "Use https",
	} {
		err := checkFollowFrom(from)
		switch {
		case wantErr == "" && err != nil:
			t.Errorf("%q refused: %v", from, err)
		case wantErr != "" && (err == nil || !strings.Contains(err.Error(), wantErr)):
			t.Errorf("%q: err = %v, want one that says %q", from, err, wantErr)
		}
	}
}

// The files that travel are the ones a router reads, and no login file.
func TestFollowFiles_3888(t *testing.T) {
	got := followFiles("/var/lib/bintrail/console-servers.yaml", "")
	want := map[string]string{
		followFileServers:     "/var/lib/bintrail/console-servers.yaml",
		followFilePort:        "/var/lib/bintrail/console-mysql-port.yaml",
		followFilePortCert:    "/var/lib/bintrail/console-mysql-port-cert.pem",
		followFilePortKey:     "/var/lib/bintrail/console-mysql-port-key.pem",
		followFileSQLSettings: "/var/lib/bintrail/console-sql-settings.json",
	}
	if len(got) != len(want) {
		t.Fatalf("files = %v", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	for name, p := range got {
		if strings.Contains(p, "auth") || strings.Contains(p, "mcp-token") || strings.Contains(p, "console-cli") {
			t.Errorf("%s names %s: a login file must not travel", name, p)
		}
	}
	// The router's status token travels only where a file is named for it.
	with := followFiles("/var/lib/bintrail/console-servers.yaml", " /var/lib/bintrail/router-status-token ")
	if with[followFileStatusToken] != "/var/lib/bintrail/router-status-token" || len(with) != len(want)+1 {
		t.Errorf("with a status token file: %v", with)
	}
}
