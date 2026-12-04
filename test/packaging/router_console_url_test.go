package packaging

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// consoleURLLine is the line a new installation's settings file has since
// 0.163.1 (#3507), and the one postinstall adds to a settings file from
// before it.
const consoleURLLine = "BINTRAIL_ROUTER_CONSOLE_URL=http://127.0.0.1:8090"

// The line postinstall adds is the template's own, so an upgraded settings
// file and a new one name the same address.
func TestPackaging_theRouterConsoleURLLineIsTheTemplates(t *testing.T) {
	env := read(t, filepath.Join(pkgDir, "bintrail-console.env"))
	if !strings.Contains(env, "\n"+consoleURLLine+"\n") {
		t.Errorf("the settings file template has no line %s", consoleURLLine)
	}
	post := read(t, filepath.Join(pkgDir, "postinstall.sh"))
	if !strings.Contains(post, "'"+consoleURLLine+"'") {
		t.Errorf("postinstall.sh does not add %s", consoleURLLine)
	}
	// Added before the router is restarted, so the restart an upgrade does
	// anyway, and only to a router that runs, is the one that reads it.
	add, restart := strings.Index(post, "'"+consoleURLLine+"'"), strings.Index(post, "systemctl try-restart bintrail-router.service")
	if add < 0 || restart < 0 || add > restart {
		t.Errorf("the line must be added before the router's restart: added at %d, restart at %d", add, restart)
	}
}

// An upgrade from before 0.163.1 kept a settings file without the line, so
// the web console's login could not log in to the MySQL port. postinstall
// adds it, and only to a file where nothing names it: a line the operator
// wrote, emptied (which turns it off) or commented out, or an option file
// that sets it, is their choice.
func TestPackaging_postinstallAddsTheRouterConsoleURLOnlyWhereNothingNamesIt(t *testing.T) {
	const added = "Added " + consoleURLLine + " to "
	for _, tc := range []struct {
		name      string
		settings  string
		options   string // "" = no option file
		want      string // the file after; "" = unchanged
		elsewhere bool   // the web interface is not where the line says: say so
	}{
		{name: "no line", settings: "BINTRAIL_INDEX_DSN=u:p@tcp(db:3306)/idx\n",
			want: "BINTRAIL_INDEX_DSN=u:p@tcp(db:3306)/idx\n" + consoleURLLine + "\n"},
		{name: "no newline at the end", settings: "BINTRAIL_INDEX_DSN=u:p@tcp(db:3306)/idx",
			want: "BINTRAIL_INDEX_DSN=u:p@tcp(db:3306)/idx\n" + consoleURLLine + "\n"},
		{name: "an empty file", settings: "", want: consoleURLLine + "\n"},
		{name: "a blank last line", settings: "A=1\n\n", want: "A=1\n\n" + consoleURLLine + "\n"},
		{name: "empty, which turns it off", settings: "A=1\nBINTRAIL_ROUTER_CONSOLE_URL=\n"},
		{name: "an address of their own", settings: "BINTRAIL_ROUTER_CONSOLE_URL=https://console.internal:8443\nA=1\n"},
		{name: "commented out", settings: "#BINTRAIL_ROUTER_CONSOLE_URL=http://127.0.0.1:8090\n"},
		{name: "commented out, with spaces", settings: "  #  BINTRAIL_ROUTER_CONSOLE_URL = http://127.0.0.1:8090\n"},
		{name: "spaces before the name", settings: "   BINTRAIL_ROUTER_CONSOLE_URL=http://10.0.0.5:8090\n"},
		{name: "spaces around the equals sign", settings: "BINTRAIL_ROUTER_CONSOLE_URL =\n"},
		{name: "in lower case", settings: "bintrail_router_console_url=http://10.0.0.5:8090\n"},
		{name: "a longer name that starts the same", settings: "BINTRAIL_ROUTER_CONSOLE_URL_OLD=x\n",
			want: "BINTRAIL_ROUTER_CONSOLE_URL_OLD=x\n" + consoleURLLine + "\n"},
		{name: "a name that ends the same", settings: "XBINTRAIL_ROUTER_CONSOLE_URL=x\n",
			want: "XBINTRAIL_ROUTER_CONSOLE_URL=x\n" + consoleURLLine + "\n"},
		{name: "named in a comment's prose only", settings: "# the router reads BINTRAIL_ROUTER_CONSOLE_URL (see the docs)\n",
			want: "# the router reads BINTRAIL_ROUTER_CONSOLE_URL (see the docs)\n" + consoleURLLine + "\n"},
		{name: "set in the option file", settings: "A=1\n", options: "[dbtrail]\nrouter-console-url = http://10.0.0.5:8090\n"},
		{name: "set in the option file, emptied", settings: "A=1\n", options: "[dbtrail]\nrouter-console-url =\n"},
		{name: "set in the option file, loose and with underscores", settings: "A=1\n", options: "[dbtrail]\n  loose_Router_Console_URL=x\n"},
		{name: "the option file as shipped, every option commented out", settings: "A=1\n",
			options: "[dbtrail]\n#router-console-url = http://127.0.0.1:8090\n; router-console-url = x\n", want: "A=1\n" + consoleURLLine + "\n"},

		// The router sends the console's password to the address: only where
		// the web interface is.
		{name: "the web interface where the template puts it", settings: "BINTRAIL_CONSOLE_LISTEN=127.0.0.1:8090\n",
			want: "BINTRAIL_CONSOLE_LISTEN=127.0.0.1:8090\n" + consoleURLLine + "\n"},
		{name: "the web interface on every address, port 8090", settings: "BINTRAIL_CONSOLE_LISTEN=0.0.0.0:8090\n",
			want: "BINTRAIL_CONSOLE_LISTEN=0.0.0.0:8090\n" + consoleURLLine + "\n"},
		{name: "the web interface's address quoted, with spaces", settings: "BINTRAIL_CONSOLE_LISTEN = \"127.0.0.1:8090\"  \n",
			want: "BINTRAIL_CONSOLE_LISTEN = \"127.0.0.1:8090\"  \n" + consoleURLLine + "\n"},
		{name: "the web interface's line commented out", settings: "#BINTRAIL_CONSOLE_LISTEN=127.0.0.1:9999\n",
			want: "#BINTRAIL_CONSOLE_LISTEN=127.0.0.1:9999\n" + consoleURLLine + "\n"},
		{name: "the web interface on another port", settings: "BINTRAIL_CONSOLE_LISTEN=127.0.0.1:9090\n", elsewhere: true},
		{name: "the web interface moved by a later line", settings: "BINTRAIL_CONSOLE_LISTEN=127.0.0.1:8090\nBINTRAIL_CONSOLE_LISTEN=127.0.0.1:9090\n", elsewhere: true},
		{name: "the web interface on one other address", settings: "BINTRAIL_CONSOLE_LISTEN=10.0.0.5:8090\n", elsewhere: true},
		{name: "the web interface over https", settings: "BINTRAIL_CONSOLE_TLS_CERT=/etc/bintrail/tls/c.pem\n", elsewhere: true},
		{name: "an empty certificate line", settings: "BINTRAIL_CONSOLE_TLS_CERT=\n",
			want: "BINTRAIL_CONSOLE_TLS_CERT=\n" + consoleURLLine + "\n"},
		{name: "the option file moves the web interface", settings: "A=1\n", options: "[dbtrail]\nconsole-listen = 127.0.0.1:9090\n", elsewhere: true},
		{name: "the option file gives it a certificate", settings: "A=1\n", options: "[dbtrail]\nconsole_tls_cert=/c.pem\n", elsewhere: true},
	} {
		for _, args := range [][]string{{"configure", "0.162.0"}, {"2"}} {
			t.Run(tc.name+"/"+strings.Join(args, " "), func(t *testing.T) {
				dir := t.TempDir()
				settings := filepath.Join(dir, "bintrail-console.env")
				if err := os.WriteFile(settings, []byte(tc.settings), 0o600); err != nil {
					t.Fatal(err)
				}
				env := []string{"BINTRAIL_PKG_SETTINGS=" + settings}
				if tc.options != "" {
					options := filepath.Join(dir, "dbtrail.cnf")
					if err := os.WriteFile(options, []byte(tc.options), 0o644); err != nil {
						t.Fatal(err)
					}
					env = append(env, "BINTRAIL_PKG_OPTIONS="+options)
				}
				before, err := os.Stat(settings)
				if err != nil {
					t.Fatal(err)
				}
				_, out := runScriptEnv(t, "postinstall.sh", env, args...)

				want := tc.want
				if want == "" {
					want = tc.settings
				}
				if got := read(t, settings); got != want {
					t.Errorf("the settings file is\n%q\nwant\n%q", got, want)
				}
				if n := strings.Count(out, added); n != map[bool]int{true: 1}[tc.want != ""] {
					t.Errorf("said it added the line %d times; output:\n%s", n, out)
				}
				if got := strings.Contains(out, "BINTRAIL_ROUTER_CONSOLE_URL was not added to "+settings+": the web interface is not at http://127.0.0.1:8090 here."); got != tc.elsewhere {
					t.Errorf("said the web interface is elsewhere = %v, want %v; output:\n%s", got, tc.elsewhere, out)
				}
				if tc.want != "" && !strings.Contains(out, added+settings+": ") {
					t.Errorf("the line does not name the file; output:\n%s", out)
				}
				after, err := os.Stat(settings)
				if err != nil {
					t.Fatal(err)
				}
				if !os.SameFile(before, after) {
					t.Error("the settings file was replaced, not added to: its owner and mode are not the operator's any more")
				}
				if after.Mode().Perm() != 0o600 {
					t.Errorf("mode %o, want 0600: the file holds the index DSN's password", after.Mode().Perm())
				}

				// A second run (the next upgrade) finds the line it added.
				_, out = runScriptEnv(t, "postinstall.sh", env, args...)
				if got := read(t, settings); got != want {
					t.Errorf("a second run changed the file to\n%q", got)
				}
				if strings.Contains(out, added) {
					t.Errorf("a second run added it again; output:\n%s", out)
				}
			})
		}
	}
}

// No settings file (a first install, where it was just placed from the
// template, has the line already): nothing is created and nothing said.
func TestPackaging_postinstallAddsNoRouterConsoleURLWithoutASettingsFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "bintrail-console.env")
	_, out := runScriptEnv(t, "postinstall.sh", []string{"BINTRAIL_PKG_SETTINGS=" + missing}, "configure", "0.162.0")
	if _, err := os.Lstat(missing); err == nil {
		t.Error("postinstall created a settings file holding only the router line")
	}
	if strings.Contains(out, "BINTRAIL_ROUTER_CONSOLE_URL") {
		t.Errorf("said something about a file that is not there:\n%s", out)
	}
}

// A settings file it cannot write to does not fail the package: the upgrade
// goes on, and says what to add by hand.
func TestPackaging_postinstallSaysSoWhenItCannotAddTheRouterConsoleURL(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes to a read-only file")
	}
	settings := filepath.Join(t.TempDir(), "bintrail-console.env")
	if err := os.WriteFile(settings, []byte("A=1\n"), 0o400); err != nil {
		t.Fatal(err)
	}
	_, out := runScriptEnv(t, "postinstall.sh", []string{"BINTRAIL_PKG_SETTINGS=" + settings}, "2")
	if got := read(t, settings); got != "A=1\n" {
		t.Errorf("the file changed: %q", got)
	}
	for _, want := range []string{"WARNING: could not add " + consoleURLLine + " to " + settings + ".", "sudo systemctl restart bintrail-router"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}
