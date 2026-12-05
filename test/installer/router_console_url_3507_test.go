package installer

import (
	"regexp"
	"strings"
	"testing"
)

// The router checks the web console's login with the web interface at
// BINTRAIL_ROUTER_CONSOLE_URL (#3507). An installation without Docker ends
// with exactly one such line, naming the address the installer says the web
// interface answers at, and a re-run (the installer's upgrade, which also
// rewrites the file's DSN line) neither drops it nor adds a second.
func TestServerInstaller_theRouterNamesTheWebInterfaceTheInstallSetsUp(t *testing.T) {
	urlRE := regexp.MustCompile(`(?m)^BINTRAIL_ROUTER_CONSOLE_URL=(.*)$`)
	answering := regexp.MustCompile(`answering at (http://\S+)`)
	root := newServerRoot(t)
	for _, run := range []string{"first run", "re-run"} {
		r := mustInstall(t, root)
		env := r.file(t, "etc/bintrail/bintrail-console.env")
		lines := urlRE.FindAllStringSubmatch(env, -1)
		if len(lines) != 1 {
			t.Fatalf("%s: %d BINTRAIL_ROUTER_CONSOLE_URL lines, want 1:\n%s", run, len(lines), env)
		}
		m := answering.FindStringSubmatch(r.out)
		if m == nil {
			t.Fatalf("%s: the installer does not say where the web interface answers:\n%s", run, r.out)
		}
		if got := strings.TrimSpace(lines[0][1]); got != m[1] {
			t.Errorf("%s: the router checks logins at %s, and the web interface answers at %s", run, got, m[1])
		}
	}
}
