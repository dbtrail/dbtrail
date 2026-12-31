package packaging

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const pkgDir = "../../build/packaging/bintrail-console"

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A path the release config names and the tree does not have fails the
// release at tag push, after the tag exists. Nothing on a pull request builds
// the packages, so this is the check that runs before.
func TestPackaging_everyFileTheReleaseConfigNamesExists(t *testing.T) {
	cfg := read(t, "../../build/.goreleaser.yaml")
	re := regexp.MustCompile(`(?m)^\s+(?:- src|preinstall|postinstall|preremove|postremove):\s+(\S+)\s*$`)
	found := re.FindAllStringSubmatch(cfg, -1)
	var scripts int
	// A link's src is where it points on the installed machine, not a file
	// of this tree. It is checked as that: it must point at a program this
	// same config installs, or the package ships a link to nothing.
	links := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^\s+- src:\s+(/\S+)\n\s+dst:\s+(/\S+)\n\s+type:\s+symlink\s*$`).FindAllStringSubmatch(cfg, -1) {
		links[m[1]] = true
		bindir, name := filepath.Dir(m[1]), filepath.Base(m[1])
		if !regexp.MustCompile(`(?m)^\s+bindir:\s+`+regexp.QuoteMeta(bindir)+`\s*$`).MatchString(cfg) ||
			!regexp.MustCompile(`(?m)^\s+binary:\s+`+regexp.QuoteMeta(name)+`\s*$`).MatchString(cfg) {
			t.Errorf("build/.goreleaser.yaml links %s to %s, and no package here installs a program there", m[2], m[1])
		}
	}
	for _, m := range found {
		if links[m[1]] {
			continue
		}
		if _, err := os.Stat(filepath.Join("../..", m[1])); err != nil {
			t.Errorf("build/.goreleaser.yaml names %s: %v", m[1], err)
		}
		if strings.HasSuffix(m[1], ".sh") {
			scripts++
		}
	}
	if scripts != 4 {
		t.Fatalf("found %d maintainer scripts in build/.goreleaser.yaml, want 4: the pattern above no longer reads the file", scripts)
	}
}

// The unit and the release config are two files that must agree on three
// paths. Each is asserted from the other side.
func TestPackaging_theUnitMatchesWhatThePackageInstalls(t *testing.T) {
	cfg := read(t, "../../build/.goreleaser.yaml")
	unit := read(t, filepath.Join(pkgDir, "bintrail-console.service"))
	env := read(t, filepath.Join(pkgDir, "bintrail-console.env"))

	line := func(key string) string {
		t.Helper()
		m := regexp.MustCompile(`(?m)^` + key + `=(.*)$`).FindStringSubmatch(unit)
		if m == nil {
			t.Fatalf("the unit has no %s= line", key)
		}
		return m[1]
	}

	if !strings.Contains(cfg, "bindir: /usr/bin\n") {
		t.Fatal("build/.goreleaser.yaml no longer installs binaries to /usr/bin")
	}
	if got := line("ExecStart"); got != "/usr/bin/bintrail-console watch" {
		t.Errorf("ExecStart=%s, want the packaged binary running watch", got)
	}
	// The live settings file is created by postinstall from the shipped copy,
	// never owned by the package: an owned file the operator edited makes
	// dpkg stop and ask on the first upgrade that changes the shipped text.
	envFile := line("EnvironmentFile")
	post := read(t, filepath.Join(pkgDir, "postinstall.sh"))
	if !strings.Contains(post, "settings="+envFile+"\n") {
		t.Errorf("the unit reads %s, which postinstall.sh does not create", envFile)
	}
	if strings.Contains(cfg, "dst: "+envFile) {
		t.Errorf("the package owns %s; ship a copy and let postinstall.sh place it", envFile)
	}
	const shipped = "/usr/share/bintrail-console/bintrail-console.env"
	if !strings.Contains(cfg, "dst: "+shipped+"\n") || !strings.Contains(post, shipped) {
		t.Errorf("the package and postinstall.sh must agree on the shipped copy %s", shipped)
	}
	state := "/var/lib/" + line("StateDirectory")
	if !strings.Contains(cfg, "dst: "+state+"\n") {
		t.Errorf("the unit's state folder %s is not a folder the package creates", state)
	}
	if got := line("WorkingDirectory"); got != state {
		t.Errorf("WorkingDirectory=%s, want %s", got, state)
	}
	if got := line("Restart"); got != "always" {
		t.Errorf("Restart=%s: an exit that reports no error would end capture until someone noticed", got)
	}
	if got := line("User"); got != "bintrail" {
		t.Errorf("User=%s, want the account preinstall.sh creates", got)
	}

	// Every path the settings file sets must be inside the folder the service
	// may write to, or the first save fails with a permission error.
	var paths int
	for _, l := range strings.Split(env, "\n") {
		name, value, ok := strings.Cut(l, "=")
		if !ok || strings.HasPrefix(l, "#") || !strings.HasPrefix(value, "/") {
			continue
		}
		paths++
		if !strings.HasPrefix(value, state+"/") {
			t.Errorf("%s=%s is outside %s", name, value, state)
		}
	}
	if paths != 5 {
		t.Errorf("the settings file sets %d paths, want 5", paths)
	}
	if !regexp.MustCompile(`(?m)^BINTRAIL_INDEX_DSN=$`).MatchString(env) {
		t.Error("the settings file must ship BINTRAIL_INDEX_DSN empty: a placeholder DSN would start a service pointed at nothing")
	}
}

// stub writes stand-ins for the tools the scripts call. Each one records its
// arguments; getent answers from EXISTING (space separated names). systemctl
// answers is-enabled from ENABLED, and is-active from ACTIVE: "yes", "no", or
// "once" for a service that is running when asked and gone after a restart.
// bintrail-router.service answers is-active from ROUTER_ACTIVE instead, so a
// case can have one service running and the other not; its "starts" is a
// service that is not running until it is enabled and started.
// bintrail-pg-router.service answers the same way from PG_ROUTER_ACTIVE.
func stub(t *testing.T) (path, log string) {
	t.Helper()
	dir := t.TempDir()
	log = filepath.Join(dir, "calls.log")
	rec := "#!/bin/sh\necho \"$(basename \"$0\") $*\" >> \"$STUB_LOG\"\n"
	for name, body := range map[string]string{
		"systemctl": rec + `started=$STUB_LOG.router-started
case "$*" in "enable --now bintrail-router.service")
  [ "$ENABLE_FAILS" = yes ] && exit 1
  : > "$STUB_LOG.router-started" ;;
"enable --now bintrail-pg-router.service")
  [ "$PG_ENABLE_FAILS" = yes ] && exit 1
  : > "$STUB_LOG.pg-router-started" ;; esac
case "$1" in
  is-enabled) [ "$ENABLED" = yes ] ;;
  is-active) state=$ACTIVE; mark=$STUB_LOG.asked
    case "$*" in
      *bintrail-router.service*) state=$ROUTER_ACTIVE; mark=$STUB_LOG.router-asked ;;
      *bintrail-pg-router.service*) state=$PG_ROUTER_ACTIVE; mark=$STUB_LOG.pg-router-asked; started=$STUB_LOG.pg-router-started ;;
    esac
    case "$state" in
      yes) exit 0 ;;
      once) [ ! -e "$mark" ] && : > "$mark" ;;
      starts) [ -e "$started" ] ;;
      *) exit 1 ;;
    esac ;;
esac
`,
		"groupadd": rec,
		"useradd":  rec,
		"install":  rec,
		"rm":       rec,
		"rmdir":    rec,
		"sleep":    "#!/bin/sh\n",
		"getent":   "#!/bin/sh\ncase \" $EXISTING \" in *\" $1:$2 \"*) exit 0 ;; esac\nexit 2\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return dir, log
}

func runScript(t *testing.T, script string, existing string, args ...string) (calls, out string) {
	t.Helper()
	return runScriptEnv(t, script, []string{"EXISTING=" + existing}, args...)
}

func runScriptEnv(t *testing.T, script string, env []string, args ...string) (calls, out string) {
	t.Helper()
	bin, log := stub(t)
	cmd := exec.Command("/bin/sh", append([]string{filepath.Join(pkgDir, script)}, args...)...)
	// The marker that says the router was started once lives in /etc, which a
	// test cannot write: every run gets one of its own, absent unless the case
	// names another.
	cmd.Env = append([]string{"PATH=" + bin + ":/usr/bin:/bin", "STUB_LOG=" + log,
		"BINTRAIL_ROUTER_MARKER=" + filepath.Join(filepath.Dir(log), "router-started-once"),
		"BINTRAIL_PG_ROUTER_MARKER=" + filepath.Join(filepath.Dir(log), "pg-router-started-once"),
		// The settings and option files the router line is added to, absent
		// unless the case names its own: never this host's /etc.
		"BINTRAIL_PKG_SETTINGS=" + filepath.Join(filepath.Dir(log), "no-settings.env"),
		"BINTRAIL_PKG_OPTIONS=" + filepath.Join(filepath.Dir(log), "no-options.cnf")}, env...)
	b, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v\n%s", script, args, err, b)
	}
	c, _ := os.ReadFile(log)
	return string(c), string(b)
}

func TestPackaging_preinstallCreatesTheAccountOnceAndLeavesAnExistingOneAlone(t *testing.T) {
	calls, _ := runScript(t, "preinstall.sh", "", "install")
	if !strings.Contains(calls, "groupadd --system bintrail\n") ||
		!strings.Contains(calls, "useradd --system --gid bintrail --home-dir /var/lib/bintrail ") {
		t.Errorf("a first install must create the group and the account, got:\n%s", calls)
	}
	calls, _ = runScript(t, "preinstall.sh", "group:bintrail passwd:bintrail", "upgrade", "0.102.0")
	if calls != "" {
		t.Errorf("an existing account must not be touched, got:\n%s", calls)
	}
	calls, _ = runScript(t, "preinstall.sh", "group:bintrail", "1")
	if strings.Contains(calls, "groupadd") || !strings.Contains(calls, "useradd") {
		t.Errorf("an existing group with no account must get only the account, got:\n%s", calls)
	}
}

// The three scripts below do nothing where systemd is not running, which is
// how they tell: the folder is an absolute path the scripts cannot be pointed
// away from, so these run on Linux hosts with systemd (CI) only.
func needSystemd(t *testing.T) {
	t.Helper()
	if _, err := os.Stat("/run/systemd/system"); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatal("CI runs on a host with no systemd, so the scripts' systemctl branches are not tested anywhere")
		}
		t.Skip("no systemd on this host: the scripts exit before calling systemctl")
	}
}

// The settings file is placed before the systemd check, so this runs on any
// host. The stand-in for install records the call; the real file is never
// written (the test host has no /etc/bintrail/bintrail-console.env).
func TestPackaging_postinstallPlacesTheSettingsFileOnlyWhenThereIsNone(t *testing.T) {
	if _, err := os.Stat("/etc/bintrail/bintrail-console.env"); err == nil {
		t.Skip("this host has a real settings file, which the script must leave alone")
	}
	calls, _ := runScript(t, "postinstall.sh", "", "configure")
	want := "install -m 0600 /usr/share/bintrail-console/bintrail-console.env /etc/bintrail/bintrail-console.env\n"
	if !strings.Contains(calls, want) {
		t.Errorf("want the shipped copy placed with mode 0600, got:\n%s", calls)
	}
	post := read(t, filepath.Join(pkgDir, "postinstall.sh"))
	if !strings.Contains(post, `if [ ! -e "$settings" ]; then`) {
		t.Error("postinstall.sh must place the settings file only when none exists: an upgrade would overwrite the index DSN")
	}
}

// The option file (#2671) is placed the way the settings file is: from the
// shipped copy, only when there is none. Readable by every user: it holds
// nothing yet, and every user's commands read it.
func TestPackaging_postinstallPlacesTheOptionFileOnlyWhenThereIsNone(t *testing.T) {
	if _, err := os.Lstat("/etc/dbtrail/dbtrail.cnf"); err == nil {
		t.Skip("this host has a real option file, which the script must leave alone")
	}
	calls, _ := runScript(t, "postinstall.sh", "", "configure")
	want := "install -m 0644 /usr/share/bintrail-console/dbtrail.cnf /etc/dbtrail/dbtrail.cnf\n"
	if !strings.Contains(calls, want) {
		t.Errorf("want the shipped option file placed with mode 0644, got:\n%s", calls)
	}
	post := read(t, filepath.Join(pkgDir, "postinstall.sh"))
	if !strings.Contains(post, `if [ ! -e "$options" ] && [ ! -L "$options" ]; then`) {
		t.Error("postinstall.sh must place the option file only when none exists: an upgrade would overwrite the operator's")
	}
	cfg := read(t, "../../build/.goreleaser.yaml")
	if !strings.Contains(cfg, "- src: build/packaging/bintrail-console/dbtrail.cnf\n        dst: /usr/share/bintrail-console/dbtrail.cnf\n") {
		t.Error("the package does not ship the option file where postinstall.sh copies it from")
	}
}

func TestPackaging_postinstallStartsNothingOnAFirstInstallAndRestartsOnAnUpgrade(t *testing.T) {
	needSystemd(t)
	for _, tc := range []struct {
		name            string
		args            []string
		active, enabled string
		restart, hint   bool
		warn            bool
	}{
		{"deb first install", []string{"configure"}, "no", "no", false, true, false},
		{"deb first install, empty version", []string{"configure", ""}, "no", "no", false, true, false},
		{"rpm first install", []string{"1"}, "no", "no", false, true, false},
		{"deb upgrade, running", []string{"configure", "0.102.0"}, "yes", "yes", true, false, false},
		{"rpm upgrade, running", []string{"2"}, "yes", "yes", true, false, false},
		{"upgrade, stopped by the operator", []string{"2"}, "no", "yes", false, false, false},
		{"upgrade from a version with no service", []string{"configure", "0.102.0"}, "no", "no", false, true, false},
		{"deb reinstall after a removal", []string{"configure", "0.103.0"}, "no", "no", false, true, false},
		{"upgrade, and it does not come back", []string{"2"}, "once", "yes", true, false, true},
		// A first install over a service that already runs, from a unit the
		// operator wrote: it is theirs to restart.
		{"first install, their own unit running", []string{"1"}, "yes", "yes", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls, out := runScriptEnv(t, "postinstall.sh", []string{"ACTIVE=" + tc.active, "ENABLED=" + tc.enabled, "ROUTER_ACTIVE=starts"}, tc.args...)
			if !strings.Contains(calls, "systemctl daemon-reload\n") {
				t.Errorf("want a daemon-reload, got:\n%s", calls)
			}
			if got := strings.Contains(calls, "try-restart bintrail-console.service"); got != tc.restart {
				t.Errorf("restart = %v, want %v; calls:\n%s", got, tc.restart, calls)
			}
			if regexp.MustCompile(`(?m)^systemctl (enable|start).*bintrail-console\.service`).MatchString(calls) {
				t.Errorf("an install must never enable or start the capture service, got:\n%s", calls)
			}
			if got := strings.Contains(out, "systemctl enable --now bintrail-console"); got != tc.hint {
				t.Errorf("how-to-start hint printed = %v, want %v; output:\n%s", got, tc.hint, out)
			}
			if got := strings.Contains(out, "did not come back"); got != tc.warn {
				t.Errorf("did-not-come-back warning printed = %v, want %v; output:\n%s", got, tc.warn, out)
			}
		})
	}
}

func TestPackaging_preremoveStopsTheServiceOnARemovalAndNeverOnAnUpgrade(t *testing.T) {
	needSystemd(t)
	for _, tc := range []struct {
		arg  string
		stop bool
	}{
		{"remove", true},          // deb
		{"0", true},               // rpm, last version removed
		{"upgrade", false},        // deb
		{"1", false},              // rpm
		{"deconfigure", false},    // deb
		{"failed-upgrade", false}, // deb
	} {
		t.Run(tc.arg, func(t *testing.T) {
			calls, _ := runScript(t, "preremove.sh", "", tc.arg)
			if got := strings.Contains(calls, "systemctl disable --now bintrail-console.service"); got != tc.stop {
				t.Errorf("stopped = %v, want %v; calls:\n%s", got, tc.stop, calls)
			}
			if !tc.stop && calls != "" {
				t.Errorf("an upgrade must not touch the running service, got:\n%s", calls)
			}
		})
	}
}

func TestPackaging_postremoveDeletesOnlyTheSettingsFileAndOnlyOnAPurge(t *testing.T) {
	// purge runs before the systemd check, so it is tested on any host.
	calls, _ := runScript(t, "postremove.sh", "", "purge")
	if !strings.Contains(calls, "rm -f /etc/bintrail/bintrail-console.env /etc/bintrail/.router-started /etc/bintrail/.pg-router-started\n") {
		t.Errorf("a purge must delete the settings file, got:\n%s", calls)
	}
	// The option file goes on a purge; the folder only if nothing else (a
	// license) is in it.
	if !strings.Contains(calls, "rm -f /etc/dbtrail/dbtrail.cnf\n") || strings.Contains(calls, "rm -rf") {
		t.Errorf("a purge must delete the option file and only it, got:\n%s", calls)
	}
	for _, arg := range []string{"remove", "upgrade", "0", "1", "purge"} {
		calls, _ := runScript(t, "postremove.sh", "", arg)
		if strings.Contains(calls, "/var/lib/bintrail") || strings.Contains(calls, "userdel") {
			t.Errorf("postremove %s must leave the saved state and the account, got:\n%s", arg, calls)
		}
		if arg != "purge" && strings.Contains(calls, "rm") {
			t.Errorf("postremove %s must delete nothing, got:\n%s", arg, calls)
		}
	}
	needSystemd(t)
	for _, arg := range []string{"remove", "upgrade", "0", "1"} {
		if calls, _ := runScript(t, "postremove.sh", "", arg); calls != "systemctl daemon-reload\n" {
			t.Errorf("postremove %s: want only a daemon-reload, got:\n%s", arg, calls)
		}
	}
}

// The router's unit is a second service of the same package. It runs the same
// binary as the same account from the same settings file, so the two read the
// same servers file, and it must not hang off the capture service: it is a
// service of its own so that restarting capture does not drop its connections.
func TestPackaging_theRouterUnitRunsBesideTheCaptureUnitAndNotUnderIt(t *testing.T) {
	cfg := read(t, "../../build/.goreleaser.yaml")
	capture := read(t, filepath.Join(pkgDir, "bintrail-console.service"))
	router := read(t, filepath.Join(pkgDir, "bintrail-router.service"))
	line := func(unit, key string) string {
		t.Helper()
		m := regexp.MustCompile(`(?m)^`+key+`=(.*)$`).FindAllStringSubmatch(unit, -1)
		if len(m) != 1 {
			t.Fatalf("want one %s= line in the unit, found %d", key, len(m))
		}
		return m[0][1]
	}
	if !strings.Contains(cfg, "dst: /usr/lib/systemd/system/bintrail-router.service\n") {
		t.Error("the package does not install bintrail-router.service where systemd reads units")
	}
	if got := line(router, "ExecStart"); got != "/usr/bin/bintrail-console router" {
		t.Errorf("ExecStart=%s, want the packaged binary running router", got)
	}
	if cmd := read(t, "../../consoleapp/router.go"); !strings.Contains(cmd, "Use:   \"router\",") {
		t.Error("consoleapp/router.go no longer declares the router command the unit starts")
	}
	for _, key := range []string{"EnvironmentFile", "User", "Group", "WorkingDirectory"} {
		if got, want := line(router, key), line(capture, key); got != want {
			t.Errorf("%s=%s in the router unit, %s in the capture unit: the two would read different files", key, got, want)
		}
	}
	// The folder belongs to the capture unit, which creates it. A second
	// StateDirectory= here would have systemd reset its mode from this unit.
	if strings.Contains(router, "\nStateDirectory") {
		t.Error("the router unit must not declare the state folder: the capture unit owns it")
	}
	if got := line(router, "Restart"); got != "always" {
		t.Errorf("Restart=%s: applications connect through this port", got)
	}
	if got := line(router, "Delegate"); got != "yes" {
		t.Errorf("Delegate=%s: without it a statement on the copy has no memory ceiling of its own", got)
	}
	// Read-only unless the settings file says otherwise. Environment= is the
	// default and EnvironmentFile= overrides it, whatever their order.
	if got := line(router, "Environment"); !strings.HasPrefix(got, "BINTRAIL_CONSOLE_ROUTE_READ_ONLY=1 ") {
		t.Errorf("Environment=%s, want the router read-only by default", got)
	}
	// The router says its numbers on an address, and the web interface reads
	// them from one: the two units must name the same, or the panel is empty
	// on a stock install.
	if !strings.HasSuffix(line(router, "Environment"), " BINTRAIL_ROUTER_METRICS_ADDR=127.0.0.1:9091") {
		t.Error("the router unit does not turn its numbers on at 127.0.0.1:9091")
	}
	if !strings.Contains(capture, "\nEnvironment=BINTRAIL_CONSOLE_ROUTER_URL=http://127.0.0.1:9091\n") {
		t.Error("the capture unit does not read the router's numbers from 127.0.0.1:9091")
	}
	for _, l := range strings.Split(router, "\n") {
		if strings.HasPrefix(l, "#") {
			continue
		}
		if strings.Contains(l, "bintrail-console.service") {
			t.Errorf("the router unit names the capture unit in %q: restarting capture must not touch the router", l)
		}
	}
}

// The MySQL port is answered by the router and by nothing else, so the package
// starts it: on a first install, and on the first upgrade that brings it (the
// capture service of the version before answered the port itself). The marker
// says that happened, so a router its operator stopped stays stopped. One that
// runs is restarted, as the capture service is. And a router that is not
// running after either is said, with where to look.
func TestPackaging_postinstallStartsTheRouterOnceAndRestartsARunningOne(t *testing.T) {
	needSystemd(t)
	for _, tc := range []struct {
		name            string
		args            []string
		capture, router string
		marked          bool
		restart, start  bool
		warn            bool
		enableFails     bool
	}{
		{"deb first install", []string{"configure"}, "no", "starts", false, false, true, false, false},
		{"rpm first install", []string{"1"}, "no", "starts", false, false, true, false, false},
		{"first upgrade that brings the router", []string{"configure", "0.103.1"}, "yes", "starts", false, false, true, false, false},
		{"rpm first upgrade that brings the router", []string{"2"}, "yes", "starts", false, false, true, false, false},
		{"first install, and the router does not start", []string{"1"}, "no", "no", false, false, true, true, false},
		{"deb upgrade, router running", []string{"configure", "0.104.0"}, "yes", "yes", true, true, false, false, false},
		{"rpm upgrade, router running", []string{"2"}, "yes", "yes", true, true, false, false, false},
		{"upgrade, router running and capture stopped", []string{"2"}, "no", "yes", true, true, false, false, false},
		{"upgrade, router running, marker lost", []string{"2"}, "yes", "yes", false, true, false, false, false},
		{"upgrade, router stopped by the operator", []string{"2"}, "yes", "no", true, false, false, false, false},
		{"reinstall, router stopped by the operator", []string{"configure"}, "no", "no", true, false, false, false, false},
		{"upgrade, and the router does not come back", []string{"2"}, "yes", "once", true, true, false, true, false},
		{"first install, their own router unit running", []string{"1"}, "no", "yes", false, false, true, false, false},
		// Enabling did not work (a masked unit, no systemd to talk to): it is
		// said, nothing claims it started, and no marker stops the next try.
		{"first install, and the router cannot be enabled", []string{"1"}, "no", "no", false, false, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "router-started-once")
			if tc.marked {
				if err := os.WriteFile(marker, nil, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			calls, out := runScriptEnv(t, "postinstall.sh", []string{"ACTIVE=" + tc.capture, "ROUTER_ACTIVE=" + tc.router, "ENABLED=yes", "BINTRAIL_ROUTER_MARKER=" + marker, "ENABLE_FAILS=" + map[bool]string{true: "yes"}[tc.enableFails]}, tc.args...)
			if got := strings.Contains(calls, "try-restart bintrail-router.service"); got != tc.restart {
				t.Errorf("router restart = %v, want %v; calls:\n%s", got, tc.restart, calls)
			}
			if got := strings.Contains(calls, "systemctl enable --now bintrail-router.service\n"); got != tc.start {
				t.Errorf("router enabled and started = %v, want %v; calls:\n%s", got, tc.start, calls)
			}
			// The folder the unit works in must be there before the router
			// starts: the capture unit, which creates it, may never have run.
			if tc.start {
				mk, en := strings.Index(calls, "install -d -o bintrail -g bintrail -m 0750 /var/lib/bintrail"), strings.Index(calls, "systemctl enable --now bintrail-router.service")
				if _, err := os.Stat("/var/lib/bintrail"); err != nil && (mk < 0 || mk > en) {
					t.Errorf("the working folder is not created before the router starts; calls:\n%s", calls)
				}
			}
			if got := strings.Contains(out, "could not be enabled"); got != tc.enableFails {
				t.Errorf("said enabling failed = %v, want %v; output:\n%s", got, tc.enableFails, out)
			}
			if got := strings.Contains(out, "started now"); got != (tc.start && !tc.enableFails) {
				t.Errorf("said the router was started = %v, want %v; output:\n%s", got, tc.start, out)
			}
			if got := strings.Contains(out, "bintrail-router is not running"); got != tc.warn {
				t.Errorf("router warning printed = %v, want %v; output:\n%s", got, tc.warn, out)
			}
			if strings.Contains(out, "bintrail-console did not come back") {
				t.Errorf("the capture service was fine in every case here, got:\n%s", out)
			}
			if _, err := os.Stat(marker); (err == nil) == tc.enableFails {
				t.Errorf("marker there = %v after the script: it must be there unless enabling failed, or the next upgrade starts a stopped router again (or never retries one that did not start)", err == nil)
			}
		})
	}
}

func TestPackaging_preremoveStopsTheRouterOnARemoval(t *testing.T) {
	needSystemd(t)
	for _, arg := range []string{"remove", "0"} {
		calls, _ := runScript(t, "preremove.sh", "", arg)
		if !regexp.MustCompile(`(?m)^systemctl disable --now .*bintrail-router\.service`).MatchString(calls) {
			t.Errorf("preremove %s must stop and disable the router, got:\n%s", arg, calls)
		}
		// And forget that it was started once: the package stopped it, so an
		// install after this removal must start it again.
		if !regexp.MustCompile(`(?m)^rm -f \S*router-started`).MatchString(calls) {
			t.Errorf("preremove %s must remove the started-once marker, got:\n%s", arg, calls)
		}
	}
}

// `dbtrail` is the name people type. The package and both images must carry
// it as a link to the one program, or the commands the program suggests
// ("dbtrail snapshot run shop") name something that is not installed.
func TestPackaging_dbtrailIsInstalledBesideTheProgram(t *testing.T) {
	cfg := read(t, "../../build/.goreleaser.yaml")
	if !regexp.MustCompile(`(?m)^\s+- src:\s+/usr/bin/bintrail-console\n\s+dst:\s+/usr/bin/dbtrail\n\s+type:\s+symlink\s*$`).MatchString(cfg) {
		t.Error("the bintrail-console package does not install /usr/bin/dbtrail as a link to /usr/bin/bintrail-console")
	}
	for _, f := range []string{"../../build/Dockerfile.bintrail-console", "../../build/Dockerfile.bintrail-console.goreleaser"} {
		df := read(t, f)
		// Made as root, then back to the service's account: the base image
		// already runs as that account, which cannot write to /usr/local/bin.
		if !regexp.MustCompile(`(?m)^USER root\nRUN ln -s bintrail-console /usr/local/bin/dbtrail\nUSER bintrail\n`).MatchString(df) {
			t.Errorf("%s does not link /usr/local/bin/dbtrail to bintrail-console as root and return to the bintrail user", f)
		}
		if !strings.Contains(df, "/usr/local/bin/bintrail-console") {
			t.Errorf("%s no longer installs /usr/local/bin/bintrail-console, which the dbtrail link points at", f)
		}
	}
}

// The PostgreSQL router is a third unit of the package: the packaged binary
// running pg-router, with the capture unit's settings file, account and
// folder, installed where systemd reads units.
func TestPackaging_thePGRouterUnit(t *testing.T) {
	cfg := read(t, "../../build/.goreleaser.yaml")
	capture := read(t, filepath.Join(pkgDir, "bintrail-console.service"))
	unit := read(t, filepath.Join(pkgDir, "bintrail-pg-router.service"))
	line := func(u, key string) string {
		t.Helper()
		m := regexp.MustCompile(`(?m)^`+key+`=(.*)$`).FindAllStringSubmatch(u, -1)
		if len(m) != 1 {
			t.Fatalf("want one %s= line in the unit, found %d", key, len(m))
		}
		return m[0][1]
	}
	if !strings.Contains(cfg, "src: build/packaging/bintrail-console/bintrail-pg-router.service\n        dst: /usr/lib/systemd/system/bintrail-pg-router.service\n") {
		t.Error("the package does not install bintrail-pg-router.service where systemd reads units")
	}
	if got := line(unit, "ExecStart"); got != "/usr/bin/bintrail-console pg-router" {
		t.Errorf("ExecStart=%s, want the packaged binary running pg-router", got)
	}
	if cmd := read(t, "../../consoleapp/pgrouter.go"); !strings.Contains(cmd, "Use:   \"pg-router\",") {
		t.Error("consoleapp/pgrouter.go no longer declares the pg-router command the unit starts")
	}
	for _, key := range []string{"EnvironmentFile", "User", "Group", "WorkingDirectory"} {
		if got, want := line(unit, key), line(capture, key); got != want {
			t.Errorf("%s=%s, want the capture unit's %s", key, got, want)
		}
	}
	// Not under the capture unit: restarting capture must not drop its
	// connections.
	for _, key := range []string{"PartOf", "BindsTo", "Requires"} {
		if regexp.MustCompile(`(?m)^` + key + `=`).MatchString(unit) {
			t.Errorf("the unit has a %s= line: it must not hang off another service", key)
		}
	}
	// The settings it reads are named in the settings file the package ships.
	env := read(t, filepath.Join(pkgDir, "bintrail-console.env"))
	for _, name := range []string{"BINTRAIL_PG_ROUTER_LISTEN=127.0.0.1:5433", "BINTRAIL_PG_ROUTER_TLS_CERT=", "BINTRAIL_PG_ROUTER_TLS_KEY=", "BINTRAIL_PG_ROUTER_WORKERS=", "BINTRAIL_PG_ROUTER_THREADS=", "BINTRAIL_PG_ROUTER_MAX_CONNECTIONS="} {
		if !strings.Contains(env, "\n#"+name) {
			t.Errorf("the settings file does not name %s, commented out", name)
		}
	}
	for _, name := range regexp.MustCompile(`BINTRAIL_PG_ROUTER_[A-Z_]+`).FindAllString(env, -1) {
		if !strings.Contains(read(t, "../../consoleapp/pgrouter.go"), `"`+name+`"`) {
			t.Errorf("the settings file names %s, which pg-router does not read", name)
		}
	}
}

// The package starts the PostgreSQL router once, as it does the router, with
// a marker of its own: one stopped by its operator stays stopped, one that
// runs is restarted on an upgrade, and one that is not running after either
// is said.
func TestPackaging_postinstallStartsThePGRouterOnceAndRestartsARunningOne(t *testing.T) {
	needSystemd(t)
	for _, tc := range []struct {
		name           string
		args           []string
		pg             string
		marked         bool
		restart, start bool
		warn           bool
		enableFails    bool
	}{
		{"first install", []string{"configure"}, "starts", false, false, true, false, false},
		{"rpm first install", []string{"1"}, "starts", false, false, true, false, false},
		{"the first upgrade that brings it", []string{"2"}, "starts", false, false, true, false, false},
		{"first install, and it does not start", []string{"1"}, "no", false, false, true, true, false},
		{"upgrade, running", []string{"2"}, "yes", true, true, false, false, false},
		{"upgrade, running, marker lost", []string{"configure", "0.132.0"}, "yes", false, true, false, false, false},
		{"upgrade, stopped by the operator", []string{"2"}, "no", true, false, false, false, false},
		{"upgrade, and it does not come back", []string{"2"}, "once", true, true, false, true, false},
		{"first install, and it cannot be enabled", []string{"1"}, "no", false, false, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "pg-router-started-once")
			if tc.marked {
				if err := os.WriteFile(marker, nil, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			calls, out := runScriptEnv(t, "postinstall.sh", []string{"ACTIVE=yes", "ROUTER_ACTIVE=yes", "PG_ROUTER_ACTIVE=" + tc.pg, "ENABLED=yes",
				"BINTRAIL_PG_ROUTER_MARKER=" + marker, "PG_ENABLE_FAILS=" + map[bool]string{true: "yes"}[tc.enableFails]}, tc.args...)
			if got := strings.Contains(calls, "try-restart bintrail-pg-router.service"); got != tc.restart {
				t.Errorf("restart = %v, want %v; calls:\n%s", got, tc.restart, calls)
			}
			if got := strings.Contains(calls, "systemctl enable --now bintrail-pg-router.service\n"); got != tc.start {
				t.Errorf("enabled and started = %v, want %v; calls:\n%s", got, tc.start, calls)
			}
			if got := strings.Contains(out, "bintrail-pg-router service did not enable"); got != tc.enableFails {
				t.Errorf("said enabling failed = %v, want %v; output:\n%s", got, tc.enableFails, out)
			}
			if got := strings.Contains(out, "bintrail-pg-router\nservice, which runs from now on"); got != (tc.start && !tc.enableFails) {
				t.Errorf("said it was started = %v, want %v; output:\n%s", got, tc.start && !tc.enableFails, out)
			}
			if got := strings.Contains(out, "bintrail-pg-router is not running"); got != tc.warn {
				t.Errorf("warning printed = %v, want %v; output:\n%s", got, tc.warn, out)
			}
			// Nothing here is about the MySQL port's router, which runs.
			if strings.Contains(out, "bintrail-router is not running") || strings.Contains(out, "could not be enabled") {
				t.Errorf("the router was fine in every case here, got:\n%s", out)
			}
			if _, err := os.Stat(marker); (err == nil) == tc.enableFails {
				t.Errorf("marker there = %v after the script: it must be there unless enabling failed", err == nil)
			}
		})
	}
}

func TestPackaging_preremoveStopsThePGRouterOnARemoval(t *testing.T) {
	needSystemd(t)
	for _, arg := range []string{"remove", "0"} {
		calls, _ := runScript(t, "preremove.sh", "", arg)
		if !regexp.MustCompile(`(?m)^systemctl disable --now .*bintrail-pg-router\.service`).MatchString(calls) {
			t.Errorf("preremove %s must stop and disable the PostgreSQL router, got:\n%s", arg, calls)
		}
		if !regexp.MustCompile(`(?m)^rm -f .*pg-router-started`).MatchString(calls) {
			t.Errorf("preremove %s must remove its started-once marker, got:\n%s", arg, calls)
		}
	}
	for _, arg := range []string{"upgrade", "1"} {
		if calls, _ := runScript(t, "preremove.sh", "", arg); strings.Contains(calls, "bintrail-pg-router") {
			t.Errorf("preremove %s is an upgrade and must not touch the PostgreSQL router, got:\n%s", arg, calls)
		}
	}
}

// The Linux binaries carry their own C++ library (#3391): without it they need
// the build machine's libstdc++ (GCC 12 on ubuntu-22.04) and do not start on
// RHEL, Rocky Linux and AlmaLinux 9. Every build points CGO_LDFLAGS at the
// folder of its architecture that scripts/static-libstdcxx.sh makes, before
// the builds, and runs scripts/check-release-binary.sh on what it built.
// Nothing on a pull request builds the release, so this is the check that
// runs before a tag.
func TestPackaging_linuxBinariesCarryTheirCxxLibrary(t *testing.T) {
	cfg := read(t, "../../build/.goreleaser.yaml")
	script := read(t, "../../scripts/static-libstdcxx.sh")
	if !strings.Contains(script, "\nDIR=/tmp/dbtrail-static-libstdcxx\n") {
		t.Fatal("scripts/static-libstdcxx.sh no longer makes its folders under /tmp/dbtrail-static-libstdcxx, which the config names")
	}
	if !regexp.MustCompile(`(?m)^before:\n  hooks:\n(    - .*\n)*    - bash scripts/static-libstdcxx\.sh\n`).MatchString(cfg) {
		t.Error("build/.goreleaser.yaml does not run scripts/static-libstdcxx.sh before the builds")
	}
	start, end := strings.Index(cfg, "\nbuilds:\n"), strings.Index(cfg, "\narchives:\n")
	if start < 0 || end < start {
		t.Fatal("no builds: section followed by archives: in build/.goreleaser.yaml")
	}
	blocks := strings.Split(cfg[start:end], "\n  - id: ")[1:]
	if len(blocks) != 5 {
		t.Fatalf("found %d builds, want 5 (bintrail, bintrail-mcp, bintrail-console, bintrail-pg, bintrail-mongo): the split above no longer reads the file", len(blocks))
	}
	for _, b := range blocks {
		id := strings.SplitN(b, "\n", 2)[0]
		over := strings.Index(b, "\n    overrides:\n")
		if over < 0 {
			t.Errorf("%s: no overrides: block for arm64", id)
			continue
		}
		if !strings.Contains(b[:over], "\n      - CGO_LDFLAGS=-L/tmp/dbtrail-static-libstdcxx/amd64 -static-libgcc\n") {
			t.Errorf("%s: the amd64 build does not link the C++ library in", id)
		}
		if !strings.Contains(b[over:], "\n          - CGO_LDFLAGS=-L/tmp/dbtrail-static-libstdcxx/arm64 -static-libgcc\n") {
			t.Errorf("%s: the arm64 build does not link the C++ library in", id)
		}
		if !strings.Contains(b, "\n    hooks:\n      post:\n        - cmd: bash scripts/check-release-binary.sh \"{{ .Path }}\"\n") {
			t.Errorf("%s: the built binary is not checked by scripts/check-release-binary.sh", id)
		}
	}
}
