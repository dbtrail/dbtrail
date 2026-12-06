package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"os/user"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/console"
)

// `port connect` (#3440): the mysql client, already logged in to the MySQL
// port. The port's password is shown once, when it is made, and people lost
// it among the other passwords of the quick start. Root on DBTrail's machine
// can read the port's saved setting (console-mysql-port.yaml, 0600), so this
// command takes the password from there and runs the client with an option
// file that holds it: the password is never typed, never on a command line
// ps shows, and never printed.
//
// The saved setting is the one source of the password, read again each run,
// so a password replaced in the web interface needs nothing more.
//
// Where files go is a matter of who controls the folder. The setting lives
// in the daemon's folder (/var/lib/bintrail), which its own account owns:
// root reads it, after checking what it opened, and never writes or runs
// anything there. The file the client reads is written in a new 0700 folder
// of the caller for the one run, and removed after it. The file kept for
// later (`mysql --defaults-file=...` by hand) is in the caller's own
// ~/.config/dbtrail, checked to be the caller's.

// portClientDirName and portClientFileName are the kept option file, in the
// caller's home: /root/.config/dbtrail/port.cnf under sudo.
const (
	portClientDirName  = ".config/dbtrail"
	portClientFileName = "port.cnf"
)

// historyStoreClient is the mysql client of the history store that
// install-server.sh sets up (a MySQL 8.4 of DBTrail's own). On such a
// machine it is there even when no client package is installed.
const historyStoreClient = "/opt/dbtrail-history/current/bin/mysql"

// noLoginPathFile is what MYSQL_TEST_LOGIN_FILE names for the client: a
// file that does not exist, in the run's own folder, so a [client] login
// path an administrator saved with mysql_config_editor cannot replace the
// port's password. The mysql client reads ~/.mylogin.cnf even with
// --defaults-file.
const noLoginPathFile = "no-login-path"

// clientPATH is the PATH the client is looked for on and runs with. Not the
// caller's: an env file (.bintrail.env in the working folder) can set PATH,
// and this runs as root.
const clientPATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// maxPortSettingSize bounds what is read of the saved setting.
const maxPortSettingSize = 1 << 20

// errPortNoAccessFile: the command was let in by a token from the
// environment, so there is no file of the daemon's to find the setting by.
var errPortNoAccessFile = errors.New("port connect reads the MySQL port's password beside the file DBTrail writes for commands on its machine, and this command was not let in by that file (BINTRAIL_CONSOLE_TOKEN). Run it on DBTrail's machine without BINTRAIL_CONSOLE_TOKEN set")

// errPortNoPassword: the saved setting holds no password.
var errPortNoPassword = errors.New("the MySQL port has no password yet. Make one:  bintrail-console port new-password")

// hostnameShape is a DNS name: labels of letters, digits and dashes.
var hostnameShape = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$`)

// portClientAddress is where the client connects, from the port's saved
// address: the same host and port the printed mysql line names. An address
// on every interface, or localhost, is reached at 127.0.0.1, so the client
// uses TCP and never a local socket (which would be another MySQL). No
// address saved yet is the default one. Anything else that is not an IP or
// a host name, and a port from 1 to 65535, is refused: it would be written
// into an option file.
func portClientAddress(listen string) (host, port string, err error) {
	if listen == "" {
		return "127.0.0.1", "3309", nil
	}
	h, p, err := net.SplitHostPort(listen)
	if err != nil {
		return "", "", fmt.Errorf("the MySQL port's saved address %q is not host:port", listen)
	}
	n, err := strconv.Atoi(p)
	if err != nil || n < 1 || n > 65535 || strconv.Itoa(n) != p {
		return "", "", fmt.Errorf("the MySQL port's saved address %q has no port from 1 to 65535", listen)
	}
	switch strings.ToLower(h) {
	case "", "0.0.0.0", "::", "localhost":
		return "127.0.0.1", p, nil
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.String(), p, nil
	}
	if len(h) <= 253 && hostnameShape.MatchString(h) {
		return h, p, nil
	}
	return "", "", fmt.Errorf("the MySQL port's saved address %q has a host that is neither an IP address nor a host name", listen)
}

// maxOptionValue bounds a value as written, escapes and quotes included.
// The mysql client reads an option file in lines of about 4 KiB, and reads
// what is past that as a line of its own: a value long enough would carry
// an option of its own in its tail, quoted or not.
const maxOptionValue = 512

// portPasswordShape is the shape of the passwords DBTrail makes for the port
// (newFlashbackPassword: bfp_ and 24 random bytes in hex). A saved password
// of any other shape was not made here, and is not written into a file.
var portPasswordShape = regexp.MustCompile(`^bfp_[0-9a-f]{48}$`)

// plainOptionValue is a value an option file can hold as it is.
var plainOptionValue = regexp.MustCompile(`^[A-Za-z0-9_.:@/+=-]+$`)

// optionValue writes v for a MySQL option file. A value with any other
// character is quoted, with backslash escapes for the backslash, the quote
// and the line breaks: unquoted, a # would start a comment and spaces at the
// ends would be dropped. A control character other than those cannot be
// written, and is refused. Whatever v holds, the result is one line.
func optionValue(v string) (string, error) {
	if len(v) > maxOptionValue {
		return "", fmt.Errorf("it is longer than %d bytes", maxOptionValue)
	}
	if plainOptionValue.MatchString(v) {
		return v, nil
	}
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range v {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 || r == 0x7f || r == utf8.RuneError {
				return "", errors.New("it holds a control character or invalid UTF-8, which an option file cannot carry")
			}
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	if b.Len() > maxOptionValue {
		return "", fmt.Errorf("it is longer than %d bytes", maxOptionValue)
	}
	return b.String(), nil
}

// portClientOptions is the option file's text for the saved setting f. user
// is written only when given: the kept file serves every server, and each
// connection names its own. Every value is checked or written through
// optionValue, so nothing in the setting can add a line of its own.
func portClientOptions(f *console.FlashbackFile, user string) (string, error) {
	if f.Password == "" {
		return "", errPortNoPassword
	}
	if !portPasswordShape.MatchString(f.Password) {
		return "", errors.New("the MySQL port's saved password is not one DBTrail made, so it is not written to an option file. Make a new one:  bintrail-console port new-password")
	}
	pw := f.Password
	host, port, err := portClientAddress(f.Listen)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString("# The MySQL port of DBTrail: its address and password, for the mysql client.\n")
	b.WriteString("# Written from the port's saved setting by `port connect`, `server add`\n")
	b.WriteString("# and `port new-password`; edits are replaced.\n")
	// Only a time: a value that is not one is left out, not copied.
	if t, err := time.Parse(time.RFC3339, f.PasswordCreatedAt); err == nil {
		fmt.Fprintf(&b, "# Password made %s.\n", t.UTC().Format(time.RFC3339))
	}
	b.WriteString("[client]\n")
	fmt.Fprintf(&b, "host=%s\nport=%s\nprotocol=tcp\n", host, port)
	if user != "" {
		u, err := optionValue(user)
		if err != nil {
			return "", fmt.Errorf("the server's name cannot be written to an option file: %w", err)
		}
		fmt.Fprintf(&b, "user=%s\n", u)
	}
	fmt.Fprintf(&b, "password=%s\n", pw)
	if err := shortOptionLines(b.String()); err != nil {
		return "", err
	}
	return b.String(), nil
}

// shortOptionLines checks every line of an option file's text is well
// inside what the client reads as one: a second check, after each value was
// bounded on its own.
func shortOptionLines(text string) error {
	for _, line := range strings.Split(text, "\n") {
		if len(line) > maxOptionValue+16 {
			return errors.New("a line of the MySQL port's option file would be too long")
		}
	}
	return nil
}

// readPortSetting reads the port's saved setting, checking first that it is
// the daemon's: settingsFile, as the daemon reported it, must be the
// setting's name beside accessFile (the file this command was let in by),
// opened without following a link, a regular file owned by the account that
// owns accessFile, and writable by no one else. The daemon's account owns
// that folder: what this reads as root is never trusted beyond that. Why it
// could not be parsed is not said: the words of a parser can quote the file.
func readPortSetting(settingsFile, accessFile string) (*console.FlashbackFile, error) {
	if accessFile == "" {
		return nil, errPortNoAccessFile
	}
	acc, err := filepath.Abs(accessFile)
	if err != nil {
		return nil, err
	}
	want := filepath.Join(filepath.Dir(acc), console.FlashbackFileName)
	if settingsFile != want {
		return nil, fmt.Errorf("DBTrail keeps the MySQL port's setting at %q, and port connect reads it only beside %s, as %s", settingsFile, acc, want)
	}
	accInfo, err := os.Lstat(acc)
	if err != nil {
		return nil, err
	}
	owner, ok := fileOwner(accInfo)
	if !ok {
		return nil, errors.New("port connect cannot check who owns DBTrail's files on this system")
	}
	fh, err := openNoFollow(want)
	if errors.Is(err, fs.ErrPermission) {
		return nil, fmt.Errorf("this account may not read %s, which holds the MySQL port's password. Run the command with sudo, or as the account DBTrail runs as", want)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return &console.FlashbackFile{}, nil
	}
	if err != nil {
		// A link in its place among them: said as what it is not.
		why := err
		var pe *fs.PathError
		if errors.As(err, &pe) {
			why = pe.Err
		}
		return nil, fmt.Errorf("%s could not be opened as a file DBTrail wrote (%v): it must be a regular file, not a link", want, why)
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return nil, err
	}
	if uid, ok := fileOwner(st); !st.Mode().IsRegular() || !ok || uid != owner || st.Mode().Perm()&0o022 != 0 {
		return nil, fmt.Errorf("%s is not a file DBTrail wrote: it must be a regular file of the account that owns %s, writable by that account alone", want, acc)
	}
	data, err := io.ReadAll(io.LimitReader(fh, maxPortSettingSize+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", want, err)
	}
	if len(data) > maxPortSettingSize {
		return nil, fmt.Errorf("%s is larger than DBTrail writes it", want)
	}
	f, err := console.ParseFlashbackFile(data)
	if err != nil {
		return nil, fmt.Errorf("%s could not be read as the MySQL port's setting", want)
	}
	return f, nil
}

// portClientDir is the caller's folder for the kept option file; a
// variable so tests keep it in their own folder.
var portClientDir = func() (string, error) {
	u, err := user.Current()
	if err != nil {
		return "", err
	}
	if u.HomeDir == "" || !filepath.IsAbs(u.HomeDir) {
		return "", fmt.Errorf("this account has no home folder to keep the option file in")
	}
	return filepath.Join(u.HomeDir, portClientDirName), nil
}

// ownDir makes dir, 0700, and checks it is a folder of this account, not a
// link, that no one else may write into: what is written there next is
// only this account's to change.
func ownDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	st, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	uid, ok := fileOwner(st)
	if !st.IsDir() || !ok || int(uid) != os.Geteuid() || st.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("%s is not a folder of this account that only it may write to, so the option file is not kept there", dir)
	}
	return nil
}

// keepPortClientFile writes the kept option file from the saved setting,
// unless the one there already says the same and only its owner can read
// it. It returns the file's path.
func keepPortClientFile(settingsFile, accessFile string) (string, error) {
	f, err := readPortSetting(settingsFile, accessFile)
	if err != nil {
		return "", err
	}
	text, err := portClientOptions(f, "")
	if err != nil {
		return "", err
	}
	return keepPortClientText(text)
}

// keepPortClientText is keepPortClientFile for the file's text, already
// made.
func keepPortClientText(text string) (string, error) {
	dir, err := portClientDir()
	if err != nil {
		return "", err
	}
	if err := ownDir(dir); err != nil {
		return "", err
	}
	path := filepath.Join(dir, portClientFileName)
	if cur, err := os.ReadFile(path); err == nil && string(cur) == text {
		if st, err := os.Lstat(path); err == nil && st.Mode().IsRegular() && st.Mode().Perm()&0o077 == 0 {
			return path, nil
		}
	}
	if err := writePrivateFile(path, text); err != nil {
		return "", err
	}
	return path, nil
}

// writePrivateFile replaces path with text atomically: a temp file in the
// same folder, 0600 from the start, synced, renamed over the old one. A
// symbolic link at path is replaced, not followed.
func writePrivateFile(path, text string) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".port-*.cnf")
	if err != nil {
		return fmt.Errorf("write the MySQL port's option file in %s: %w", dir, err)
	}
	defer os.Remove(tmp.Name()) // no-op after the rename
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return fmt.Errorf("write the MySQL port's option file %s: %w", path, err)
	}
	if _, err := tmp.WriteString(text); err != nil {
		tmp.Close()
		return fmt.Errorf("write the MySQL port's option file %s: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("write the MySQL port's option file %s: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("write the MySQL port's option file %s: %w", path, err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("write the MySQL port's option file %s: %w", path, err)
	}
	return nil
}

// local reports whether the daemon c talks to is on this machine, where its
// files are. A command sent elsewhere with --url must not read a file here
// as that daemon's.
func (c *ctlClient) local() bool {
	return c.accessFile != "" || onThisMachine(c.base)
}

// portSaved is what reading the password back came to, for the text of the
// command that made or kept it. Zero: it was not tried.
type portSaved struct {
	// ok: the password was read back here, so port connect works.
	ok bool
	// err is why it was not.
	err error
	// path is the copy kept for a client run by hand; keepErr why there is
	// none. Neither in DBTrail's container, where a copy would be out of
	// reach of the machine Docker runs on.
	path    string
	keepErr error
}

// copyNote is what to say of the kept copy, after "port connect reads it
// by itself.".
func (s portSaved) copyNote() string {
	switch {
	case s.path != "":
		return " A copy for a client run by hand is in " + s.path + "."
	case s.keepErr != nil:
		return fmt.Sprintf(" No copy was kept for a client run by hand: %v.", strings.TrimRight(s.keepErr.Error(), "."))
	}
	return ""
}

// portInContainer is inContainer (router.go), a variable so tests choose.
var portInContainer = inContainer

// savePortClientFile writes the option file after a command that changed or
// kept the port's password, when the daemon says where its setting is and
// runs on this machine.
func savePortClientFile(c *ctlClient, p *ctlPort) portSaved {
	if p == nil || p.SettingsFile == "" || c.accessFile == "" {
		return portSaved{}
	}
	f, err := readPortSetting(p.SettingsFile, c.accessFile)
	if err != nil {
		return portSaved{err: err}
	}
	text, err := portClientOptions(f, "")
	if err != nil {
		return portSaved{err: err}
	}
	if portInContainer() {
		return portSaved{ok: true}
	}
	path, err := keepPortClientText(text)
	return portSaved{ok: true, path: path, keepErr: err}
}

// processEUID is the user this process runs as; a test says another.
var processEUID = os.Geteuid

// sudoPrefix is "sudo " when this command runs through sudo: the line it
// prints then works when pasted. The Docker install's dbtrail command runs
// it in the container, as DBTrail's own account, and needs none.
func sudoPrefix() string {
	if processEUID() == 0 && os.Getenv("SUDO_USER") != "" {
		return "sudo "
	}
	return ""
}

// portConnectLine is the command that opens the client for user.
func portConnectLine(user string) string {
	return sudoPrefix() + "bintrail-console port connect " + user
}

// portTarget finds the server a `port connect` names and the user the client
// logs in as: the server's own name, with @copy when asked. The port reads a
// server whose own name ends in @copy under that name first, and so does
// this. The suffix is taken in any case and sent as the port spells it.
func portTarget(servers []ctlServer, target string) (ctlServer, string, error) {
	if target == "" {
		return ctlServer{}, "", errors.New("name a server: port connect <server>, or <server>@copy for the copy alone")
	}
	s, err := findServer(servers, target)
	copyOnly := false
	if err != nil {
		n := len(target) - len(console.CopyOnlySuffix)
		if n < 0 || !strings.EqualFold(target[n:], console.CopyOnlySuffix) {
			return ctlServer{}, "", err
		}
		if n == 0 {
			return ctlServer{}, "", fmt.Errorf("%q names no server: put the server's name before %s", target, console.CopyOnlySuffix)
		}
		if s, err = findServer(servers, target[:n]); err != nil {
			return ctlServer{}, "", err
		}
		copyOnly = true
	}
	if s.Flavor == console.FlavorPostgres {
		// runPortConnectPG answers for it before this is reached.
		return ctlServer{}, "", fmt.Errorf("%q is a PostgreSQL server, which psql connects to", s.Name)
	}
	if !s.HasSource {
		return ctlServer{}, "", fmt.Errorf("%q has no database to read, so the MySQL port answers nothing for it", s.Name)
	}
	user := s.Name
	if copyOnly {
		user += console.CopyOnlySuffix
	}
	return s, user, nil
}

// clientFinder looks for a mysql or mariadb client.
type clientFinder struct {
	lookPath func(string) (string, error)
	stat     func(string) (fs.FileInfo, error)
	// osID is /etc/os-release's ID, for the package to name.
	osID func() string
}

func defaultClientFinder() clientFinder {
	return clientFinder{lookPath: lookClientPath, stat: os.Stat, osID: osReleaseID}
}

// lookClientPath is exec.LookPath on clientPATH, whatever this process's
// PATH says.
func lookClientPath(name string) (string, error) {
	for _, dir := range filepath.SplitList(clientPATH) {
		p := filepath.Join(dir, name)
		if st, err := os.Stat(p); err == nil && st.Mode().IsRegular() && st.Mode().Perm()&0o111 != 0 {
			return p, nil
		}
	}
	return "", exec.ErrNotFound
}

// clientEnv is the client's environment: from env, only HOME, TERM, LANG and
// the LC_ variables, and none that an env file put there; the PATH is
// clientPATH. Nothing else reaches a client that runs as root: LD_PRELOAD,
// LIBMYSQL_PLUGIN_DIR, MYSQL_HOST and the like would change what it loads or
// where it goes.
func clientEnv(env []string, fromEnvFile func(string) bool) []string {
	out := []string{"PATH=" + clientPATH}
	for _, kv := range env {
		k, _, ok := strings.Cut(kv, "=")
		if !ok || fromEnvFile(k) {
			continue
		}
		switch {
		case k == "HOME", k == "TERM", k == "LANG", strings.HasPrefix(k, "LC_"):
			out = append(out, kv)
		}
	}
	return out
}

// runTempDir is the folder the run's own folder is made in: the system's,
// unless an env file named it.
func runTempDir() string {
	if cli.FromEnvFile("TMPDIR") {
		return "/tmp"
	}
	return os.TempDir()
}

// find returns the client to run: mysql, else mariadb, on clientPATH, else
// the history store's own mysql.
func (f clientFinder) find() (string, error) {
	for _, name := range []string{"mysql", "mariadb"} {
		if p, err := f.lookPath(name); err == nil {
			return p, nil
		}
	}
	if st, err := f.stat(historyStoreClient); err == nil && st.Mode().IsRegular() && st.Mode().Perm()&0o111 != 0 {
		return historyStoreClient, nil
	}
	if inKubernetes() {
		// The image has no client, and a pod is not where to install one (#3556).
		return "", fmt.Errorf("port connect does not run in a Kubernetes pod: DBTrail's image has no mysql client. Open one in a pod of its own:\n\n  %s\n\n%s", k8sMySQLLine("<server name>"), k8sPasswordNote)
	}
	if _, err := f.stat("/.dockerenv"); err == nil {
		// Installing a client in here is not the way: the next container
		// would not have it.
		return "", errors.New("port connect ran inside DBTrail's container, which has no mysql client. With Docker, the dbtrail command beside docker-compose.yml runs the client of the machine Docker runs on; the one that ran this is older than port connect. Run install.sh again to replace it, then install a mysql or mariadb client on this machine if it has none")
	}
	msg := "no mysql or mariadb client is installed on this machine, and port connect runs one."
	if pkg := clientPackage(f.osID()); pkg != "" {
		msg += " Install one:\n\n  " + pkg
	} else {
		msg += " Install the mysql or mariadb client package of this system."
	}
	return "", errors.New(msg)
}

// clientPackage is the command that installs a client on the systems the
// installers support, "" for another one.
func clientPackage(id string) string {
	switch id {
	case "ubuntu":
		return "sudo apt-get install mysql-client"
	case "debian":
		return "sudo apt-get install mariadb-client"
	case "amzn":
		return "sudo dnf install mariadb105"
	case "rhel", "rocky", "almalinux", "centos", "fedora":
		return "sudo dnf install mysql"
	}
	return ""
}

// osReleaseID reads ID= from /etc/os-release.
func osReleaseID() string {
	data, err := os.ReadFile("/etc/os-release")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(data), "\n") {
		if v, ok := strings.CutPrefix(line, "ID="); ok {
			return strings.Trim(strings.TrimSpace(v), `"'`)
		}
	}
	return ""
}

// clientRunner runs the client with the terminal of this command. Ctrl-C
// and Ctrl-\ are the client's while it runs: this process lets them pass
// instead of dying under it, and so does a TERM or a HUP sent to it alone,
// so the run's folder, with the password, is removed when the client ends.
type clientRunner func(path string, args, env []string) error

func runClient(path string, args, env []string) error {
	cmd := exec.Command(path, args...)
	cmd.Env = env
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	// Caught, not ignored: an ignored signal stays ignored in the client.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sig)
	return cmd.Run()
}

// portConnectDeps is what port connect reaches outside the daemon, so tests
// can stand in for it.
type portConnectDeps struct {
	clients   clientFinder
	run       clientRunner
	stdoutTTY func() bool
	environ   func() []string
	// fromEnvFile: cli.FromEnvFile.
	fromEnvFile func(string) bool
	// tempDir is where the run's folder is made.
	tempDir func() string
	// stderr is where a note that does not stop the run goes.
	stderr io.Writer
}

func defaultPortConnectDeps() portConnectDeps {
	return portConnectDeps{
		clients:     defaultClientFinder(),
		run:         runClient,
		stdoutTTY:   func() bool { return term.IsTerminal(int(os.Stdout.Fd())) },
		environ:     os.Environ,
		fromEnvFile: cli.FromEnvFile,
		tempDir:     runTempDir,
		stderr:      progWriter{os.Stderr},
	}
}

// errClientFailed ends port connect when the client itself exited with an
// error, which it has already printed.
var errClientFailed = errors.New("the client exited with an error")

// runPortConnect opens the client on the MySQL port for target, with extra
// passed to it as they are. printFile prints the option file for target to
// out instead, user included: the Docker install's dbtrail command runs the
// client of the machine Docker runs on with it.
func runPortConnect(ctx context.Context, c *ctlClient, target string, extra []string, printFile bool, out io.Writer, deps portConnectDeps) error {
	if !c.local() {
		return fmt.Errorf("port connect runs the client on the machine DBTrail runs on, and %s is another one. Run it there", c.base)
	}
	if handled, err := runPortConnectPG(ctx, c, target, extra, portConnectPrintPsql, printFile, out, deps); handled {
		return err
	}
	if c.accessFile == "" {
		return errPortNoAccessFile
	}
	servers, err := listServers(ctx, c)
	if err != nil {
		return err
	}
	s, user, err := portTarget(servers, target)
	if err != nil {
		return err
	}
	p, err := portAnswer(ctx, c, http.MethodGet, "/api/flashback", nil)
	if err != nil {
		return err
	}
	if !*p.Enabled {
		return errors.New("the MySQL port is off. Turn it on:  bintrail-console port on")
	}
	if p.SettingsFile == "" {
		return errors.New("DBTrail did not say where the MySQL port keeps its password: the port's address was set where DBTrail is started, or this DBTrail is older than port connect. Connect with the mysql line of bintrail-console port status")
	}
	if printFile {
		if deps.stdoutTTY() {
			return errors.New("--print-option-file prints the MySQL port's password: send it to a file or a program, not to the screen")
		}
		f, err := readPortSetting(p.SettingsFile, c.accessFile)
		if err != nil {
			return err
		}
		text, err := portClientOptions(f, user)
		if err != nil {
			return err
		}
		_, err = io.WriteString(out, text)
		return err
	}
	f, err := readPortSetting(p.SettingsFile, c.accessFile)
	if err != nil {
		return err
	}
	text, err := portClientOptions(f, "")
	if err != nil {
		return err
	}
	client, err := deps.clients.find()
	if err != nil {
		return err
	}
	// The file the client reads is this run's, in a new folder of this
	// account's (0700), and goes with it.
	dir, err := os.MkdirTemp(deps.tempDir(), "dbtrail-port-")
	if err != nil {
		return fmt.Errorf("make a folder for the MySQL port's option file: %w", err)
	}
	defer os.RemoveAll(dir)
	cnf := filepath.Join(dir, "port.cnf")
	if err := writePrivateFile(cnf, text); err != nil {
		return err
	}
	// The kept file follows the setting too; a failure there does not stop
	// this run.
	if !portInContainer() {
		if _, err := keepPortClientText(text); err != nil {
			fmt.Fprintf(deps.stderr, "The option file for later use was not kept: %v\n", err)
		}
	}
	// --defaults-file must come first, and reads that file alone: with
	// --defaults-extra-file, root's own ~/.my.cnf would be read after it and
	// its password would win.
	args := []string{"--defaults-file=" + cnf, "--user=" + user}
	// A server that records one database opens the client on it (#3514): a
	// statement pasted here names its tables as the application does, with
	// no database before them. Before extra, so the client's own -D,
	// --database or database argument wins.
	if db := onlyDatabase(s.Schemas); db != "" {
		args = append(args, "--database="+db)
	}
	args = append(args, extra...)
	env := append(clientEnv(deps.environ(), deps.fromEnvFile), "MYSQL_TEST_LOGIN_FILE="+filepath.Join(dir, noLoginPathFile))
	if err := deps.run(client, args, env); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return saidError{errClientFailed}
		}
		return fmt.Errorf("could not run %s: %w", client, err)
	}
	return nil
}

var (
	portConnectPrint     bool
	portConnectPrintPsql string
)

func newPortConnectCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "connect <server>[@copy] [client options]",
		Short: "Open your database's SQL client on DBTrail's port, logged in, with no password to type",
		Long: `Open your database's SQL client on DBTrail's port, logged in to the server:

  bintrail-console port connect shop

What follows the server goes to the client as it is. Run it on DBTrail's
machine, as root (sudo) on an install without Docker. With Docker, the dbtrail
command beside docker-compose.yml runs the client of the machine Docker runs on.

The password is the port's own, read from the port's saved setting each time:
a password replaced in the web interface needs nothing more. The client reads
it from a file made for the run, in a folder only this account can open,
removed when the client ends.

With a PostgreSQL server the client is psql:

  bintrail-console port connect shop -c "SELECT count(*) FROM orders"

psql takes no PG* variable set in this terminal, no ~/.pgpass and no
~/.psqlrc, and logs in with channel_binding=require: with an Ed25519
certificate on the port, use the psql line of bintrail-console port status.

With the mysql client, Engine Routing picks who answers each statement, and
shop@copy is a connection only the copy answers:

  bintrail-console port connect shop@copy
  bintrail-console port connect shop -e "SELECT COUNT(*) FROM orders" --table

There, a copy of the password file is kept in ~/.config/dbtrail/port.cnf (the
home folder of root, under sudo) for a client run by hand.

To connect from another machine, use the line of bintrail-console port status
and the port's password.`,
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				return errors.New("name a server: port connect <server>, or <server>@copy for the copy alone")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			return runPortConnect(cmd.Context(), c, args[0], args[1:], portConnectPrint, os.Stdout, defaultPortConnectDeps())
		},
	}
	// What follows the server is the client's, -e and --table included.
	cmd.Flags().SetInterspersed(false)
	cmd.Flags().BoolVar(&portConnectPrint, "print-option-file", false, "Print the option file for the server, password included, instead of running a client (for the Docker install's dbtrail command)")
	_ = cmd.Flags().MarkHidden("print-option-file")
	cmd.Flags().StringVar(&portConnectPrintPsql, "print-psql", "", "For the Docker install's dbtrail command: kind prints whether the server is a PostgreSQL one, connection prints its database name and the password")
	_ = cmd.Flags().MarkHidden("print-psql")
	return cmd
}

// onlyDatabase is the database a server records when it records exactly
// one, from its schemas list (comma separated, as server add saves it), and
// "" when it records none or several. Names compare as written: on most
// MySQL servers Shop and shop are two databases.
func onlyDatabase(schemas string) string {
	one := ""
	for _, s := range cliutil.ParseSchemaList(schemas) {
		if one != "" && s != one {
			return ""
		}
		one = s
	}
	return one
}
