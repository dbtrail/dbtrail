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
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/dbtrail/dbtrail/internal/console"
)

// `port connect` (#3440): the mysql client, already logged in to the MySQL
// port. The port's password is shown once, when it is made, and people lost
// it among the other passwords of the quick start. Root on DBTrail's machine
// can read the port's saved setting (console-mysql-port.yaml, 0600), so this
// command takes the password from there, keeps it in a client option file
// beside it, and runs the client with that file: the password is never typed,
// never on a command line ps shows, and never printed.
//
// The saved setting is the one source of the password. The option file is
// written from it, again each time this command runs, so a password replaced
// in the web interface, or a file removed by hand, is put right by the next
// `port connect` without making a new password.

// portClientFileName is the client option file, beside the port's saved
// setting.
const portClientFileName = "console-mysql-port.cnf"

// historyStoreClient is the mysql client of the history store that
// install-server.sh sets up (a MySQL 8.4 of DBTrail's own). On such a
// machine it is there even when no client package is installed.
const historyStoreClient = "/opt/dbtrail-history/current/bin/mysql"

// noLoginPathFile is what MYSQL_TEST_LOGIN_FILE names for the client: a
// file that does not exist, so a [client] login path an administrator saved
// with mysql_config_editor cannot replace the port's password. The mysql
// client reads ~/.mylogin.cnf even with --defaults-file.
const noLoginPathFile = ".dbtrail-no-login-path"

func portClientFilePath(settingsFile string) string {
	return filepath.Join(filepath.Dir(settingsFile), portClientFileName)
}

// errPortNoPassword: the saved setting holds no password.
var errPortNoPassword = errors.New("the MySQL port has no password yet. Make one:  bintrail-console port new-password")

// portClientAddress is where the client connects, from the port's saved
// address: the same host and port the printed mysql line names. An address
// on every interface, or localhost, is reached at 127.0.0.1, so the client
// uses TCP and never a local socket (which would be another MySQL).
func portClientAddress(listen string) (host, port string) {
	host, port = "127.0.0.1", "3309"
	h, p, err := net.SplitHostPort(listen)
	if err != nil {
		return host, port
	}
	if p != "" {
		port = p
	}
	switch strings.ToLower(h) {
	case "", "0.0.0.0", "::", "localhost":
	default:
		host = h
	}
	return host, port
}

// plainOptionValue is a value an option file can hold as it is.
var plainOptionValue = regexp.MustCompile(`^[A-Za-z0-9_.:@/+=-]+$`)

// optionValue writes v for a MySQL option file. A value with any other
// character is quoted, with backslash escapes for the backslash, the quote
// and the line breaks: unquoted, a # would start a comment and spaces at the
// ends would be dropped. A control character other than those cannot be
// written, and is refused.
func optionValue(v string) (string, error) {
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
			if r < 0x20 || r == 0x7f {
				return "", errors.New("it holds a control character, which an option file cannot carry")
			}
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String(), nil
}

// portClientOptions is the option file's text for the saved setting f. user
// is written only when given: the file beside the setting serves every
// server, and each connection names its own.
func portClientOptions(f *console.FlashbackFile, user string) (string, error) {
	if f.Password == "" {
		return "", errPortNoPassword
	}
	pw, err := optionValue(f.Password)
	if err != nil {
		return "", fmt.Errorf("the MySQL port's password cannot be written to an option file: %w", err)
	}
	host, port := portClientAddress(f.Listen)
	var b strings.Builder
	b.WriteString("# The MySQL port of DBTrail: its address and password, for the mysql client.\n")
	b.WriteString("# DBTrail writes this file from the port's saved setting each time\n")
	b.WriteString("# `port connect`, `server add` or `port new-password` runs; edits are replaced.\n")
	if f.PasswordCreatedAt != "" {
		fmt.Fprintf(&b, "# Password made %s.\n", f.PasswordCreatedAt)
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
	return b.String(), nil
}

// readPortSetting reads the port's saved setting, saying in words why it
// could not be read.
func readPortSetting(settingsFile string) (*console.FlashbackFile, error) {
	f, err := console.LoadFlashbackFile(settingsFile)
	if errors.Is(err, fs.ErrPermission) {
		return nil, fmt.Errorf("this account may not read %s, which holds the MySQL port's password. Run the command with sudo, or as the account DBTrail runs as", settingsFile)
	}
	if err != nil {
		return nil, err
	}
	return f, nil
}

// syncPortClientFile writes the client option file from the port's saved
// setting, unless the one there already says the same and only its owner can
// read it. It returns the file's path.
func syncPortClientFile(settingsFile string) (string, error) {
	f, err := readPortSetting(settingsFile)
	if err != nil {
		return "", err
	}
	text, err := portClientOptions(f, "")
	if err != nil {
		return "", err
	}
	path := portClientFilePath(settingsFile)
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
	tmp, err := os.CreateTemp(dir, ".console-mysql-port-*.cnf")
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

// portSaved is what saving the option file came to, for the text of the
// command that made or kept the password. Both empty: it was not tried.
type portSaved struct {
	path string
	err  error
}

// savePortClientFile writes the option file after a command that changed or
// kept the port's password, when the daemon says where its setting is and
// runs on this machine.
func savePortClientFile(c *ctlClient, p *ctlPort) portSaved {
	if p == nil || p.SettingsFile == "" || !c.local() {
		return portSaved{}
	}
	path, err := syncPortClientFile(p.SettingsFile)
	return portSaved{path: path, err: err}
}

// sudoPrefix is "sudo " when this command runs through sudo: the line it
// prints then works when pasted. The Docker install's dbtrail command runs
// it in the container, as DBTrail's own account, and needs none.
func sudoPrefix() string {
	if os.Geteuid() == 0 && os.Getenv("SUDO_USER") != "" {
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
		return ctlServer{}, "", fmt.Errorf("%q is a PostgreSQL server, and port connect does not open psql. Connect with:\n\n  psql \"host=127.0.0.1 port=5433 dbname=%s user=app sslmode=require\"\n\nThe password is the one server add printed; bintrail-console port new-password makes another", s.Name, mysqlLineUser(s.Name))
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
	return clientFinder{lookPath: exec.LookPath, stat: os.Stat, osID: osReleaseID}
}

// find returns the client to run: mysql, else mariadb, on the PATH, else the
// history store's own mysql.
func (f clientFinder) find() (string, error) {
	for _, name := range []string{"mysql", "mariadb"} {
		if p, err := f.lookPath(name); err == nil {
			return p, nil
		}
	}
	if st, err := f.stat(historyStoreClient); err == nil && st.Mode().IsRegular() && st.Mode().Perm()&0o111 != 0 {
		return historyStoreClient, nil
	}
	msg := "no mysql or mariadb client is installed on this machine, and port connect runs one."
	if pkg := clientPackage(f.osID()); pkg != "" {
		msg += " Install one:\n\n  " + pkg
	} else {
		msg += " Install the mysql or mariadb client package of this system."
	}
	if _, err := f.stat("/.dockerenv"); err == nil {
		msg += "\n\nThis is DBTrail's container, which has no client. With Docker, the dbtrail command beside docker-compose.yml runs the client of the machine Docker runs on; one older than this command runs it here instead. Run install.sh again to replace it."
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
// instead of dying under it.
type clientRunner func(path string, args, env []string) error

func runClient(path string, args, env []string) error {
	cmd := exec.Command(path, args...)
	cmd.Env = env
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	// Caught, not ignored: an ignored signal stays ignored in the client.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGQUIT)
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
}

func defaultPortConnectDeps() portConnectDeps {
	return portConnectDeps{
		clients:   defaultClientFinder(),
		run:       runClient,
		stdoutTTY: func() bool { return term.IsTerminal(int(os.Stdout.Fd())) },
		environ:   os.Environ,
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
	servers, err := listServers(ctx, c)
	if err != nil {
		return err
	}
	_, user, err := portTarget(servers, target)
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
		f, err := readPortSetting(p.SettingsFile)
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
	cnf, err := syncPortClientFile(p.SettingsFile)
	if err != nil {
		return err
	}
	client, err := deps.clients.find()
	if err != nil {
		return err
	}
	// --defaults-file must come first, and reads that file alone: with
	// --defaults-extra-file, root's own ~/.my.cnf would be read after it and
	// its password would win.
	args := append([]string{"--defaults-file=" + cnf, "--user=" + user}, extra...)
	env := append(deps.environ(), "MYSQL_TEST_LOGIN_FILE="+filepath.Join(filepath.Dir(cnf), noLoginPathFile))
	if err := deps.run(client, args, env); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return saidError{errClientFailed}
		}
		return fmt.Errorf("could not run %s: %w", client, err)
	}
	return nil
}

var portConnectPrint bool

func newPortConnectCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "connect <server>[@copy] [client options]",
		Short: "Open the mysql client on the MySQL port, logged in, with no password to type",
		Long: `Open the mysql client (or mariadb, whichever is installed) on the MySQL port,
logged in as the server:

  bintrail-console port connect shop          Engine Routing picks who answers each statement
  bintrail-console port connect shop@copy     only the copy answers
  bintrail-console port connect shop -e "SELECT COUNT(*) FROM orders" --table

What follows the server goes to the client as it is: a database name, -e,
--table. Run it on DBTrail's machine, as root (sudo) on an install without
Docker. With Docker, the dbtrail command beside docker-compose.yml runs the
client of the machine Docker runs on.

The password is the port's own, read from the port's saved setting and kept
in console-mysql-port.cnf beside it, a client option file only its owner can
read. The file is written again from the setting each time this command runs,
so a password replaced in the web interface needs nothing more. To connect
from another machine, use the mysql line of bintrail-console port status and
the port's password.`,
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
	return cmd
}
