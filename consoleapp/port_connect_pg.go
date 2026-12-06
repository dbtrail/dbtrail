package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	neturl "net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"

	"github.com/dbtrail/dbtrail/internal/console"
)

// `port connect` for a PostgreSQL server: psql, already logged in to the
// PostgreSQL port. The counterpart of port_connect.go, whose reasons for
// where files go and who is trusted hold here too. What is this port's own:
//
//   - The saved setting and the password in it are the same file; its address
//     is not. The PostgreSQL router listens where it was told to
//     (BINTRAIL_PG_ROUTER_LISTEN), which DBTrail asks it (GET
//     /api/pg-router). On a machine with a second PostgreSQL cluster, 5433 is
//     often that cluster's, so no address is guessed.
//   - psql is told everything through the environment, which is built here
//     and takes no PG* variable of the caller's: the quick start has people
//     export PGHOST, PGDATABASE, PGUSER and PGPASSWORD of their PostgreSQL.
//     PGDATABASE is taken as a name whatever it holds; as an argument, a name
//     with an = or a postgresql:// would be read as a connection string.
//   - The password is in a PGPASSFILE of the run, good for one host and port:
//     not in PGPASSWORD, which psql would send to any server it is pointed at
//     (-h, \connect) and which the programs psql starts inherit.
//   - PGCHANNELBINDING=require: psql logs in only to a server that proves it
//     has the password too, so what else listens on that port is not told it.

// pgPortUser is the user port connect logs in as and the one in every psql
// line DBTrail prints. The port takes any user with its password, except that
// one which is a server's application login opens that server alone (28000
// for another), and the monitor's opens none. So it is a name nobody's login
// has: not "app", which an application may well be called, nor "dbtrail", the
// role the guide creates for capture. dbtrail.sh and app.js have it too.
const pgPortUser = "dbtrail_connect"

// pgPortUserExcept is the exception every text that says the user of the
// PostgreSQL port can be anything carries.
const pgPortUserExcept = "a server's application login opens that server alone, and the monitor login opens none"

// errPGPortNoAccessFile, errPGPortNoPassword: errPortNoAccessFile and
// errPortNoPassword for this port.
var (
	errPGPortNoAccessFile = errors.New("port connect reads the port's password beside the file DBTrail writes for commands on its machine, and this command was not let in by that file (BINTRAIL_CONSOLE_TOKEN). Run it on DBTrail's machine without BINTRAIL_CONSOLE_TOKEN set")
	errPGPortNoPassword   = errors.New("the port for SQL clients has no password yet. Make one:  bintrail-console port new-password")
)

// pgPsqlLine is the line for a client run by hand, as `server add` prints it.
func pgPsqlLine(name string) string {
	return fmt.Sprintf("  psql \"host=127.0.0.1 port=5433 dbname=%s user=%s sslmode=require\"", mysqlLineUser(name), pgPortUser)
}

// pgPortTarget finds the PostgreSQL server a `port connect` names. ok is
// false when it is not one, which is the other port's to answer: a MySQL or
// MariaDB server, or a name that is no server where the servers are not all
// PostgreSQL.
func pgPortTarget(servers []ctlServer, target string) (s ctlServer, ok bool, err error) {
	s, err = findServer(servers, target)
	if err == nil {
		if s.Flavor != console.FlavorPostgres {
			return ctlServer{}, false, nil
		}
		if !s.HasSource {
			return ctlServer{}, true, fmt.Errorf("%q has no database to read, so the PostgreSQL port answers nothing for it", s.Name)
		}
		return s, true, nil
	}
	if n := len(target) - len(console.CopyOnlySuffix); n > 0 && strings.EqualFold(target[n:], console.CopyOnlySuffix) {
		if base, ferr := findServer(servers, target[:n]); ferr == nil && base.Flavor == console.FlavorPostgres {
			return ctlServer{}, true, fmt.Errorf("the PostgreSQL port has no connection that only the copy answers. Connect without %s:  %s\nSHOW dbtrail.router_status; there says who answered the last statement", console.CopyOnlySuffix, portConnectLine(mysqlLineUser(base.Name)))
		}
	}
	return ctlServer{}, postgresInstall(servers, nil), err
}

// pgPortAddress is where psql connects, from the address the PostgreSQL
// router says it listens on: every interface, or localhost, is 127.0.0.1. A
// host name is the address of this machine it stands for; an address that is
// not this machine's is refused.
func pgPortAddress(listen string) (host, port string, err error) {
	h, p, err := net.SplitHostPort(listen)
	if err != nil {
		return "", "", fmt.Errorf("the PostgreSQL router's address %q is not host:port", listen)
	}
	n, err := strconv.Atoi(p)
	if err != nil || n < 1 || n > 65535 || strconv.Itoa(n) != p {
		return "", "", fmt.Errorf("the PostgreSQL router's address %q has no port from 1 to 65535", listen)
	}
	switch strings.ToLower(h) {
	case "", "0.0.0.0", "::", "localhost":
		return "127.0.0.1", p, nil
	}
	ips := []string{h}
	if net.ParseIP(h) == nil {
		if ips, err = pgLookupHost(h); err != nil {
			return "", "", fmt.Errorf("the PostgreSQL router listens on %s, and that name could not be resolved: %w", listen, err)
		}
	}
	for _, ip := range ips {
		if parsed := net.ParseIP(ip); parsed != nil && onThisMachine("http://"+net.JoinHostPort(parsed.String(), p)) {
			return parsed.String(), p, nil
		}
	}
	return "", "", fmt.Errorf("the PostgreSQL router's address %q is not one of this machine's", listen)
}

// pgLookupHost is net.LookupHost, a variable so tests choose.
var pgLookupHost = net.LookupHost

// pgRouterListen asks DBTrail where the PostgreSQL router listens.
func pgRouterListen(ctx context.Context, c *ctlClient) (host, port string, err error) {
	var v struct {
		Configured bool   `json:"configured"`
		URL        string `json:"url"`
		Error      string `json:"error"`
		Status     *struct {
			Listen string `json:"listen"`
		} `json:"status"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/pg-router", nil, &v); err != nil {
		return "", "", err
	}
	switch {
	case !v.Configured:
		return "", "", errors.New("DBTrail was not told where to ask the PostgreSQL router (BINTRAIL_CONSOLE_PG_ROUTER_URL)")
	case v.Error != "":
		return "", "", fmt.Errorf("asking the PostgreSQL router: %s. Is its service running?  systemctl status bintrail-pg-router", strings.TrimRight(v.Error, "."))
	case v.Status == nil || v.Status.Listen == "":
		return "", "", errors.New("the PostgreSQL router did not say where it listens: it, or DBTrail, is older than this command, and needs a restart after the upgrade")
	case !onThisMachine(v.URL):
		u := v.URL
		if p, perr := neturl.Parse(v.URL); perr == nil {
			u = p.Host
		}
		return "", "", fmt.Errorf("the PostgreSQL router runs on another machine (%s)", u)
	}
	return pgPortAddress(v.Status.Listen)
}

// pgPassText is the PGPASSFILE of a run: the password for one host and port,
// any database and user of it (the port's password opens every server).
func pgPassText(host, port, password string) string {
	esc := strings.NewReplacer(`\`, `\\`, `:`, `\:`)
	return esc.Replace(host) + ":" + port + ":*:*:" + esc.Replace(password) + "\n"
}

// pgClientEnv is psql's environment: clientEnv's, which takes no PG* or PSQL*
// variable of the caller's, and the connection. dir is the run's folder.
func pgClientEnv(base []string, host, port, database, dir string) []string {
	return append(base,
		"PGHOST="+host, "PGPORT="+port, "PGUSER="+pgPortUser, "PGDATABASE="+database,
		"PGPASSFILE="+filepath.Join(dir, "pgpass"),
		"PGSSLMODE=require", "PGCHANNELBINDING=require", "PGGSSENCMODE=disable",
		// Files that do not exist: a root.crt, or a client certificate, in
		// ~/.postgresql is for the caller's own PostgreSQL, and a root.crt
		// there turns sslmode=require into a check this port's own
		// certificate does not pass.
		"PGSSLROOTCERT="+filepath.Join(dir, "no-root-cert"), "PGSSLCERT="+filepath.Join(dir, "no-client-cert"))
}

// pgClientArgs: no ~/.psqlrc, which would run as root and can hold a
// \connect of its own, and no password prompt; then what the person typed.
func pgClientArgs(extra []string) []string {
	return append([]string{"-X", "-w"}, extra...)
}

// findPsql looks for psql on clientPATH.
func findPsql(f clientFinder) (string, error) {
	if p, err := f.lookPath("psql"); err == nil {
		return p, nil
	}
	if inKubernetes() {
		return "", fmt.Errorf("port connect does not run in a Kubernetes pod: DBTrail's image has no psql. Open it in a pod of its own:\n\n  %s\n\n%s", k8sPGLine("<server name>"), k8sPasswordNote)
	}
	if _, err := f.stat("/.dockerenv"); err == nil {
		return "", errors.New("port connect ran inside DBTrail's container, which has no psql. With Docker, the dbtrail command beside docker-compose.yml runs the psql of the machine Docker runs on; the one that ran this is older than that. Run install-postgres.sh again to replace it, then install psql on this machine if it has none")
	}
	msg := "psql is not installed on this machine, and port connect runs it."
	if pkg := psqlPackage(f.osID()); pkg != "" {
		msg += " Install it:\n\n  " + pkg
	} else {
		msg += " Install the PostgreSQL client package of this system."
	}
	return "", errors.New(msg)
}

// psqlPackage is clientPackage for psql.
func psqlPackage(id string) string {
	switch id {
	case "ubuntu", "debian":
		return "sudo apt-get install postgresql-client"
	case "amzn":
		return "sudo dnf install postgresql15"
	case "rhel", "rocky", "almalinux", "centos", "fedora":
		return "sudo dnf install postgresql"
	}
	return ""
}

// readPortPasswordPG is readPortSetting for this port, with the same checks:
// the password in the port's saved setting, from a file that is DBTrail's.
// Its name is the one it has always had, so the errors name its folder.
func readPortPasswordPG(settingsFile, accessFile string) (string, error) {
	if accessFile == "" {
		return "", errPGPortNoAccessFile
	}
	acc, err := filepath.Abs(accessFile)
	if err != nil {
		return "", err
	}
	dir := filepath.Dir(acc)
	want := filepath.Join(dir, console.FlashbackFileName)
	if settingsFile != want {
		return "", fmt.Errorf("DBTrail does not keep the port's saved setting in %s, beside %s, which is the only place port connect reads it", dir, acc)
	}
	accInfo, err := os.Lstat(acc)
	if err != nil {
		return "", err
	}
	owner, ok := fileOwner(accInfo)
	if !ok {
		return "", errors.New("port connect cannot check who owns DBTrail's files on this system")
	}
	fh, err := openNoFollow(want)
	if errors.Is(err, fs.ErrPermission) {
		return "", fmt.Errorf("this account may not read the port's saved setting in %s, which holds its password. Run the command with sudo, or as the account DBTrail runs as", dir)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return "", errPGPortNoPassword
	}
	if err != nil {
		why := err
		var pe *fs.PathError
		if errors.As(err, &pe) {
			why = pe.Err
		}
		return "", fmt.Errorf("the port's saved setting in %s could not be opened as a file DBTrail wrote (%v): it must be a regular file, not a link", dir, why)
	}
	defer fh.Close()
	st, err := fh.Stat()
	if err != nil {
		return "", errors.New("the port's saved setting in " + dir + " could not be checked")
	}
	if uid, ok := fileOwner(st); !st.Mode().IsRegular() || !ok || uid != owner || st.Mode().Perm()&0o022 != 0 {
		return "", fmt.Errorf("the port's saved setting in %s is not a file DBTrail wrote: it must be a regular file of the account that owns %s, writable by that account alone", dir, acc)
	}
	data, err := io.ReadAll(io.LimitReader(fh, maxPortSettingSize+1))
	if err != nil || len(data) > maxPortSettingSize {
		return "", fmt.Errorf("the port's saved setting in %s could not be read, or is larger than DBTrail writes it", dir)
	}
	f, err := console.ParseFlashbackFile(data)
	if err != nil {
		// Not the parser's words, which can quote the file.
		return "", fmt.Errorf("the port's saved setting in %s could not be understood", dir)
	}
	if f.Password == "" {
		return "", errPGPortNoPassword
	}
	if !portPasswordShape.MatchString(f.Password) {
		return "", errors.New("the port's saved password is not one DBTrail made, so it is not used. Make a new one:  bintrail-console port new-password")
	}
	return f.Password, nil
}

// checkPortPasswordPG is savePortClientFile for this port: whether the
// password reads back here, so port connect works. Nothing is kept.
func checkPortPasswordPG(c *ctlClient, p *ctlPort) portSaved {
	if p == nil || p.SettingsFile == "" || c.accessFile == "" {
		return portSaved{}
	}
	if _, err := readPortPasswordPG(p.SettingsFile, c.accessFile); err != nil {
		return portSaved{err: err}
	}
	return portSaved{ok: true}
}

// pgPortState is portAnswer for this port: its words say nothing of another.
func pgPortState(ctx context.Context, c *ctlClient) (ctlPort, error) {
	var p ctlPort
	if err := c.do(ctx, http.MethodGet, "/api/flashback", nil, &p); err != nil {
		return ctlPort{}, err
	}
	if p.Enabled == nil {
		return ctlPort{}, fmt.Errorf("%s answered, and not about the port for SQL clients. Is that address DBTrail's?", c.base)
	}
	return p, nil
}

// What --print-psql prints, for the Docker install's dbtrail command: which
// port a server is answered on, with no password, and the connection.
const (
	printPsqlKind       = "kind"
	printPsqlConnection = "connection"
)

// runPortConnectPG opens psql on the PostgreSQL port for target. handled is
// false, and nothing was done, when target is not for this port. print is
// --print-psql's value; printFile says --print-option-file was given, by a
// dbtrail command older than this.
func runPortConnectPG(ctx context.Context, c *ctlClient, target string, extra []string, print string, printFile bool, out io.Writer, deps portConnectDeps) (handled bool, err error) {
	if print != "" && print != printPsqlKind && print != printPsqlConnection {
		return true, fmt.Errorf("--print-psql takes %s or %s", printPsqlKind, printPsqlConnection)
	}
	if target == "" {
		return false, nil
	}
	servers, err := listServers(ctx, c)
	if err != nil {
		// Not known whose port it is, and the error is the list's own.
		return true, err
	}
	s, pg, err := pgPortTarget(servers, target)
	if print == printPsqlKind {
		kind := "other"
		if pg {
			kind = console.FlavorPostgres
		}
		_, werr := fmt.Fprintln(out, kind)
		return true, werr
	}
	if !pg {
		if print != "" {
			return true, fmt.Errorf("%q is not a PostgreSQL server", target)
		}
		return false, nil
	}
	if err != nil {
		return true, err
	}
	return true, connectPG(ctx, c, s, extra, print, printFile, out, deps)
}

func connectPG(ctx context.Context, c *ctlClient, s ctlServer, extra []string, print string, printFile bool, out io.Writer, deps portConnectDeps) error {
	if printFile {
		return fmt.Errorf("this dbtrail command is older than this DBTrail and cannot open psql. Run install-postgres.sh again to replace it. Until then, connect with:\n\n%s", pgPsqlLine(s.Name))
	}
	p, err := pgPortState(ctx, c)
	if err != nil {
		return err
	}
	if !*p.Enabled {
		return errors.New("the port for SQL clients is off. Turn it on:  bintrail-console port on")
	}
	if p.SettingsFile == "" {
		return errors.New("DBTrail did not say where the port keeps its password: its address was set where DBTrail is started, or this DBTrail is older than this command. Connect with the psql line of bintrail-console port status")
	}
	if print == printPsqlConnection && deps.stdoutTTY() {
		return errors.New("--print-psql connection prints the port's password: send it to a file or a program, not to the screen")
	}
	password, err := readPortPasswordPG(p.SettingsFile, c.accessFile)
	if err != nil {
		return err
	}
	if print == printPsqlConnection {
		// One line each; the name is the rest of its line, as it is.
		if len(s.Name) > 400 || strings.ContainsFunc(s.Name, unicode.IsControl) {
			return fmt.Errorf("the name of the server %q is too long or holds a line break, so it cannot be handed to the dbtrail command", s.Name)
		}
		_, err := fmt.Fprintf(out, "database=%s\npassword=%s\n", s.Name, password)
		return err
	}
	psql, err := findPsql(deps.clients)
	if err != nil {
		return err
	}
	host, port, err := pgRouterListen(ctx, c)
	if err != nil {
		return fmt.Errorf("the PostgreSQL port's address is not known, so psql was not opened: %w.\nIf you know it, connect by hand, with its host and port in this line:\n\n%s", err, pgPsqlLine(s.Name))
	}
	// The run's folder, 0700, with the password in it, goes when psql ends.
	dir, err := os.MkdirTemp(deps.tempDir(), "dbtrail-port-")
	if err != nil {
		return fmt.Errorf("make a folder for psql's password file: %w", err)
	}
	defer os.RemoveAll(dir)
	if err := os.WriteFile(filepath.Join(dir, "pgpass"), []byte(pgPassText(host, port, password)), 0o600); err != nil {
		return fmt.Errorf("write psql's password file: %w", err)
	}
	env := pgClientEnv(clientEnv(deps.environ(), deps.fromEnvFile), host, port, s.Name, dir)
	if err := deps.run(psql, pgClientArgs(extra), env); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return saidError{errClientFailed}
		}
		return fmt.Errorf("could not run %s: %w", psql, err)
	}
	return nil
}
