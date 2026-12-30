package consoleapp

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/mycnf"
	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
)

// `server add|list|remove`: the web interface's "+ Add server", from a
// terminal. The options of `add` are the mysql client's (-h -P -u -p,
// --defaults-file), because whoever runs this has typed those a thousand
// times.

var serverCmd = &cobra.Command{
	Use:   "server",
	Short: "Add, list and remove the databases DBTrail reads, from the terminal",
	Long: `Add, list and remove the databases DBTrail reads.

These commands ask the DBTrail that is already running, so they do what the
web interface's "+ Add server" does: the same checks, the same result.

  bintrail-console server add -h db1.example.com -u dbtrail -p
  bintrail-console server add --defaults-file ~/.my.cnf
  bintrail-console server list
  bintrail-console server remove shop

With Docker Compose, the installer leaves a dbtrail command beside
docker-compose.yml that runs these inside the container:

  ./dbtrail server add -h host.docker.internal -u dbtrail -p`,
}

var (
	srvURL        string
	srvAccessFile string

	srvAdd     addFlags
	srvFormat  string
	srvYes     bool
	srvVerbose bool
)

// addFlags is what `server add` was given on its command line.
type addFlags struct {
	Host          string
	Port          string
	User          string
	AskPassword   bool
	PasswordStdin bool
	DefaultsFile  string
	Name          string
	Schemas       string
	Flavor        string
	// Database, Slot and Publication are a PostgreSQL's (#2773): the
	// database to record, the replication slot DBTrail creates, and the
	// publication its operator created.
	Database    string
	Slot        string
	Publication string
	// ForwardUser is the forwarding account (#2686): the user the MySQL port
	// runs statements as on this database when the copy cannot answer.
	// NoForward: do not ask for one.
	ForwardUser string
	NoForward   bool
	// CaptureAccount and NoCaptureAccount answer, for a PostgreSQL, whether
	// the port may forward with the user DBTrail connects with (#3054),
	// without the question.
	CaptureAccount   bool
	NoCaptureAccount bool
}

var serverAddCmd = &cobra.Command{
	Use:   "add",
	Short: "Check a database and start recording its changes",
	Long: `Checks a database and, when every check passes, saves it and starts
recording its changes. A check that fails is printed with its fix, and
nothing is saved.

  bintrail-console server add --flavor postgres -h pg1 -u dbtrail -p -d shop --publication bintrail_pub
  bintrail-console server add -h db1.example.com -P 3306 -u dbtrail -p
  bintrail-console server add --defaults-file ~/.my.cnf --name shop
  echo "$PASSWORD" | bintrail-console server add -h db1 -u dbtrail --password-stdin

The options are the mysql client's: -u is the user, -P the port, and -p asks
for the password. On a terminal, what you leave out is asked for.

--defaults-file reads host, port, user and password from [client], and from
[dbtrail] when the file has one, which wins. An option on the command line
wins over the file.

The password is never taken on the command line, where the shell history
and ps would keep it: -p asks for it, --password-stdin reads it from a
pipe, --defaults-file reads it from a file.

A PostgreSQL is named with --flavor postgres, and takes its database (-d)
and the publication that names its tables, which you create first. DBTrail
creates the replication slot (--slot, bintrail_<database> unless named).
Once a PostgreSQL is added, one question is asked on a terminal: may the
PostgreSQL port send to your PostgreSQL, read-only, a SELECT whose every
table is a table of the copy, as the user DBTrail connects with, when the
copy does not answer it? Enter is yes. Without a terminal it is no unless
--capture-account, or capture-account=yes under [dbtrail-forward], says yes;
--no-capture-account says no. With neither that yes nor a forwarding user of
its own, the PostgreSQL port does not serve the server: a client that
connects gets an error that says why and how to turn it on. To let the port
read more, name a forwarding user of its own instead, a role that can log in
with SELECT on what the port should read: --forward-user or
[dbtrail-forward] user= (the question is then not asked). Later:

  bintrail-console server forward-user <server> --capture-account
  bintrail-console server forward-user <server> -u <user> -p

DBTrail's user on a PostgreSQL needs REPLICATION, and SELECT on the tables
for the first copy; docs/postgres.md has the setup of the source:

  CREATE ROLE dbtrail WITH LOGIN REPLICATION PASSWORD <a password>;
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO dbtrail;

Without --flavor postgres, the forwarding user is asked for once the server
is added, on a terminal: the user DBTrail's port for the mysql client runs
statements as on this database when the copy cannot answer them. Give it
your application's grants and no more. Enter skips it. Without a terminal,
put it in the option file:

  [dbtrail-forward]
  user=shop_fwd
  password=<its password>

For a PostgreSQL too, --forward-user names it on the command line (its
password is then asked for, or read from that group), and --no-forward asks
nothing and forwards nothing.

Without --flavor postgres, DBTrail's user, if it does not exist yet:

  CREATE USER 'dbtrail'@'%' IDENTIFIED BY <a password>;
  GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';
  GRANT SELECT, SHOW VIEW ON shop.* TO 'dbtrail'@'%';
  GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'%';

Run the second line once per database to record (shop here). Without
--schemas, DBTrail records the databases its user can read. A database
created later is not recorded until you grant it and name it: server edit
--schemas.
SELECT on *.* records every database, those made later too, and also lets
DBTrail's user read the mysql schema, password hashes included.

With --flavor mariadb there is no BACKUP_ADMIN: leave that word out. On
Amazon RDS and Aurora the last line is these two instead:

  GRANT LOCK TABLES ON *.* TO 'dbtrail'@'%';
  GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';`,
	// Not cobra.NoArgs: its error repeats the argument, and the argument a
	// mysql user leaves here is a password (`-p SECRET`).
	Args: func(cmd *cobra.Command, args []string) error {
		if len(args) > 0 {
			return errors.New("server add takes options only, and found a word that belongs to none.\n" + noPasswordOnCommandLine)
		}
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		if passwordOnCommandLine(os.Args[1:]) {
			return errors.New(noPasswordOnCommandLine)
		}
		// Before any question: a person should not type a password to be
		// told DBTrail is not running.
		c, err := resolveCtl(srvURL, srvAccessFile)
		if err != nil {
			return err
		}
		in, err := resolveAddInput(srvAdd, newTerminalAsker(), os.Stdin)
		if err != nil {
			return err
		}
		if in.IncludesSkipped > 0 {
			file := srvAdd.DefaultsFile
			if file == "-" {
				file = "the option file"
			}
			fmt.Fprintf(os.Stderr, "note: %s has %s, which DBTrail does not follow. Only that file was read.\n",
				file, plural(in.IncludesSkipped, "!include line"))
		}
		return runServerAdd(cmd.Context(), c, in, srvVerbose, cmdOut())
	},
}

var serverListCmd = &cobra.Command{
	Use:     "list",
	Aliases: []string{"ls"},
	Short:   "List the databases DBTrail reads, and whether each is being recorded",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if srvFormat != "text" && srvFormat != "json" {
			return fmt.Errorf("--format is text or json, not %q", srvFormat)
		}
		c, err := resolveCtl(srvURL, srvAccessFile)
		if err != nil {
			return err
		}
		return runServerList(cmd.Context(), c, srvFormat, cmdOut())
	},
}

var serverRemoveCmd = &cobra.Command{
	Use:     "remove <name>",
	Aliases: []string{"rm"},
	Short:   "Stop recording a database and take it off the list",
	Long: `Stops recording a database's changes and takes it off the list. What DBTrail
already recorded and copied is not deleted.

Asks before doing it; --yes does not ask.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, err := resolveCtl(srvURL, srvAccessFile)
		if err != nil {
			return err
		}
		return runServerRemove(cmd.Context(), c, args[0], srvYes, newTerminalAsker(), cmdOut())
	},
}

func init() {
	addCtlFlags(serverCmd, &srvURL, &srvAccessFile)

	f := serverAddCmd.Flags()
	// -h is the host here, as in mysql. Declaring --help with no letter is
	// what frees it: cobra only adds its own "-h, --help" when none exists.
	f.Bool("help", false, "Help for add")
	f.StringVarP(&srvAdd.Host, "host", "h", "", "Host of the database")
	f.StringVarP(&srvAdd.Port, "port", "P", "", "Port of the database (default 3306; 5432 for a PostgreSQL)")
	f.StringVarP(&srvAdd.User, "user", "u", "", "User DBTrail logs in as")
	f.BoolVarP(&srvAdd.AskPassword, "password", "p", false, "Ask for the password (it is never taken on the command line)")
	f.BoolVar(&srvAdd.PasswordStdin, "password-stdin", false, "Read the password from the first line of stdin (for scripts)")
	f.StringVar(&srvAdd.DefaultsFile, "defaults-file", "", "Read host, port, user and password from this option file (the format of ~/.my.cnf): [client], then [dbtrail]. - reads it from stdin")
	f.StringVar(&srvAdd.Name, "name", "", "What to call the server (default: made from its address). SQL clients give it to DBTrail's port: psql as the database, mysql as the user")
	f.StringVar(&srvAdd.Schemas, "schemas", "", "Comma-separated schemas to record (default: the ones the user can read; every one with SELECT on *.*)")
	f.StringVar(&srvAdd.Flavor, "flavor", "", "mysql, mariadb or postgres (default: asked of the server; a PostgreSQL has to be named)")
	f.StringVarP(&srvAdd.Database, "database", "d", "", "PostgreSQL: the database to record")
	f.StringVar(&srvAdd.Publication, "publication", "", "PostgreSQL: the publication that names the tables to record. You create it; DBTrail checks it")
	f.StringVar(&srvAdd.Slot, "slot", "", "PostgreSQL: the replication slot, which DBTrail creates (default: bintrail_<database>)")
	f.StringVar(&srvAdd.ForwardUser, "forward-user", "", "The user DBTrail's port runs statements as on this database when the copy cannot answer (default: [dbtrail-forward] in --defaults-file, or asked for on a terminal; with --flavor postgres never asked for, the capture account is asked about instead)")
	f.BoolVar(&srvAdd.NoForward, "no-forward", false, "Forward nothing: no forwarding user is asked for, and a PostgreSQL is not asked about the capture account")
	f.BoolVar(&srvAdd.CaptureAccount, "capture-account", false, "PostgreSQL: yes, the port may forward read-only with the user DBTrail connects with, only a SELECT whose every table is a table of the copy (default: asked on a terminal, no without one)")
	f.BoolVar(&srvAdd.NoCaptureAccount, "no-capture-account", false, "PostgreSQL: no, the port does not forward with the user DBTrail connects with")
	f.BoolVarP(&srvVerbose, "verbose", "v", false, "Also print how to turn on each optional improvement, and every check when there is a block to paste")
	serverAddCmd.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		// `-pSECRET` and `--password=SECRET` are what a mysql user types, and
		// the parser's own error repeats what was typed. Say it without.
		if passwordOnCommandLine(os.Args[1:]) {
			return errors.New(noPasswordOnCommandLine)
		}
		return err
	})

	serverListCmd.Flags().StringVar(&srvFormat, "format", "text", "Output format: text or json")
	serverRemoveCmd.Flags().BoolVar(&srvYes, "yes", false, "Do not ask for confirmation")

	fu := serverForwardUserCmd.Flags()
	fu.StringVarP(&srvFwd.User, "user", "u", "", "The user on your database that DBTrail forwards statements as")
	fu.BoolVarP(&srvFwd.AskPassword, "password", "p", false, "Ask for the password (it is never taken on the command line)")
	fu.BoolVar(&srvFwd.PasswordStdin, "password-stdin", false, "Read the password from the first line of stdin (for scripts)")
	fu.BoolVar(&srvFwd.Remove, "remove", false, "Remove the forwarding user")
	fu.BoolVar(&srvFwd.CaptureAccount, "capture-account", false, "Let the port forward with the user DBTrail captures with, read-only and only statements that read tables of the copy (PostgreSQL port; a forwarding user set with -u is used instead while there is one)")
	fu.BoolVar(&srvFwd.NoCaptureAccount, "no-capture-account", false, "Stop the port from forwarding with the user DBTrail captures with")
	serverForwardUserCmd.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		if passwordOnCommandLine(os.Args[1:]) {
			return errors.New(noPasswordOnCommandLine)
		}
		return err
	})

	serverCmd.AddCommand(serverAddCmd, serverListCmd, serverRemoveCmd, serverForwardUserCmd)
	rootCmd.AddCommand(serverCmd)
}

const noPasswordOnCommandLine = "The password is never taken on the command line, where the shell history and ps would keep it.\nUse -p alone to be asked for it, --password-stdin, or --defaults-file"

// passwordOnCommandLine reports whether the arguments carry a password the
// way the mysql client takes one: `-pSECRET` or `--password=SECRET`. Here -p
// is a switch, so the flag parser would read `-phunter2` as -p followed by
// -h unter2: no error, and a piece of the password sent off as a host name.
// It must be caught before the parsed values are used for anything.
func passwordOnCommandLine(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		// --password-stdin=X too: the parser's error for a switch given a
		// value repeats the value.
		if strings.HasPrefix(a, "--password=") || strings.HasPrefix(a, "--password-stdin=") {
			return true
		}
		if !strings.HasPrefix(a, "-") || strings.HasPrefix(a, "--") {
			continue
		}
		// A group of one-letter options: -vp is fine, -pv is not (it is what
		// a password starting with v looks like), and after h, P or u the
		// rest of the word is that option's value.
		for i := 1; i < len(a); i++ {
			if a[i] == 'h' || a[i] == 'P' || a[i] == 'u' {
				break
			}
			if a[i] == 'p' && i+1 < len(a) {
				return true
			}
		}
	}
	return false
}

// fwdFlags is what `server forward-user` was given on its command line.
type fwdFlags struct {
	User          string
	AskPassword   bool
	PasswordStdin bool
	Remove        bool
	// CaptureAccount and NoCaptureAccount save the answer about forwarding
	// with the account DBTrail captures with (#3054).
	CaptureAccount   bool
	NoCaptureAccount bool
}

var srvFwd fwdFlags

var serverForwardUserCmd = &cobra.Command{
	Use:   "forward-user <server>",
	Short: "Name the user DBTrail runs statements as on your database when the copy cannot answer",
	Long: `What the copy cannot answer can run on your database, as this user, one per
server. Give it the grants of the application that connects to DBTrail's
port, and no more: whoever has the port's password can run what this user
can.

  bintrail-console server forward-user shop -u shop_fwd -p
  echo "$PASSWORD" | bintrail-console server forward-user shop -u shop_fwd --password-stdin
  bintrail-console server forward-user shop --remove
  bintrail-console server forward-user shop --capture-account

On a PostgreSQL, the port sends as this user, read-only, every statement the
copy is not known to answer as PostgreSQL does, and a client's transaction
blocks. For an application that reads the tables of the public schema:

  CREATE ROLE shop_fwd LOGIN PASSWORD <a password>;
  GRANT SELECT ON ALL TABLES IN SCHEMA public TO shop_fwd;

With --capture-account the PostgreSQL port may forward with the user DBTrail
captures with instead, so no second user is needed: only plain reads,
read-only, and only statements whose every table is a table of the copy.
--no-capture-account takes it back. A user set with -u is used instead while
there is one.

On the mysql client's port (3309), a statement the copy cannot answer runs as
this user with Engine Routing on (bintrail-console port routing on). That
port forwards only as a user set with -u, whatever --capture-account says.
For an application that reads the shop schema:

  CREATE USER 'shop_fwd'@'%' IDENTIFIED BY <a password>;
  GRANT SELECT ON shop.* TO 'shop_fwd'@'%';

It changes this one setting and leaves the rest of the server as it is.`,
	Args: func(cmd *cobra.Command, args []string) error {
		if len(args) != 1 {
			return errors.New("name one server: server forward-user <server> -u <user> -p\n" + noPasswordOnCommandLine)
		}
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		if passwordOnCommandLine(os.Args[1:]) {
			return errors.New(noPasswordOnCommandLine)
		}
		c, err := resolveCtl(srvURL, srvAccessFile)
		if err != nil {
			return err
		}
		return runServerForwardUser(cmd.Context(), c, args[0], srvFwd, newTerminalAsker(), os.Stdin, cmdOut())
	},
}

func runServerForwardUser(ctx context.Context, c *ctlClient, name string, f fwdFlags, ask asker, stdin io.Reader, out io.Writer) error {
	user := strings.TrimSpace(f.User)
	if f.CaptureAccount || f.NoCaptureAccount {
		if f.CaptureAccount && f.NoCaptureAccount || f.Remove || user != "" || f.AskPassword || f.PasswordStdin {
			return errors.New("--capture-account and --no-capture-account take nothing else: they answer one question, whether the port may forward with the user DBTrail captures with")
		}
		return runForwardCaptureAnswer(ctx, c, name, f.CaptureAccount, out)
	}
	switch {
	case f.Remove && (user != "" || f.AskPassword || f.PasswordStdin):
		return errors.New("--remove takes nothing else: it removes the forwarding user")
	case !f.Remove && user == "":
		return errors.New("which user? Give it with -u, or --remove to remove the one set")
	case f.AskPassword && f.PasswordStdin:
		return errors.New("-p and --password-stdin both say where the password comes from: use one")
	}
	s, err := serverByName(ctx, c, name)
	if err != nil {
		return err
	}
	path := "/api/servers/" + s.ID + "/route"
	if f.Remove {
		if err := c.do(ctx, http.MethodDelete, path, nil, nil); err != nil {
			return err
		}
		if s.Flavor == console.FlavorPostgres && s.ForwardWithCaptureAccount {
			fmt.Fprintf(out, "%q has no forwarding user now. It may forward with the user DBTrail captures with, so the PostgreSQL port does that from now on: read-only, and only a SELECT whose every table is a table of the copy. Take that back with --no-capture-account.\n", s.Name)
			return nil
		}
		if s.Flavor == console.FlavorPostgres {
			fmt.Fprintf(out, "%q has no forwarding user now, so the PostgreSQL port does not serve it: a client that connects gets an error that says why and how to serve it. Serve it again:  bintrail-console server forward-user %s --capture-account\n", s.Name, mysqlLineUser(s.Name))
			return nil
		}
		fmt.Fprintf(out, "%q has no forwarding user now: with Engine Routing on, a statement the copy cannot answer is refused.\n", s.Name)
		return nil
	}
	var password string
	switch {
	case f.PasswordStdin:
		line, rerr := bufio.NewReader(stdin).ReadString('\n')
		if rerr != nil && line == "" {
			return fmt.Errorf("--password-stdin: nothing to read on stdin (%v)", rerr)
		}
		password = strings.TrimRight(line, "\r\n")
	case !ask.Interactive():
		return errors.New("no password: this is not a terminal, so it cannot be asked for. Use --password-stdin")
	default:
		if password, err = ask.Secret(fmt.Sprintf("Password of %s on your %s", user, sourceWord(s))); err != nil {
			return err
		}
	}
	if password == "" {
		return errors.New("the password is empty")
	}
	notTried, err := setForwardUser(ctx, c, s, user, password)
	if err != nil {
		return err
	}
	if s.Flavor == console.FlavorPostgres {
		fmt.Fprintln(out, pgForwardsAsLine(s.Name, user))
		return nil
	}
	fmt.Fprintf(out, "%s Engine Routing uses it once it is on:  bintrail-console port routing on\n", forwardsAsLine(s.Name, user, notTried))
	return nil
}

// sourceWord names the database a server's source is, for the questions and
// refusals about its forwarding user.
func sourceWord(s ctlServer) string {
	if s.Flavor == console.FlavorPostgres {
		return "PostgreSQL"
	}
	return "MySQL"
}

// setForwardUser saves user as server s's forwarding account and checks
// that DBTrail says so. The capture user is refused before anything is sent:
// the port never forwards as it, and saving it would leave an account that
// does nothing. The daemon tries the login of a MySQL or MariaDB account
// before it saves it, and refuses one that fails; notTried is why it could
// not try. Shared by `server forward-user` and `server add`.
func setForwardUser(ctx context.Context, c *ctlClient, s ctlServer, user, password string) (notTried string, err error) {
	if s.SourceUser != "" && user == s.SourceUser {
		return "", fmt.Errorf("%s is the user DBTrail reads %q with, and the port never forwards as that one: it can read far more than an application should. Create another user on your %s, with the application's grants, and set that one", user, s.Name, sourceWord(s))
	}
	var saved ctlServer
	if err := c.do(ctx, http.MethodPut, "/api/servers/"+s.ID+"/route", map[string]string{"user": user, "password": password}, &saved); err != nil {
		return "", err
	}
	if !saved.HasRoute || saved.RouteUser != user {
		return "", fmt.Errorf("DBTrail took the request and %q does not forward as %s. See `bintrail-console server list`", s.Name, user)
	}
	// Saved, and of no use: the daemon knows the capture user better than
	// this command does (a name the list did not carry).
	if saved.RouteIsCapture {
		return "", fmt.Errorf("%s is the user DBTrail reads %q with, and the port never forwards as that one: it can read far more than an application should. Create another user on your %s, with the application's grants, and set that one", user, s.Name, sourceWord(s))
	}
	return saved.RouteNotTried, nil
}

// forwardsAsLine says a MySQL or MariaDB server forwards as user, or, when
// the login could not be tried, that it is set and not known to work.
func forwardsAsLine(name, user, notTried string) string {
	if notTried != "" {
		return fmt.Sprintf("%q is set to forward as %s. Its login was not tried: %s.", name, user, notTried)
	}
	return fmt.Sprintf("%q forwards as %s.", name, user)
}

// addForwardUser sets the forwarding account of a server `server add` just
// added (#2686): the one resolveForward settled, or one asked for now.
// Enter at the question skips it. A failure leaves the server added and
// recording, and says so (errAddedNoForward).
func addForwardUser(ctx context.Context, c *ctlClient, in addInput, res ctlCheckResponse, out io.Writer) error {
	user, password := in.FwdUser, in.FwdPassword
	if user == "" {
		if !in.FwdAsk || in.ask == nil {
			return nil
		}
		fmt.Fprintf(out, "\nThe forwarding user: what DBTrail's MySQL port runs statements as on this database when the copy cannot answer. Give it your application's grants and no more.\n")
		var err error
		if user, err = in.ask.Line("Forwarding user (Enter to skip)", ""); err != nil {
			return fmt.Errorf("%w: %v", errAddedNoForward, err)
		}
		if user = strings.TrimSpace(user); user == "" {
			fmt.Fprintf(out, "Skipped. Set it later:  bintrail-console server forward-user %s -u <user> -p\n\n", mysqlLineUser(res.Name))
			return nil
		}
		if user == in.User {
			return fmt.Errorf("%w. %s is the user DBTrail reads %q with, and the port never forwards as that one. Set another one:  bintrail-console server forward-user %s -u <user> -p",
				errAddedNoForward, user, res.Name, mysqlLineUser(res.Name))
		}
		if password, err = in.ask.Secret(fmt.Sprintf("Password of %s", user)); err != nil {
			return fmt.Errorf("%w: %v", errAddedNoForward, err)
		}
		if password == "" {
			return fmt.Errorf("%w: the password is empty. Set it:  bintrail-console server forward-user %s -u %s -p", errAddedNoForward, mysqlLineUser(res.Name), user)
		}
	}
	if res.Server == nil || res.Server.ID == "" {
		return fmt.Errorf("%w: DBTrail did not say which server it saved. Set it:  bintrail-console server forward-user %s -u %s -p", errAddedNoForward, mysqlLineUser(res.Name), user)
	}
	s := *res.Server
	if s.Name == "" {
		s.Name = res.Name
	}
	if s.SourceUser == "" {
		s.SourceUser = in.User
	}
	notTried, err := setForwardUser(ctx, c, s, user, password)
	if err != nil {
		return fmt.Errorf("%w: %v\nSet it once that is fixed:  bintrail-console server forward-user %s -u %s -p", errAddedNoForward, err, mysqlLineUser(res.Name), user)
	}
	fmt.Fprintf(out, "%s\n\n", forwardsAsLine(res.Name, user, notTried))
	return nil
}

func newTerminalAsker() asker {
	return &terminalAsker{
		in:       bufio.NewReader(os.Stdin),
		isTerm:   func() bool { return term.IsTerminal(int(os.Stdin.Fd())) },
		readPass: func() ([]byte, error) { return term.ReadPassword(int(os.Stdin.Fd())) },
	}
}

// addInput is a database to add, with nothing left to ask.
type addInput struct {
	Host, Port, User, Password string
	Name, Schemas, Flavor      string
	// Database, Slot and Publication: a PostgreSQL's (see addFlags).
	Database, Slot, Publication string
	// FwdUser and FwdPassword are the forwarding account, when it is known
	// before the server is added (a flag, the option file, or both).
	// FwdAsk: none is known, and there is someone to ask once the server is
	// added. ask is who is asked; nil asks nobody.
	FwdUser, FwdPassword string
	FwdAsk               bool
	ask                  asker
	// Capture is what is done about the capture account once a PostgreSQL
	// is added (#3054, resolveCapture); captureWhy says why it was not
	// asked (captureNotAsked), or what said no (captureNo).
	Capture    captureAnswer
	captureWhy string
	// IncludesSkipped counts the option file's !include lines, which were
	// not followed: worth saying when what they hold is what is missing.
	IncludesSkipped int
}

// captureNotMySQL refuses the capture account's flags and key on a MySQL or
// MariaDB add (#3054).
const captureNotMySQL = "--capture-account, --no-capture-account and capture-account in the option file are a PostgreSQL's: the MySQL port forwards only as a forwarding user of its own"

// resolveAddInput settles what to add from, in order of who wins: the
// command line, the option file, the person at the terminal.
func resolveAddInput(f addFlags, ask asker, stdin io.Reader) (addInput, error) {
	in := addInput{
		Host: strings.TrimSpace(f.Host), Port: strings.TrimSpace(f.Port), User: strings.TrimSpace(f.User),
		Name: strings.TrimSpace(f.Name), Schemas: strings.TrimSpace(f.Schemas),
		Flavor: strings.ToLower(strings.TrimSpace(f.Flavor)),
	}
	// Before anything is asked: the daemon refuses the same name (#3899).
	if err := console.NameCharRefusal(in.Name); err != nil {
		return addInput{}, err
	}
	switch in.Flavor {
	case "", doctor.FlavorMySQL, doctor.FlavorMariaDB:
	case console.FlavorPostgres, "postgresql":
		in.Flavor = console.FlavorPostgres
	default:
		return addInput{}, fmt.Errorf("--flavor is mysql, mariadb or postgres, not %q", f.Flavor)
	}
	pg := in.Flavor == console.FlavorPostgres
	in.Database, in.Slot, in.Publication = strings.TrimSpace(f.Database), strings.TrimSpace(f.Slot), strings.TrimSpace(f.Publication)
	if !pg && (in.Database != "" || in.Slot != "" || in.Publication != "") {
		return addInput{}, errors.New("--database, --slot and --publication are a PostgreSQL's: add --flavor postgres")
	}
	// The flags alone, before anything is asked (the option file's key is
	// read later, with the file).
	if !pg && (f.CaptureAccount || f.NoCaptureAccount) {
		return addInput{}, errors.New(captureNotMySQL)
	}
	if f.CaptureAccount && f.NoCaptureAccount {
		return addInput{}, errors.New("--capture-account and --no-capture-account say opposite things: use one")
	}
	defaultPort := "3306"
	if pg {
		defaultPort = "5432"
	}
	if f.AskPassword && f.PasswordStdin {
		return addInput{}, errors.New("-p and --password-stdin both say where the password comes from: use one")
	}

	// "-" is the option file on stdin, for a caller whose file is not on the
	// disk this program sees (the dbtrail command of a Docker install runs it
	// in a container). Stdin is then spent: nothing can be asked for.
	fileOnStdin := f.DefaultsFile == "-"
	if fileOnStdin && f.PasswordStdin {
		return addInput{}, errors.New("--defaults-file - and --password-stdin both read stdin: put the password in the option file")
	}
	var fwdFile mycnf.Client
	if f.DefaultsFile != "" {
		var file mycnf.File
		var err error
		if fileOnStdin {
			file, err = mycnf.ReadFile(stdin, "on stdin")
		} else {
			file, err = mycnf.Open(f.DefaultsFile)
		}
		if err != nil {
			return addInput{}, err
		}
		cnf, err := file.Client("client", "dbtrail")
		if err != nil {
			return addInput{}, err
		}
		// The forwarding account is its own group and nothing else: read
		// with [client], it would take the capture user, which the port
		// never forwards as.
		if fwdFile, err = file.Client("dbtrail-forward"); err != nil {
			return addInput{}, err
		}
		// Refused before a password is asked for, as the flags are.
		if !pg && fwdFile.CaptureAccount != "" {
			return addInput{}, errors.New(captureNotMySQL)
		}
		if in.Host == "" {
			in.Host = cnf.Host
		}
		if in.Port == "" {
			in.Port = cnf.Port
		}
		if in.User == "" {
			in.User = cnf.User
		}
		// -p and --password-stdin say "not the file's".
		if !f.AskPassword && !f.PasswordStdin {
			in.Password = cnf.Password
		}
		in.IncludesSkipped = len(cnf.Includes)
		if in.Host == "" && cnf.Socket != "" {
			return addInput{}, fmt.Errorf("%s connects through a socket (%s) and names no host. DBTrail connects over the network: add -h, or a host line under [dbtrail]", f.DefaultsFile, cnf.Socket)
		}
	}

	interactive := ask.Interactive() && !f.PasswordStdin && !fileOnStdin
	var err error
	if in.Host == "" {
		if !interactive {
			return addInput{}, errors.New("which database? Give its host with -h (or in --defaults-file)")
		}
		if in.Host, err = ask.Line("Host", ""); err != nil {
			return addInput{}, err
		}
		if in.Host == "" {
			return addInput{}, errors.New("no host given")
		}
		if in.Port == "" {
			if in.Port, err = ask.Line("Port", defaultPort); err != nil {
				return addInput{}, err
			}
		}
	}
	// An IPv6 address in brackets is the same address; a host:port in one
	// word is not a host.
	if h := in.Host; len(h) > 2 && h[0] == '[' && h[len(h)-1] == ']' {
		in.Host = h[1 : len(h)-1]
	}
	if strings.ContainsAny(in.Host, " \t/@[]") || (strings.Count(in.Host, ":") == 1) {
		return addInput{}, fmt.Errorf("%q is not a host name or address. The port goes in -P", in.Host)
	}
	if in.Port == "" {
		in.Port = defaultPort
	}
	if n, perr := strconv.Atoi(in.Port); perr != nil || n < 1 || n > 65535 {
		return addInput{}, fmt.Errorf("the port is a number from 1 to 65535, not %q", in.Port)
	}
	// What answers there is asked in MySQL's protocol, which a PostgreSQL
	// does not speak: said here, before a password is asked for.
	if in.Flavor == "" && in.Port == "5432" {
		return addInput{}, errors.New("5432 is PostgreSQL's port. For a PostgreSQL add --flavor postgres, with -d <database> and --publication <name>; for a MySQL that listens there, add --flavor mysql")
	}
	if in.User == "" {
		if !interactive {
			return addInput{}, errors.New("which user? Give it with -u (or in --defaults-file)")
		}
		if in.User, err = ask.Line("User", "dbtrail"); err != nil {
			return addInput{}, err
		}
	}

	switch {
	case f.PasswordStdin:
		line, rerr := bufio.NewReader(stdin).ReadString('\n')
		if rerr != nil && line == "" {
			return addInput{}, fmt.Errorf("--password-stdin: nothing to read on stdin (%v)", rerr)
		}
		in.Password = strings.TrimRight(line, "\r\n")
	case in.Password == "":
		if fileOnStdin {
			return addInput{}, errors.New("the option file has no password. It was read from stdin, so the password cannot be asked for: add a password line to it")
		}
		if !ask.Interactive() {
			return addInput{}, errors.New("no password: this is not a terminal, so it cannot be asked for. Use --password-stdin or --defaults-file")
		}
		if in.Password, err = ask.Secret(fmt.Sprintf("Password of %s on %s", in.User, in.Host)); err != nil {
			return addInput{}, err
		}
	}
	if in.Password == "" {
		return addInput{}, errors.New("the password is empty. DBTrail needs a user with a password")
	}
	if pg {
		if err := resolvePostgres(&in, ask, interactive); err != nil {
			return addInput{}, err
		}
		// The forwarding user, settled as a MySQL's is (#3020), and never
		// asked for: on the default path the question is whether the port
		// may forward with the capture account (#3054).
		if err := resolveForward(&in, f, fwdFile, ask, interactive); err != nil {
			return addInput{}, err
		}
		in.FwdAsk = false
		if err := resolveCapture(&in, f, fwdFile, ask, interactive); err != nil {
			return addInput{}, err
		}
		return in, nil
	}
	if err := resolveForward(&in, f, fwdFile, ask, ask.Interactive() && !f.PasswordStdin && !fileOnStdin); err != nil {
		return addInput{}, err
	}
	return in, nil
}

// pgSlotNameRE is what PostgreSQL takes as a replication slot's name.
var pgSlotNameRE = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

// resolvePostgres settles what a PostgreSQL needs beyond its address and
// login (#2773): the database, the publication its operator created, and the
// slot DBTrail creates. The database and the publication have no default
// worth guessing; the slot's is made from the database.
func resolvePostgres(in *addInput, ask asker, interactive bool) error {
	var err error
	if in.Database == "" {
		if !interactive {
			return errors.New("which database of that PostgreSQL? Give it with -d")
		}
		if in.Database, err = ask.Line("Database", ""); err != nil {
			return err
		}
		if in.Database = strings.TrimSpace(in.Database); in.Database == "" {
			return errors.New("no database given")
		}
	}
	if in.Publication == "" {
		if !interactive {
			return errors.New("which publication names the tables to record? Give it with --publication (you create it: CREATE PUBLICATION bintrail_pub FOR ALL TABLES;)")
		}
		if in.Publication, err = ask.Line("Publication (you create it; see docs/postgres.md)", "bintrail_pub"); err != nil {
			return err
		}
		if in.Publication = strings.TrimSpace(in.Publication); in.Publication == "" {
			return errors.New("no publication given")
		}
	}
	if in.Slot == "" {
		in.Slot = pgDefaultSlot(in.Database)
		if interactive {
			if in.Slot, err = ask.Line("Replication slot (DBTrail creates it)", in.Slot); err != nil {
				return err
			}
			in.Slot = strings.TrimSpace(in.Slot)
		}
	}
	if !pgSlotNameRE.MatchString(in.Slot) {
		return fmt.Errorf("%q cannot name a replication slot: lowercase letters, digits and _ only, at most 63. Name one with --slot", in.Slot)
	}
	return nil
}

// pgDefaultSlot is the slot's name when none is given: bintrail_ and the
// database's name, with what a slot's name cannot hold turned into _ and
// cut to PostgreSQL's 63.
func pgDefaultSlot(database string) string {
	var b strings.Builder
	b.WriteString("bintrail_")
	for _, c := range strings.ToLower(database) {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
			b.WriteRune(c)
		} else {
			b.WriteByte('_')
		}
	}
	if s := b.String(); len(s) > 63 {
		return s[:63]
	}
	return b.String()
}

// resolveForward settles the forwarding account before anything is checked
// or saved (#2686): from --forward-user, from the option file's
// [dbtrail-forward], or, when neither names one, to be asked for once the
// server is added. Every refusal here happens with nothing saved.
func resolveForward(in *addInput, f addFlags, file mycnf.Client, ask asker, canAsk bool) error {
	flagUser := strings.TrimSpace(f.ForwardUser)
	if f.NoForward && (flagUser != "" || file.User != "") {
		named := "--forward-user"
		if flagUser == "" {
			named = "[dbtrail-forward] in the option file"
		}
		return fmt.Errorf("--no-forward and %s say opposite things: use one", named)
	}
	if f.NoForward {
		return nil
	}
	in.FwdUser = flagUser
	if in.FwdUser == "" {
		in.FwdUser = file.User
	}
	if in.FwdUser == "" {
		if file.Password != "" {
			return errors.New("[dbtrail-forward] in the option file has a password and no user: add a user line")
		}
		if canAsk {
			in.FwdAsk, in.ask = true, ask
		}
		return nil
	}
	if in.FwdUser == in.User {
		return fmt.Errorf("%s is the user DBTrail reads this database with, and the port never forwards as that one: it can read far more than an application should. Name another user, with your application's grants", in.FwdUser)
	}
	// The file's password goes with the file's user, not with a different
	// user named on the command line.
	if file.User == "" || file.User == in.FwdUser {
		in.FwdPassword = file.Password
	}
	if in.FwdPassword != "" {
		return nil
	}
	if !canAsk {
		return fmt.Errorf("no password for the forwarding user %s: this is not a terminal, so it cannot be asked for. Put it under [dbtrail-forward] in the option file, or use --no-forward", in.FwdUser)
	}
	pw, err := ask.Secret(fmt.Sprintf("Password of the forwarding user %s", in.FwdUser))
	if err != nil {
		return err
	}
	if pw == "" {
		return errors.New("the forwarding user's password is empty")
	}
	in.FwdPassword = pw
	return nil
}

// What the daemon answers, as far as these commands read it.
type ctlCheckResponse struct {
	OK     bool                  `json:"ok"`
	Name   string                `json:"name"`
	Doctor *console.DoctorReport `json:"doctor"`
	Error  string                `json:"error"`
	Kept   bool                  `json:"kept"`
	// Port is the MySQL port after the server was added (#2686). Absent
	// from a DBTrail older than that, which says nothing about the port.
	Port *ctlNewServerPort `json:"port"`
	// Server is the server as it was saved; its id is where the forwarding
	// account goes.
	Server *ctlServer `json:"server"`
	// SchemasReadable: no databases were named, and these, the ones the
	// user can read, are what is recorded (console.connectCheckResponse).
	SchemasReadable []string `json:"schemas_readable"`
	SchemasUnlisted []string `json:"schemas_unlisted"`
}

// ctlNewServerPort is the port as the answer to an added server gives it:
// its state and, when this add turned it on, the password made for it.
type ctlNewServerPort struct {
	ctlPort
	TurnedOn    bool   `json:"turned_on"`
	NotTurnedOn string `json:"not_turned_on"`
}

type ctlServer struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	HasSource  bool   `json:"has_source"`
	SourceHost string `json:"source_host"`
	SourcePort string `json:"source_port"`
	SourceUser string `json:"source_user"`
	Schemas    string `json:"schemas,omitempty"`
	// SchemasEdit: in the answer to an edit that changed the schemas, what
	// it did to the capture (#3780).
	SchemasEdit *ctlSchemasEdit `json:"schemas_edit,omitempty"`
	// HasRoute and RouteUser are the forwarding account, when one is set.
	HasRoute  bool   `json:"has_route,omitempty"`
	RouteUser string `json:"route_user,omitempty"`
	// RouteIsCapture: the saved forwarding account is the one DBTrail
	// captures with, which the port refuses to forward as.
	RouteIsCapture bool `json:"route_is_capture,omitempty"`
	// RouteNotTried: in the answer to saving a forwarding user, why its login
	// was not tried; empty when it was, and worked.
	RouteNotTried string `json:"route_not_tried,omitempty"`
	// ForwardWithCaptureAccount is the saved answer about forwarding with
	// the capture account (#3054).
	ForwardWithCaptureAccount bool `json:"forward_with_capture_account,omitempty"`
	// RouteUnreadable: a saved forwarding account that cannot be read;
	// CaptureAccountRefused: why the capture account cannot be forwarded
	// with although the answer is yes.
	RouteUnreadable       bool   `json:"route_unreadable,omitempty"`
	CaptureAccountRefused string `json:"capture_account_refused,omitempty"`
	// CaptureAccountWarning: in the answer to saving the yes, what the
	// checks say of the capture account's power, "" for none.
	CaptureAccountWarning string `json:"capture_account_warning,omitempty"`
	// SQLFresh is the mode this server's entry asks for on the MySQL port
	// (fresh, or fast); SQLFreshSaved says it was chosen, as opposed to the
	// default. What the router applies is `port mode`'s to say.
	SQLFresh      bool `json:"sql_fresh"`
	SQLFreshSaved bool `json:"sql_fresh_saved"`
	// SQLMaxBehindSource is the copy's lag limit saved for this server on
	// the MySQL port, in seconds, 0 for none (#2777). Nil when the daemon is
	// older than the limit and does not say: that is not "off".
	SQLMaxBehindSource *int64 `json:"sql_max_behind_source_seconds,omitempty"`
	// MonitorState is whether its changes are being recorded: running,
	// pending, stopped, failed... Empty for a server with no source, and on
	// a DBTrail that records nothing itself (`serve`).
	MonitorState string `json:"monitor_state,omitempty"`
	// Flavor is the source's family: mysql, mariadb or postgres. Empty from
	// a DBTrail older than the field, which is read as not PostgreSQL.
	Flavor string `json:"flavor,omitempty"`
}

// mode is how `server list` shows the mode saved for the server's statements
// on the MySQL port: fresh or fast, "(default)" when nothing was chosen. The
// server DBTrail was started with has no choice of its own and is fast; one
// with no source is not answered on the port.
func (s ctlServer) mode() string {
	switch {
	case s.Kind == "ephemeral":
		return "fast"
	case !s.HasSource:
		return "-"
	}
	m := "fast"
	if s.SQLFresh {
		m = "fresh"
	}
	if !s.SQLFreshSaved {
		m += " (default)"
	}
	return m
}

// recording is the word `server list` shows for the server's state.
func (s ctlServer) recording() string {
	switch {
	case s.MonitorState != "":
		return s.MonitorState
	case s.Kind == "ephemeral":
		// The one DBTrail was started with: it has no entry to stop or remove.
		return "set at startup"
	case s.HasSource:
		return "not by this DBTrail"
	}
	return "-"
}

func (s ctlServer) address() string {
	if s.SourceHost == "" {
		return "-"
	}
	return net.JoinHostPort(s.SourceHost, s.SourcePort)
}

// errNotAdded is every way `server add` ends with nothing saved after the
// daemon was asked; errAddedStopped is the one way it ends with the server
// saved and not recording.
var (
	errNotAdded     = errors.New("the database was not added")
	errAddedStopped = errors.New("the database is on the list, stopped")
	// errAddedNoForward: the database was added and is recording, and its
	// forwarding user was not set.
	errAddedNoForward = errors.New("the database was added and is recording, without a forwarding user")
)

// saidError is an error whose text the command printed itself, as the last
// line of its output: Main exits 1 and prints nothing more. With no terminal
// (the dbtrail command of a Docker install in a pipe or a script) Docker
// brings the output and the error output over two streams, so a line on the
// second can come out before the ones printed before it on the first.
type saidError struct{ error }

func (e saidError) Unwrap() error { return e.error }

// villageSQLAddNote is what server add says before the checks of a VillageSQL
// (#3466): what it is recorded as, and the one kind of table it leaves out
// (#3467: such a column's value reaches DBTrail as raw bytes). The check "No
// column of an extension type" below it names each such table.
const villageSQLAddNote = "This is VillageSQL. DBTrail records it as a MySQL server. A table with a column whose type an extension defines\n" +
	"(UUID, INET, COMPLEX and others) is left out of capture and of the copy; the checks below name each one."

func runServerAdd(ctx context.Context, c *ctlClient, in addInput, verbose bool, out io.Writer) error {
	// What answers there, before any login: its flavor, and the one mistake
	// worth fixing without asking, a 127.0.0.1 typed for a DBTrail that runs
	// in a container, where that address is the container itself. --flavor
	// overrides the flavor it finds, not the question. Not a PostgreSQL:
	// the question is asked in MySQL's protocol. A PostgreSQL's loopback is
	// asked about on its own route (pgAddLoopback).
	pg := in.Flavor == console.FlavorPostgres
	if pg {
		if err := pgAddLoopback(ctx, c, &in, out); err != nil {
			return err
		}
	}
	village := false
	if !pg {
		var id doctor.Identification
		err := c.do(ctx, http.MethodPost, "/api/servers/identify",
			map[string]string{"source_host": in.Host, "source_port": in.Port}, &id)
		var apiErr *ctlAPIError
		switch {
		case err == nil:
			if id.Kind == doctor.KindLoopbackInContainer && id.Suggest != "" {
				if h, p, serr := net.SplitHostPort(id.Suggest); serr == nil {
					fmt.Fprintf(out, "DBTrail runs in a container, where %s is the container itself. A database answers at %s: using that.\n",
						in.Host, id.Suggest)
					in.Host, in.Port = h, p
				}
			}
			if in.Flavor == "" {
				in.Flavor = id.Flavor
			}
			village = id.Flavor == doctor.FlavorMySQL && doctor.IsVillageSQL(id.Version)
		case errors.As(err, &apiErr) && apiErr.Status == http.StatusBadRequest:
			// An address it would not even try. The checks below say why.
		default:
			return err
		}
	}
	if in.Flavor == "" {
		in.Flavor = doctor.FlavorMySQL
	}
	if village && in.Flavor == doctor.FlavorMySQL {
		fmt.Fprintln(out, villageSQLAddNote)
	}

	fmt.Fprintf(out, "Checking %s as %s ...\n", net.JoinHostPort(in.Host, in.Port), in.User)
	var res ctlCheckResponse
	body := map[string]any{
		"flavor": in.Flavor, "name": in.Name,
		"source_host": in.Host, "source_port": in.Port,
		"source_user": in.User, "source_password": in.Password,
		"schemas": in.Schemas,
		// Not the Connect screen: leave the form someone may be filling in
		// a browser as it is.
		"no_draft": true,
	}
	if pg {
		body["source_database"], body["source_slot"], body["source_publication"] = in.Database, in.Slot, in.Publication
	}
	err := c.do(ctx, http.MethodPost, "/api/servers/check", body, &res)
	if err != nil {
		return err
	}
	// A PostgreSQL that failed with a block that fixes it: the block is what
	// there is to read, not the list of checks.
	block := !res.OK && res.Doctor != nil && res.Doctor.FixBlock != "" && res.Doctor.Failed > 0
	var failed int
	var fix bytes.Buffer // all of it, to know whether it could be printed
	switch {
	case block && verbose:
		failed = printChecks(&fix, res.Doctor, true)
	case block:
		failed = printFix(&fix, res.Doctor)
	default:
		failed = printChecks(out, res.Doctor, verbose)
	}
	switch {
	case res.OK:
		fmt.Fprintf(out, "\nAdded %q. DBTrail is recording its changes.\n", res.Name)
		if len(res.SchemasReadable) > 0 {
			fmt.Fprintln(out, readableSchemasLine(res.Name, in.User,
				editSchemasCommand("bintrail-console server edit", res.Name, res.SchemasReadable), res.SchemasReadable, res.SchemasUnlisted))
		}
		// The port's password exists in this answer only: printed before the
		// forwarding user (MySQL) or the capture account (PostgreSQL) is
		// asked about or set, so neither a Ctrl-C at the question nor a
		// refused account loses it.
		if pg {
			// Not said when the capture account is dealt with next: that
			// says it itself, whatever the answer.
			var saved portSaved
			if res.Port != nil && res.Port.Enabled != nil && *res.Port.Enabled {
				saved = checkPortPasswordPG(c, &res.Port.ctlPort)
			}
			printNewServerPortPG(out, res.Port, res.Name, in.FwdUser == "" && in.Capture == captureNone, saved)
			err := addForwardUserPG(ctx, c, in, res, out)
			if err == nil {
				err = addCaptureAnswerPG(ctx, c, in, res, out)
			}
			printFirstSnapshotNext(ctx, c, res, "", out)
			return err
		}
		// Saved for port connect before anything is printed about the port,
		// which says whether it was.
		var saved portSaved
		if res.Port != nil && res.Port.Enabled != nil && *res.Port.Enabled {
			saved = savePortClientFile(c, &res.Port.ctlPort)
		}
		printNewServerPort(out, res.Port, res.Name, in.FwdUser == "", saved)
		if err := addForwardUser(ctx, c, in, res, out); err != nil {
			printFirstSnapshotNext(ctx, c, res, firstSnapshotMachineNote, out)
			return err
		}
		printFirstSnapshotNext(ctx, c, res, firstSnapshotMachineNote, out)
		return nil
	case failed > 0:
		it := "them"
		if failed == 1 {
			it = "it"
		}
		if block {
			// Said after the block and on the same output: on the error output
			// it can reach the person before the block (saidError).
			err := fmt.Errorf("%w: %s failed. Run the block above, read its notes, and run the command again", errNotAdded, plural(failed, "check"))
			last := pgFixEnd
			if verbose {
				last = err.Error()
			}
			fmt.Fprintf(&fix, "\n%s\n", last)
			if _, werr := out.Write(fix.Bytes()); werr != nil {
				return fmt.Errorf("%w (its output could not be printed: %v)", err, werr)
			}
			return saidError{err}
		}
		return fmt.Errorf("%w: %s failed. Fix %s and run the command again", errNotAdded, plural(failed, "check"), it)
	case res.Error != "" && res.Kept:
		if pg && in.Capture == captureYes {
			// The yes asked for was not saved either: said, with how.
			return fmt.Errorf("%w: the checks passed, and recording did not start: %s\nForwarding with the user DBTrail connects with was not saved either:  bintrail-console server forward-user %s --capture-account\nSee `bintrail-console server list`", errAddedStopped, res.Error, mysqlLineUser(res.Name))
		}
		return fmt.Errorf("%w: the checks passed, and recording did not start: %s\nSee `bintrail-console server list`", errAddedStopped, res.Error)
	case res.Error != "":
		return fmt.Errorf("%w: the checks passed, and recording did not start: %s", errNotAdded, res.Error)
	default:
		return errors.New("DBTrail did not say whether the database was added. See `bintrail-console server list`")
	}
}

// portPasswordKeptLine is what adding the first server says about the port's
// password when one was made before the server was added: it is kept, so the
// answer shows none.
const portPasswordKeptLine = "Its password is the one made before this server was added, which is not shown again. If it was not kept, make a new one:  bintrail-console port new-password"

// printNewServerPort says where the MySQL port stands after a server was
// added (#2686). Adding the first server turns the port on, with Engine
// Routing on, and this is the one place its password is shown. Nothing is
// printed for a DBTrail that says nothing about the port (an older one): the
// lines after it are then the ones it always printed. saved is what saving
// the password for port connect came to (#3440): when it was saved, the port
// connect line comes first and the mysql line is for other machines.
func printNewServerPort(out io.Writer, p *ctlNewServerPort, name string, noForwardYet bool, saved portSaved) {
	if p == nil || p.Enabled == nil {
		return
	}
	user := mysqlLineUser(name)
	switch {
	case p.TurnedOn:
		// Engine Routing is on unless it was turned off before the port was
		// ever on, which is kept.
		routing := "on"
		if !p.RoutingOn {
			routing = "off, as it was saved"
		}
		if inKubernetes() {
			fmt.Fprintf(out, "\nThe MySQL port is on now, with Engine Routing %s. %s\n", routing, k8sMySQLBlock(user, "the server's name"))
		} else if saved.ok {
			fmt.Fprintf(out, "\nThe MySQL port is on now, with Engine Routing %s. From this machine, with no password to type:\n\n  %s\n\nFrom another machine, the user is the server's name:\n\n  mysql -h %s -u %s -p\n\n", routing, portConnectLine(user), p.where(), user)
		} else {
			fmt.Fprintf(out, "\nThe MySQL port is on now, with Engine Routing %s. The user is the server's name:\n\n  mysql -h %s -u %s -p\n\n", routing, p.where(), user)
		}
		if p.Password != "" && saved.ok {
			fmt.Fprintf(out, "Password: %s\nIt is shown only now. port connect reads it by itself.%s\n", p.Password, saved.copyNote())
		} else if p.Password != "" {
			fmt.Fprintf(out, "Password (shown only now, keep it): %s\n", p.Password)
		} else if p.HasPassword && saved.ok {
			// Made before the server was added, and kept: not shown, and
			// port connect has it all the same.
			fmt.Fprintf(out, "Its password is the one made before this server was added. port connect reads it by itself.%s\n", saved.copyNote())
		} else if p.HasPassword {
			// A password was made before the server was added, and it was
			// kept: there is none to show, and none is missing.
			fmt.Fprintln(out, portPasswordKeptLine)
		} else {
			// Turned on by this request and no password in the answer: the
			// person must not be left thinking one was shown.
			fmt.Fprintln(out, "No password came with the answer. Make one:  bintrail-console port new-password")
		}
		if saved.err != nil {
			fmt.Fprintf(out, "It could not be read back for port connect: %v\n", saved.err)
		}
		fmt.Fprintf(out, "Statements for %q are answered once its first copy is ready.\n", name)
		if noForwardYet {
			fmt.Fprintf(out, "Until it has a forwarding user, the copy answers them alone:\n  bintrail-console server forward-user %s -u <user> -p\n", user)
		}
	case *p.Enabled:
		routing := "off"
		if p.RoutingOn {
			routing = "on"
		}
		if inKubernetes() {
			fmt.Fprintf(out, "\nThe MySQL port is on, with Engine Routing %s, and takes the password it already has. %s", routing, k8sMySQLBlock(user, "the server's name"))
		} else if saved.ok {
			fmt.Fprintf(out, "\nThe MySQL port is on, with Engine Routing %s. From this machine, with no password to type:\n\n  %s\n\nFrom another machine, the user is the server's name and the password is the one the port already has:\n\n  mysql -h %s -u %s -p\n", routing, portConnectLine(user), p.where(), user)
		} else {
			fmt.Fprintf(out, "\nThe MySQL port is on, with Engine Routing %s, and takes the password it already has:\n\n  mysql -h %s -u %s -p\n", routing, p.where(), user)
			if saved.err != nil {
				fmt.Fprintf(out, "Its password could not be read back for port connect: %v\n", saved.err)
			}
		}
	case p.NotTurnedOn != "":
		fmt.Fprintf(out, "\nThe MySQL port was not turned on: %s.\n", strings.TrimRight(p.NotTurnedOn, "."))
	default:
		fmt.Fprintln(out, "\nThe MySQL port is off, as it was saved. Turn it on:  bintrail-console port on")
	}
	if p.Error != "" && *p.Enabled {
		fmt.Fprintf(out, "It is not answering: %s\n", p.Error)
	}
	// What the daemon knows stops the port from answering (an older compose
	// file with no router): said, never left out after "it is on now".
	if p.Notice != "" && *p.Enabled {
		fmt.Fprintf(out, "%s\n", p.Notice)
	}
	fmt.Fprintln(out)
}

// printNewServerPortPG is printNewServerPort for a PostgreSQL (#2773). The
// port for SQL clients is one setting with one password; what a PostgreSQL
// client connects to is the PostgreSQL router, which listens on 5433 unless
// its own setting says otherwise, and this command cannot see that setting:
// the line says so. The database a client names is the server's name. No
// Engine Routing. noForwardYet: no forwarding user was named and none is
// about to be asked for (#3020), so until one is set the port does not serve it.
// saved says whether the password reads back here: port connect then comes
// first and the psql line is for other machines, as in printNewServerPort.
func printNewServerPortPG(out io.Writer, p *ctlNewServerPort, name string, noForwardYet bool, saved portSaved) {
	if p == nil || p.Enabled == nil {
		return
	}
	host := p.Host
	if host == "" {
		host = "127.0.0.1"
	}
	line := fmt.Sprintf("  psql \"host=%s port=5433 dbname=%s user=%s sslmode=require\"", host, mysqlLineUser(name), pgPortUser)
	const where = "PostgreSQL clients connect to the PostgreSQL port (5433, unless the PostgreSQL router was given another), with the server's name as the database and any user, except that " + pgPortUserExcept + ":"
	here := ""
	if saved.ok {
		here = fmt.Sprintf("From this machine, with no password to type:\n\n  %s\n\nFrom another machine: ", portConnectLine(mysqlLineUser(name)))
	}
	if inKubernetes() {
		// Neither line works in a pod (#3556): a client pod does.
		here = ""
		line = "  " + k8sPGLine(mysqlLineUser(name)) + "\n\n" + k8sPasswordNote
	}
	switch {
	case p.TurnedOn:
		fmt.Fprintf(out, "\nThe port for SQL clients is on now. %s%s\n\n%s\n\n", here, where, line)
		if p.Password != "" && saved.ok {
			fmt.Fprintf(out, "Password: %s\nIt is shown only now. port connect reads it by itself.\n", p.Password)
		} else if p.Password != "" {
			fmt.Fprintf(out, "Password (shown only now, keep it): %s\n", p.Password)
		} else if p.HasPassword && saved.ok {
			fmt.Fprintln(out, "Its password is the one made before this server was added. port connect reads it by itself.")
		} else if p.HasPassword {
			fmt.Fprintln(out, portPasswordKeptLine)
		} else {
			fmt.Fprintln(out, "No password came with the answer. Make one:  bintrail-console port new-password")
		}
		fmt.Fprintf(out, "Statements for %q are answered once its first copy is ready.\n", name)
		if noForwardYet {
			fmt.Fprintln(out, pgNoForwardYetLine(name))
		}
		if saved.err != nil {
			fmt.Fprintf(out, "The password could not be read back for port connect: %v\n", saved.err)
		}
	case *p.Enabled:
		fmt.Fprintf(out, "\nThe port for SQL clients is on, and takes the password it already has. %s%s\n\n%s\n", here, where, line)
		if saved.err != nil {
			fmt.Fprintf(out, "\nThe password could not be read back for port connect: %v\n", saved.err)
		}
		// A second PostgreSQL server: the port was on already, and this
		// server is not served yet.
		if noForwardYet {
			fmt.Fprintf(out, "\n%s\n", pgNoForwardYetLine(name))
		}
	case p.NotTurnedOn != "":
		fmt.Fprintf(out, "\nThe port for SQL clients was not turned on: %s.\n", strings.TrimRight(p.NotTurnedOn, "."))
	default:
		fmt.Fprintln(out, "\nThe port for SQL clients is off, as it was saved. Turn it on:  bintrail-console port on")
	}
	fmt.Fprintln(out)
}

// printChecks prints the report: a line per check and, under one that failed
// or warned, why and what fixes it. A warning about something DBTrail works
// fine without is kept to its one line unless verbose, as the web interface
// folds it under "Optional improvements". It returns how many failed.
func printChecks(out io.Writer, r *console.DoctorReport, verbose bool) int {
	if r == nil {
		return 0
	}
	label := map[string]string{"pass": "ok  ", "fail": "FAIL", "warn": "warn", "skip": "skip"}
	folded := 0
	for _, ck := range r.Checks {
		l, ok := label[ck.Status]
		if !ok {
			l = ck.Status
		}
		if ck.Status == "warn" && ck.Optional {
			l = "tip "
		}
		fmt.Fprintf(out, "  %s  %s\n", l, ck.Name)
		if ck.Status == "pass" || ck.Status == "skip" {
			continue
		}
		if ck.Optional && ck.Status == "warn" && !verbose {
			folded++
			continue
		}
		printFinding(out, ck)
	}
	if folded > 0 {
		fmt.Fprintf(out, "  (tip = optional, DBTrail works without it. -v prints how to turn each on.)\n")
	}
	printFixBlock(out, r)
	return r.Failed
}

// printFinding prints why a check failed or warned, and what fixes it.
func printFinding(out io.Writer, ck console.DoctorCheck) {
	for _, text := range []string{ck.Detail, ck.Remediation} {
		for line := range strings.SplitSeq(strings.TrimRight(text, " \t\r\n"), "\n") {
			if strings.TrimSpace(line) != "" {
				fmt.Fprintf(out, "        %s\n", strings.TrimRight(line, " \t\r"))
			}
		}
	}
	for _, st := range ck.Statements {
		fmt.Fprintf(out, "        %s\n", st)
	}
}

func printFixBlock(out io.Writer, r *console.DoctorReport) {
	for _, n := range r.FixNotes {
		fmt.Fprintf(out, "  note  %s\n", n)
	}
	if r.FixBlock != "" {
		// Not indented: it is pasted as it is printed.
		fmt.Fprintf(out, "\n%s\n\n%s", pgFixIntro, r.FixBlock)
	}
}

// printFix is printChecks for a report with a fix block: what is missing, a
// line each, the notes and the block. What the block is not known to do is
// printed whole, as printChecks does; checks that passed and optional warnings
// are not printed, and those that were skipped are counted. Names of the
// source right above something to paste are printed without what a terminal
// would act on.
func printFix(out io.Writer, r *console.DoctorReport) int {
	fmt.Fprint(out, "\nYour PostgreSQL needs a few changes before DBTrail can record it:\n\n")
	var rest bytes.Buffer
	skipped := 0
	for _, ck := range r.Checks {
		// The slot is not there before the first start, whatever is pasted.
		if ck.Status == "skip" && ck.Name != "Replication slot health" {
			skipped++
		}
		if ck.Status == "pass" || ck.Status == "skip" || ck.Status == "warn" && ck.Optional {
			continue
		}
		line, left := inFixBlock(ck, r.FixBlock)
		if left == "" {
			fmt.Fprintf(out, "  - %s\n", strings.ReplaceAll(pgstreamrun.Printable(line), "\n", " "))
			continue
		}
		if ck.Status == "fail" {
			fmt.Fprintf(&rest, "  FAIL  %s. %s:\n", ck.Name, left)
		} else {
			fmt.Fprintf(&rest, "  %s  %s\n", ck.Status, ck.Name)
		}
		ck.Detail, ck.Remediation = pgstreamrun.Printable(ck.Detail), pgstreamrun.Printable(ck.Remediation)
		printFinding(&rest, ck)
	}
	_, _ = rest.WriteTo(out)
	if skipped > 0 {
		they := "they run"
		if skipped == 1 {
			they = "it runs"
		}
		fmt.Fprintf(out, "\n  %s could not run yet; %s the next time.\n", plural(skipped, "check"), they)
	}
	fmt.Fprintln(out)
	printFixBlock(out, r)
	return r.Failed
}

// inFixBlock says what the check found in one line, and what the block leaves
// of it, empty when it does everything the check asks for. Any doubt is said:
// wal_level and the publication by the line of the block that does them (no
// name starts a line of it, nor ends its first), any other check by the
// statements it gives.
func inFixBlock(ck console.DoctorCheck, block string) (line, left string) {
	const none, some, maybe = "The block does not fix this", "The block does not fix all of this", "The block may not fix all of this"
	first, _, _ := strings.Cut(block, "\n")
	switch {
	case ck.Name == "wal_level = logical" && strings.HasSuffix(first, `-c "ALTER SYSTEM SET wal_level = 'logical'"`):
		return "wal_level is not logical", ""
	case ck.Name == "Publication coverage" && strings.Contains(block, "\nCREATE PUBLICATION "):
		return "the publication does not exist", ""
	}
	var statements []string
	statements = append(statements, ck.Statements...)
	for line := range strings.SplitSeq(ck.Remediation, "\n") {
		if st, ok := strings.CutPrefix(line, "  "); ok {
			statements = append(statements, st)
		}
	}
	lines := strings.Split(block, "\n")
	found := 0
	for _, st := range statements {
		if slices.Contains(lines, st) {
			found++
		}
	}
	switch {
	case found == 0:
		return "", none
	// On PostgreSQL 18 a column the statements alone do not deal with.
	case found < len(statements), strings.Contains(ck.Remediation, "\nOn PostgreSQL 18, "):
		return "", some
	case strings.Contains(ck.Remediation, "\nThe same statement applies to the other "): // a list cut short
		return "", maybe
	}
	return ck.Detail, ""
}

// pgFixIntro comes before the fix block of a PostgreSQL source.
const pgFixIntro = "DBTrail made this block from what it read in this database, and ran none of it.\n" +
	"Paste it in bash or zsh, where PGHOST, PGPORT, PGUSER and PGPASSWORD reach this PostgreSQL as a superuser, or as the owner of\n" +
	"the schemas and tables with CREATE on the database (on RDS and Aurora the master user is no superuser; ALTER SYSTEM takes one).\n" +
	"Paste it now; if the schema or the publications changed, run the command again instead.\n" +
	"It waits 3 seconds at most for each lock: if it stops on a lock, paste it again."

// pgFixEnd comes after it, unless verbose.
const pgFixEnd = "Nothing was saved yet. Read the notes above the block, paste it, do what they leave to you,\n" +
	"fix what the list above says the block does not, and run the same command again.\n" +
	"With -v it prints every check."

func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return strconv.Itoa(n) + " " + word + "s"
}

// listServers reads the list. An answer with no list in it is an error: a
// 200 from something that is not DBTrail must not read as "no servers".
func listServers(ctx context.Context, c *ctlClient) ([]ctlServer, error) {
	servers, _, err := listServersFamily(ctx, c)
	return servers, err
}

// listServersFamily is listServers with the family the daemon says this
// installation serves ("postgres", "mysql", or "" when it does not say or
// holds both). With no server yet that is the family the installation was
// made for (console.FamilySettingEnv, #3870), which nothing in the list
// itself can tell.
func listServersFamily(ctx context.Context, c *ctlClient) ([]ctlServer, string, error) {
	var res struct {
		Servers *[]ctlServer `json:"servers"`
		Family  string       `json:"family"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/servers", nil, &res); err != nil {
		return nil, "", err
	}
	if res.Servers == nil {
		return nil, "", fmt.Errorf("%s answered, and not with a list of servers. Is that address DBTrail's?", c.base)
	}
	return *res.Servers, res.Family, nil
}

// emptyServerListHint is what `server list` prints with no servers.
const emptyServerListHint = "No servers yet. Add one:  bintrail-console server add -h <host> -u dbtrail -p\n" +
	"For PostgreSQL:  bintrail-console server add --flavor postgres -h <host> -u dbtrail -p -d <dbname> --publication bintrail_pub --name <dbname>\n"

func runServerList(ctx context.Context, c *ctlClient, format string, out io.Writer) error {
	servers, err := listServers(ctx, c)
	if err != nil {
		return err
	}
	if format == "json" {
		if servers == nil {
			servers = []ctlServer{}
		}
		return printJSONTo(out, servers)
	}
	if len(servers) == 0 {
		// Nothing on this machine says whether it was installed for MySQL
		// or for PostgreSQL servers, so both lines are given. The second is
		// the one the installers print for PostgreSQL. One write: the name
		// of the program is rewritten in both (progWriter).
		fmt.Fprint(out, emptyServerListHint)
		return nil
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tADDRESS\tUSER\tRECORDING\tFORWARDS AS\tMODE")
	for _, s := range servers {
		user := s.SourceUser
		if user == "" {
			user = "-"
		}
		fwd := s.RouteUser
		switch {
		case (!s.HasRoute || fwd == "") && s.ForwardWithCaptureAccount && s.Flavor == console.FlavorPostgres && !s.RouteUnreadable && s.CaptureAccountRefused == "":
			fwd = "the user above (copy tables only)"
		case !s.HasRoute || fwd == "":
			fwd = "-"
		case s.RouteIsCapture:
			fwd += " (refused: it is the user above)"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", s.Name, s.address(), user, s.recording(), fwd, s.mode())
	}
	return tw.Flush()
}

// findServer picks the server a person named: by its exact name or id, or,
// when exactly one differs only in letter case, that one.
func findServer(servers []ctlServer, name string) (ctlServer, error) {
	var loose []ctlServer
	for _, s := range servers {
		if s.Name == name || s.ID == name {
			return s, nil
		}
		if strings.EqualFold(s.Name, name) {
			loose = append(loose, s)
		}
	}
	switch len(loose) {
	case 1:
		return loose[0], nil
	case 0:
		names := make([]string, 0, len(servers))
		for _, s := range servers {
			names = append(names, s.Name)
		}
		if len(names) == 0 {
			return ctlServer{}, fmt.Errorf("there is no server %q: the list is empty", name)
		}
		return ctlServer{}, fmt.Errorf("there is no server %q. The list has: %s", name, strings.Join(names, ", "))
	default:
		return ctlServer{}, fmt.Errorf("%q matches %d servers that differ only in capital letters: type the name exactly", name, len(loose))
	}
}

func runServerRemove(ctx context.Context, c *ctlClient, name string, yes bool, ask asker, out io.Writer) error {
	servers, err := listServers(ctx, c)
	if err != nil {
		return err
	}
	s, err := findServer(servers, name)
	if err != nil {
		return err
	}
	if !yes {
		if !ask.Interactive() {
			return errors.New("this is not a terminal, so it cannot ask for confirmation: add --yes")
		}
		answer, err := ask.Line(fmt.Sprintf("Stop recording %q (%s) and take it off the list? What was already recorded is kept. [y/N]", s.Name, s.address()), "")
		if err != nil {
			return err
		}
		if a := strings.ToLower(answer); a != "y" && a != "yes" {
			fmt.Fprintln(out, "Nothing was changed.")
			return nil
		}
	}
	stopped := false
	if s.HasSource {
		err := c.do(ctx, http.MethodPost, "/api/servers/"+s.ID+"/monitor/stop", nil, nil)
		var apiErr *ctlAPIError
		switch {
		case err == nil:
			stopped = true
		case errors.As(err, &apiErr) && apiErr.Status == http.StatusForbidden:
			// A DBTrail that records nothing (`serve`) has nothing to stop.
		default:
			// The stop saves "do not record this" before it stops the
			// stream, so a failure here may already have changed that.
			return fmt.Errorf("%q was not removed: its recording could not be stopped: %w\nIt may now be marked as stopped: see `bintrail-console server list`", s.Name, err)
		}
	}
	if err := c.do(ctx, http.MethodDelete, "/api/servers/"+s.ID, nil, nil); err != nil {
		if stopped {
			return fmt.Errorf("recording of %q was stopped, and the server is still on the list: %w", s.Name, err)
		}
		return err
	}
	fmt.Fprintf(out, "Removed %q.\n", s.Name)
	return nil
}
