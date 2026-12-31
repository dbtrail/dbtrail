package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/console"
)

// `snapshot` and `port`: the two steps after `server add`, so that going
// from an installed DBTrail to a query answered on port 3309 never needs the
// web interface. Like `server`, they ask the running daemon (ctl.go).

var snapshotCmd = &cobra.Command{
	Use:   "snapshot",
	Short: "Take the copy of a database's tables, and keep it current, from the terminal",
	Long: `Take the copy of a database's tables, and keep it current.

  bintrail-console snapshot run shop                 read every table once
  bintrail-console snapshot status shop              the last read, and the updates
  bintrail-console snapshot schedule shop --every 1h change how often it is updated

The first copy reads every table of the database, with a short lock so they
are all read at one moment: pick a quiet time. Keeping it current reads
nothing from the database again: it uses the changes DBTrail recorded. A new
server usually starts an update every 5m once its first copy is ready;
"snapshot status" says whether this one is updated, how often, and when it
last ran.`,
}

var portCmd = &cobra.Command{
	Use:   "port",
	Short: "Turn on DBTrail's port for SQL clients and get its password, from the terminal",
	Long: `Turn DBTrail's port for SQL clients on and off, and get its password.

  bintrail-console port on            turn it on; prints the password, once
  bintrail-console port connect shop  open your database's SQL client, logged in
  bintrail-console port status
  bintrail-console port new-password  replace the password
  bintrail-console port mode shop fast  answer shop from its last snapshot alone
  bintrail-console port off

"port connect" runs on DBTrail's machine and reads the password by itself.
From another machine, connect with one of these and the port's password.

With a PostgreSQL server the port is 5433 and the database is the server's
name. The user can be anything, except that a server's application login
opens that server alone, and the monitor login opens none:

  psql "host=127.0.0.1 port=5433 dbname=shop user=` + pgPortUser + ` sslmode=require"

What the copy is not known to answer as
PostgreSQL does goes to your PostgreSQL, read-only, as the server's forwarding
user, or as the user DBTrail connects with when the server allows it
(bintrail-console server forward-user); a server with neither is not served.

With the mysql client the port is 3309 and the user is the server's name:

  mysql -h 127.0.0.1 -P 3309 -u shop -p

These are for that port alone:

  bintrail-console port routing on    send what the copy cannot answer to the source
  bintrail-console port max-behind shop 5m  past 5 minutes behind, the source answers shop
  bintrail-console port cert          print its TLS certificate, for clients to check it`,
}

var (
	snapNoWait bool
	snapEvery  string
	snapOff    bool
	// snapFullReads / snapFullReadsAnyTime: the window for full reads
	// DBTrail starts on its own (#3441), and its removal.
	snapFullReads        string
	snapFullReadsAnyTime bool
	portFormat           string

	// snapshotPoll is how often `snapshot run` asks how the read is going.
	snapshotPoll = 2 * time.Second
	// snapshotNoteEvery is how often `snapshot run` prints how it is going.
	snapshotNoteEvery = time.Minute
)

func init() {
	run := &cobra.Command{
		Use:   "run <server>",
		Short: "Read every table of a database now, and wait until it is done",
		Long: `Reads every table of the database once and waits until the copy is ready,
or says why it failed. Ctrl-C stops the waiting, not the read: DBTrail goes
on, and "snapshot status" says how it ended. --no-wait starts it and returns.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			return runSnapshotRun(cmd.Context(), c, args[0], !snapNoWait, cmdOut())
		},
	}
	run.Flags().BoolVar(&snapNoWait, "no-wait", false, "Start the read and return without waiting for it")

	status := &cobra.Command{
		Use:   "status <server>",
		Short: "Say how the last read of a database ended, and how its copy is kept current",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			return runSnapshotStatus(cmd.Context(), c, args[0], cmdOut())
		},
	}

	schedule := &cobra.Command{
		Use:   "schedule <server>",
		Short: "Keep the copy current: update it every so often",
		Long: `Updates the copy every --every (30m, 1h, 6h, 1d...) from the changes DBTrail
recorded, without reading the database again. --off stops the updates.

DBTrail sometimes reads every table again on its own: when an update would
cost clearly more than a full read, when an update fails, when tables were
created since the last copy. --full-reads-between keeps those reads to a
stretch of the day, in UTC; outside it the copy is updated from the recorded
changes, or the run is skipped, and the full read waits for the first run
inside the window. A window may cross midnight (22:00-03:00); 00:00-24:00 is
the whole day. --full-reads-any-time removes it. A full read you ask for
(snapshot run, Read database now) starts when you ask.

  bintrail-console snapshot schedule shop --full-reads-between 02:00-05:00
  bintrail-console snapshot schedule shop --full-reads-any-time`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ch, err := scheduleChangeFromFlags(snapEvery, snapOff, snapFullReads, cmd.Flags().Changed("full-reads-between"), snapFullReadsAnyTime)
			if err != nil {
				return err
			}
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			return runSnapshotScheduleChange(cmd.Context(), c, args[0], ch, cmdOut())
		},
	}
	schedule.Flags().StringVar(&snapEvery, "every", "", "How often to update the copy: 30m, 1h, 6h, 1d...")
	schedule.Flags().BoolVar(&snapOff, "off", false, "Stop updating the copy")
	schedule.Flags().StringVar(&snapFullReads, "full-reads-between", "", "Let DBTrail start a full read on its own only between these UTC times, e.g. 02:00-05:00")
	schedule.Flags().BoolVar(&snapFullReadsAnyTime, "full-reads-any-time", false, "Remove the window: DBTrail may start a full read on its own at any hour")

	addCtlFlags(snapshotCmd, &srvURL, &srvAccessFile)
	snapshotCmd.AddCommand(run, status, schedule, newEraseDeletedRowsCmd())
	rootCmd.AddCommand(snapshotCmd)

	portVerb := func(use, short string, run func(context.Context, *ctlClient, io.Writer) error) *cobra.Command {
		return &cobra.Command{
			Use: use, Short: short, Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, args []string) error {
				c, err := resolveCtl(srvURL, srvAccessFile)
				if err != nil {
					return err
				}
				return run(cmd.Context(), c, cmdOut())
			},
		}
	}
	routing := &cobra.Command{
		Use:       "routing on|off",
		Short:     "On port 3309, send the statements the copy cannot answer to the source (Engine Routing)",
		Args:      cobra.MatchAll(cobra.ExactArgs(1), cobra.OnlyValidArgs),
		ValidArgs: []string{"on", "off"},
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			return runPortRouting(cmd.Context(), c, args[0] == "on", cmdOut())
		},
	}
	mode := &cobra.Command{
		Use:   "mode <server> [fresh|fast]",
		Short: "Say or choose how current a server's answers on the SQL port are: fresh or fast",
		Long: `Say or choose how current a server's answers on the SQL port are.

  bintrail-console port mode shop          what is saved, and what the router applies
  bintrail-console port mode shop fast     answer from the last snapshot alone
  bintrail-console port mode shop fresh    lay the newest captured changes over it

Fresh, the default, answers about as far behind the source as capture,
usually seconds, and keeps those changes in the router's memory. Fast answers
as of the copy's last update, and leaves that memory to the statements.

BINTRAIL_SQL_TAILS (SQL_FRESH in the compose .env), when it says on or off,
decides for every server: a choice saved here then applies once it is removed.

A PostgreSQL server's choice is the PostgreSQL port's (5433): the same two
modes, read by the PostgreSQL router within a few seconds. For one, this
command says what is saved, not what that router applies.`,
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) < 1 || len(args) > 2 {
				return errors.New("name one server, and fresh or fast to choose: port mode <server> [fresh|fast]")
			}
			if len(args) == 2 && args[1] != "fresh" && args[1] != "fast" {
				return fmt.Errorf("the mode is fresh or fast, not %q", args[1])
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			want := ""
			if len(args) == 2 {
				want = args[1]
			}
			return runPortMode(cmd.Context(), c, args[0], want, portModeWait, cmdOut())
		},
	}
	addCtlFlags(portCmd, &srvURL, &srvAccessFile)
	portCmd.AddCommand(mode, newPortMaxBehindCmd(),
		portVerb("on", "Turn the port for SQL clients on. Prints its password when one is made", func(ctx context.Context, c *ctlClient, w io.Writer) error {
			return runPortSet(ctx, c, true, w)
		}),
		portVerb("off", "Turn the port for SQL clients off", func(ctx context.Context, c *ctlClient, w io.Writer) error {
			return runPortSet(ctx, c, false, w)
		}),
		portVerb("cert", "Print the certificate of port 3309, for a client to check the port against (--ssl-mode=VERIFY_CA --ssl-ca=<file>)", runPortCert),
		portVerb("status", "Say whether the port for SQL clients is on, and where it answers", runPortStatus),
		portVerb("new-password", "Replace the port's password. The old one stops working", runPortNewPassword),
		routing,
		newPortConnectCmd(),
	)
	rootCmd.AddCommand(portCmd)
}

// serverByName finds the server a command was given, among those the daemon
// lists.
func serverByName(ctx context.Context, c *ctlClient, name string) (ctlServer, error) {
	servers, err := listServers(ctx, c)
	if err != nil {
		return ctlServer{}, err
	}
	return findServer(servers, name)
}

// The daemon's routes for a full read and for the schedule keep the names
// they had before the product said "snapshot" (#1573). Spelled once each.
const (
	snapshotRouteSuffix = "/baseline"
	scheduleRouteSuffix = "/backup-schedule"
)

func snapshotRoute(id string) string { return "/api/servers/" + id + snapshotRouteSuffix }

// ctlBaseline is the daemon's console.BaselineStatus, as these commands read
// it.
type ctlBaseline struct {
	Baseline console.BaselineStatus `json:"baseline"`
}

// errSnapshotFailed ends `snapshot run` with a non-zero exit when the read
// ended without a copy.
var errSnapshotFailed = errors.New("the copy was not taken")

func runSnapshotRun(ctx context.Context, c *ctlClient, name string, wait bool, out io.Writer) error {
	s, err := serverByName(ctx, c, name)
	if err != nil {
		return err
	}
	var st ctlBaseline
	if err := c.do(ctx, http.MethodPost, snapshotRoute(s.ID), nil, &st); err != nil {
		return err
	}
	if !wait {
		fmt.Fprintf(out, "Reading every table of %q. See how it ends:  bintrail-console snapshot status %s\n", s.Name, s.Name)
		return nil
	}
	fmt.Fprintf(out, "Reading every table of %q ... (Ctrl-C stops the waiting, not the read)\n", s.Name)
	started := time.Now()
	lastNote := started
	for {
		// An answer with no state is not "done": it is not an answer.
		switch st.Baseline.State {
		case "running":
		case "succeeded":
			// The copy is ready whatever this read says: a failed read of
			// the schedule is a line of the output, never the exit.
			sched, serr := scheduleAfterRead(ctx, c, s.ID)
			fmt.Fprintln(out, snapshotDoneText(s, st.Baseline, sched, serr))
			return nil
		case "failed":
			return snapshotFailure(st.Baseline)
		default:
			return fmt.Errorf("DBTrail answered the state %q for the read, which says neither that it runs nor how it ended. See `bintrail-console snapshot status %s`", st.Baseline.State, s.Name)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("stopped waiting. The read goes on: see `bintrail-console snapshot status %s`", s.Name)
		case <-time.After(snapshotPoll):
		}
		if time.Since(lastNote) >= snapshotNoteEvery {
			lastNote = time.Now()
			// The daemon's progress line (#3442), the one `snapshot status`
			// and the Snapshots page show too, or the time waited.
			fmt.Fprintln(out, "  "+stillReadingLine(st.Baseline, time.Since(started)))
		}
		st = ctlBaseline{}
		if err := c.do(ctx, http.MethodGet, snapshotRoute(s.ID), nil, &st); err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("stopped waiting. The read goes on: see `bintrail-console snapshot status %s`", s.Name)
			}
			return fmt.Errorf("the read was started, and asking how it goes failed: %w\nSee `bintrail-console snapshot status %s`", err, s.Name)
		}
	}
}

// snapshotDoneText is what `snapshot run` prints once the copy is ready. The
// lines after the first say how old the port's answers are and how the copy
// is kept current, from the server's mode and the schedule it has now
// (scheduleDoneLine): a new server already updates every 5 minutes, and the
// line that used to advise `--every 1h` to everyone made its copy staler for
// anyone who followed it.
func snapshotDoneText(s ctlServer, b console.BaselineStatus, sched ctlScheduleState, schedErr error) string {
	name, flavor := s.Name, s.Flavor
	text := fmt.Sprintf("The copy of %q is ready: %s.", name, plural(b.Tables, "table"))
	if n := len(b.LeftOutTables) + b.LeftOutTablesOmitted; n > 0 {
		text += fmt.Sprintf(" %s left out: the web interface names each and says why"+console.OnPage(console.PageSnapshots)+".", plural(n, "table"))
	}
	port := "The MySQL port:"
	if flavor == console.FlavorPostgres {
		port = "The PostgreSQL port:"
	}
	return text + "\n" + scheduleDoneLine(s, sched, schedErr) + fmt.Sprintf("\n%s  %sbintrail-console port status", port, sudoPrefix())
}

// snapshotFailure says why a read failed. A read can fail AFTER leaving a
// complete copy on this machine (only its upload failed): that is not "no
// copy", and saying so would send someone to read the whole database again.
func snapshotFailure(b console.BaselineStatus) error {
	why := b.LastError
	if why == "" {
		why = "DBTrail gave no reason; its log has it"
	}
	if b.Published {
		return fmt.Errorf("the copy is ready on this machine, and sending it to its S3 location failed: %s", why)
	}
	return fmt.Errorf("%w: %s", errSnapshotFailed, why)
}

func runSnapshotStatus(ctx context.Context, c *ctlClient, name string, out io.Writer) error {
	s, err := serverByName(ctx, c, name)
	if err != nil {
		return err
	}
	var st ctlBaseline
	if err := c.do(ctx, http.MethodGet, snapshotRoute(s.ID), nil, &st); err != nil {
		return err
	}
	b := st.Baseline
	switch b.State {
	case "running":
		fmt.Fprintf(out, "%s: a read is running%s%s.\n", s.Name, sinceText(" since ", b.Since), readProgressTail(b))
	case "succeeded":
		fmt.Fprintf(out, "%s: the last read ended well%s: %s.\n", s.Name, sinceText(" at ", b.FinishedAt), plural(b.Tables, "table"))
	case "failed":
		fmt.Fprintf(out, "%s: the last read failed%s.\n  %v\n", s.Name, sinceText(" at ", b.FinishedAt), snapshotFailure(b))
	case "idle", "":
		fmt.Fprintf(out, "%s: no read has run since DBTrail started. Take one:  bintrail-console snapshot run %s\n", s.Name, s.Name)
	default:
		fmt.Fprintf(out, "%s: %s\n", s.Name, b.State)
	}
	// Then whether the copy is kept current: the schedule, its last run and
	// its next. An older DBTrail does not say: then nothing is added.
	sched, err := readSchedule(ctx, c, s.ID)
	switch {
	case errors.Is(err, errScheduleNotServed):
		return nil
	case isForbidden(err):
		// Refused, not broken: under an access-control profile DBTrail does
		// not show the schedule (its run errors are not redacted). The read
		// line above still answers, as it did before the schedule was shown.
		fmt.Fprintf(out, "Updates: not shown here: %s\n", sentence(err.Error()))
		return nil
	case err != nil:
		return fmt.Errorf("reading how the copy of %q is kept current: %w", s.Name, err)
	}
	fmt.Fprint(out, scheduleStatusText(s.Name, sched, ctlNow()))
	return nil
}

func sinceText(prefix, at string) string {
	if at == "" {
		return ""
	}
	return prefix + at
}

// scheduleChange is what `snapshot schedule` was asked to change.
type scheduleChange struct {
	// Every: the new interval; "" keeps the saved one.
	Every string
	// Off: remove the schedule.
	Off bool
	// FullReads: the window for full reads DBTrail starts on its own
	// (#3441); nil leaves it as saved, "" removes it.
	FullReads *string
}

// scheduleChangeFromFlags checks the flags together. fullReadsSet: the
// --full-reads-between flag was given, even empty, which is refused: a
// window is removed with --full-reads-any-time, not with an empty value a
// script may have left empty by mistake.
func scheduleChangeFromFlags(every string, off bool, fullReads string, fullReadsSet, anyTime bool) (scheduleChange, error) {
	ch := scheduleChange{Every: strings.TrimSpace(every), Off: off}
	switch {
	case fullReadsSet && anyTime:
		return ch, errors.New("--full-reads-between sets a window and --full-reads-any-time removes it; give one of them")
	case fullReadsSet && strings.TrimSpace(fullReads) == "":
		return ch, errors.New("--full-reads-between needs a window such as 02:00-05:00 (UTC); to remove the window, use --full-reads-any-time")
	case fullReadsSet:
		w := strings.TrimSpace(fullReads)
		ch.FullReads = &w
	case anyTime:
		none := ""
		ch.FullReads = &none
	}
	switch {
	case off && (ch.Every != "" || ch.FullReads != nil):
		return ch, errors.New("--off stops the updates and removes the whole schedule; it does not go with other flags")
	case !off && ch.Every == "" && ch.FullReads == nil:
		return ch, errors.New("say how often with --every (for example --every 1h), --off to stop the updates, or --full-reads-between to set when DBTrail may read every table again on its own")
	}
	return ch, nil
}

// runSnapshotSchedule is runSnapshotScheduleChange for an interval alone:
// every "" removes the schedule.
func runSnapshotSchedule(ctx context.Context, c *ctlClient, name, every string, out io.Writer) error {
	return runSnapshotScheduleChange(ctx, c, name, scheduleChange{Every: strings.TrimSpace(every), Off: strings.TrimSpace(every) == ""}, out)
}

func runSnapshotScheduleChange(ctx context.Context, c *ctlClient, name string, ch scheduleChange, out io.Writer) error {
	s, err := serverByName(ctx, c, name)
	if err != nil {
		return err
	}
	path := "/api/servers/" + s.ID + scheduleRouteSuffix
	if ch.Off {
		if err := c.do(ctx, http.MethodDelete, path, nil, nil); err != nil {
			return err
		}
		fmt.Fprintf(out, "The copy of %q is no longer updated by itself.\n", s.Name)
		return nil
	}
	body := map[string]string{}
	if ch.Every != "" {
		body["every"] = ch.Every
	} else {
		// The window alone: the interval and its time stay as saved, so they
		// are read first and sent back unchanged (a save without them would
		// be refused, and one without the time would move it to 00:00).
		st, err := readSchedule(ctx, c, s.ID)
		switch {
		case errors.Is(err, errScheduleNotServed):
			return errors.New("this DBTrail is older than the window for full reads; update it, then set the window")
		case err != nil:
			return fmt.Errorf("reading the schedule of %q: %w", s.Name, err)
		case st.Schedule == nil && *ch.FullReads == "":
			return fmt.Errorf("the copy of %q is not updated by itself, so it has no window to remove", s.Name)
		case st.Schedule == nil:
			return fmt.Errorf("the copy of %q is not updated by itself, so DBTrail starts no full read on its own for it. Set the updates and the window together:  bintrail-console snapshot schedule %s --every %s --full-reads-between %s",
				s.Name, s.Name, console.DefaultBackupEvery, *ch.FullReads)
		}
		body["every"], body["at"] = st.Schedule.Every, st.Schedule.At
	}
	if ch.FullReads != nil {
		body["full_reads_between"] = *ch.FullReads
	}
	// The answer carries the schedule as saved. A new schedule on a server
	// with an S3 destination sends there once a day unless told otherwise
	// (#2658), and this command does not name the interval, so it says what
	// the daemon chose. An older daemon answers without it: nothing is said.
	var saved struct {
		Schedule struct {
			UploadEvery      string `json:"upload_every"`
			FullReadsBetween string `json:"full_reads_between"`
		} `json:"schedule"`
	}
	if err := c.do(ctx, http.MethodPut, path, body, &saved); err != nil {
		return err
	}
	if ch.Every != "" {
		fmt.Fprintf(out, "The copy of %q is updated every %s.\n", s.Name, everyWords(ch.Every))
	}
	if ch.FullReads != nil {
		switch got := strings.TrimSpace(saved.Schedule.FullReadsBetween); {
		case *ch.FullReads != "" && got == "":
			// A DBTrail older than the window drops the field it does not
			// know and answers 200: saying "saved" would be false.
			return errors.New("DBTrail answered without the window, so it did not keep it: it is older than this command. Update it, then set the window again")
		case got != "":
			fmt.Fprintf(out, "DBTrail starts a full read on its own only %s. Outside that, the copy is updated from the recorded changes, or the run is skipped, and the full read waits for the first run inside it. A full read you ask for (snapshot run, Read database now) starts when you ask.\n",
				fullReadsWords(got))
		default:
			fmt.Fprintln(out, "DBTrail may start a full read on its own at any hour.")
		}
	}
	if up := strings.TrimSpace(saved.Schedule.UploadEvery); up != "" {
		fmt.Fprintf(out, "A snapshot is sent to S3 every %s. The updates in between are not sent, and DBTrail's machine keeps only the newest of them. Change it on the %s page.\n", everyWords(up), console.PageSnapshots)
	}
	return nil
}

// ctlPort is the daemon's answer about the MySQL port, as far as these
// commands read it. Password is present only in the answer that made one.
type ctlPort struct {
	Enabled           *bool  `json:"enabled"`
	Listen            string `json:"listen"`
	Host              string `json:"host"`
	Port              string `json:"port"`
	HasPassword       bool   `json:"has_password"`
	PasswordCreatedAt string `json:"password_created_at"`
	RoutingOn         bool   `json:"routing_on"`
	Error             string `json:"error"`
	Notice            string `json:"notice"`
	Password          string `json:"password"`
	TLSFingerprint    string `json:"tls_fingerprint"`
	// SettingsFile is where the daemon keeps the port's saved setting
	// (#3440), "" from one older than port connect.
	SettingsFile string `json:"settings_file"`
}

// portAnswer asks about the port. An answer that does not say whether the
// port is on is not DBTrail's.
func portAnswer(ctx context.Context, c *ctlClient, method, path string, body any) (ctlPort, error) {
	var p ctlPort
	if err := c.do(ctx, method, path, body, &p); err != nil {
		return ctlPort{}, err
	}
	if p.Enabled == nil {
		return ctlPort{}, fmt.Errorf("%s answered, and not about the MySQL port. Is that address DBTrail's?", c.base)
	}
	if c.accessFile == "" {
		// Not let in by this machine's access file (BINTRAIL_CONSOLE_TOKEN,
		// or --url to another machine): port connect reads the setting only
		// beside that file, so it is not offered.
		p.SettingsFile = ""
	}
	return p, nil
}

func (p ctlPort) where() string {
	host, port := p.Host, p.Port
	if host == "" {
		host = "127.0.0.1"
	}
	if port == "" {
		port = "3309"
	}
	return host + " -P " + port
}

// portUser is the user name to show in the mysql line: the server's own name
// when there is exactly one to connect as, and a placeholder otherwise. It
// never fails: the line is a convenience, and the list not loading must not
// hide whether the port is on.
func portUser(ctx context.Context, c *ctlClient) string {
	servers, err := listServers(ctx, c)
	return portUserOf(servers, err)
}

// portUserOf is portUser for a list already read (err is why it was not).
func portUserOf(servers []ctlServer, err error) string {
	if err != nil {
		return "<server name>"
	}
	name := ""
	for _, s := range servers {
		if !s.HasSource {
			continue
		}
		if name != "" {
			return "<server name>"
		}
		name = s.Name
	}
	return mysqlLineUser(name)
}

// mysqlLineUser is name as the user of a printed mysql line, which people
// copy into a shell. Only a name made of letters, digits and . _ @ : - is
// printed as it is: anything else (a space, a quote, a character the shell
// expands) is left for the person to type and quote.
func mysqlLineUser(name string) string {
	if name == "" {
		return "<server name>"
	}
	for _, c := range name {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '_', c == '@', c == ':', c == '-':
		default:
			return "<server name>"
		}
	}
	return name
}

// postgresInstall reports whether the servers DBTrail answers for are
// PostgreSQL: at least one with a source, and every one of those PostgreSQL
// (an installation serves one family, #2815). A list that did not load, an
// empty one and a mixed one from before that rule are read as MySQL, whose
// lines are the ones these commands always printed.
func postgresInstall(servers []ctlServer, err error) bool {
	if err != nil {
		return false
	}
	found := false
	for _, s := range servers {
		if !s.HasSource {
			continue
		}
		if s.Flavor != console.FlavorPostgres {
			return false
		}
		found = true
	}
	return found
}

// postgresInstallFor is postgresInstall for a list read with its family
// (listServersFamily). With no server at all the family the installation was
// made for decides (#3892): a new PostgreSQL installation was told about
// "the MySQL port" until its first server was added. A list with servers is
// read as postgresInstall reads it, whatever family is given.
func postgresInstallFor(servers []ctlServer, family string, err error) bool {
	if err == nil && len(servers) == 0 {
		return family == console.FamilyPostgres
	}
	return postgresInstall(servers, err)
}

// postgresOnlyRefusal is why a setting of the MySQL port has nothing to act
// on for a PostgreSQL server.
const postgresOnlyRefusal = "its port decides statement by statement whether the copy or the source answers, when the server has a forwarding user (bintrail-console server forward-user), and no lag limit is set for it from here yet"

// pgPortModeNote is what `port mode` says of a PostgreSQL server after what
// is saved: who applies it, and what this command cannot see.
const pgPortModeNote = "The PostgreSQL port (5433) answers it in that mode once its router reads the choice, within a few seconds; BINTRAIL_SQL_TAILS=on or =off where that router starts (SQL_FRESH in the compose .env) decides for every server instead. This command does not read what that router applies."

// printPortPG is printPort for an installation of PostgreSQL servers
// (#2773): the setting and its password are the same, what answers is the
// PostgreSQL router on 5433 (unless it was given another port, which this
// command cannot see), and there is no Engine Routing to report.
func printPortPG(out io.Writer, p ctlPort, db string) {
	if !*p.Enabled {
		fmt.Fprintln(out, "The port for SQL clients is off. Turn it on:  bintrail-console port on")
		return
	}
	who := "The database is a server's name (bintrail-console server list)"
	if db != "<server name>" {
		who = "The database is the server's name"
	}
	host := p.Host
	if host == "" {
		host = "127.0.0.1"
	}
	if inKubernetes() {
		fmt.Fprintf(out, "The port for SQL clients is on. PostgreSQL clients connect to the PostgreSQL port (5433). %s, and the user can be anything, except that %s. %s\n", who, pgPortUserExcept, k8sPGBlock(db))
	} else {
		here := ""
		if p.SettingsFile != "" {
			here = fmt.Sprintf("From this machine, with no password to type:\n\n  %s\n\nFrom another machine: ", portConnectLine(db))
		}
		fmt.Fprintf(out, "The port for SQL clients is on. %sPostgreSQL clients connect to the PostgreSQL port (5433, unless the PostgreSQL router was given another). %s, and the user can be anything, except that %s:\n\n  psql \"host=%s port=5433 dbname=%s user=%s sslmode=require\"\n\n", here, who, pgPortUserExcept, host, db, pgPortUser)
	}
	fmt.Fprintln(out, "The copy answers what it is known to answer as PostgreSQL does. Every other statement, and a transaction block a client opens, goes to your PostgreSQL as the server's forwarding user, read-only, or as the user DBTrail connects with when the server allows it (bintrail-console server forward-user); a server with neither is not served, and a client that connects to it gets an error that says why.")
	fmt.Fprintln(out, "The copy's answers are fresh unless fast is chosen for the server: fresh lays the changes captured since the last snapshot over it, fast reads the last snapshot alone (bintrail-console port mode <server> [fresh|fast]).")
	if p.Notice != "" {
		fmt.Fprintf(out, "\n%s\n", p.Notice)
	}
}

func printPort(out io.Writer, p ctlPort, user string) {
	defer printPortFingerprint(out, p)
	if !*p.Enabled {
		fmt.Fprintln(out, "The MySQL port is off. Turn it on:  bintrail-console port on")
		return
	}
	whose := "a server's name (bintrail-console server list)"
	if user != "<server name>" {
		whose = "the server's name"
	}
	if inKubernetes() {
		fmt.Fprintf(out, "The MySQL port is on. %s\n", k8sMySQLBlock(user, whose))
	} else if p.SettingsFile != "" {
		// The daemon runs here (portAnswer): the client can open on this
		// machine with the saved password.
		fmt.Fprintf(out, "The MySQL port is on. From this machine, with no password to type:\n\n  %s\n\nFrom another machine, the user is %s:\n\n  mysql -h %s -u %s -p\n\n", portConnectLine(user), whose, p.where(), user)
	} else {
		fmt.Fprintf(out, "The MySQL port is on. The user is %s:\n\n  mysql -h %s -u %s -p\n\n", whose, p.where(), user)
	}
	if p.RoutingOn {
		fmt.Fprintln(out, "Engine Routing is on: what the copy cannot answer goes to MySQL.")
	} else {
		fmt.Fprintln(out, "Engine Routing is off: every statement runs on the copy. Turn it on:  bintrail-console port routing on")
	}
	// The port being saved as on is not the port answering: the daemon
	// reports what stopped it, and that must not be left out.
	if p.Error != "" {
		fmt.Fprintf(out, "\nIt is not answering: %s\n", p.Error)
	}
	if p.Notice != "" {
		fmt.Fprintf(out, "\n%s\n", p.Notice)
	}
}

func runPortSet(ctx context.Context, c *ctlClient, on bool, out io.Writer) error {
	p, err := portAnswer(ctx, c, http.MethodPut, "/api/flashback", map[string]bool{"enabled": on})
	if err != nil {
		return err
	}
	if *p.Enabled != on {
		return fmt.Errorf("DBTrail took the request and the MySQL port is still %s", map[bool]string{true: "on", false: "off"}[*p.Enabled])
	}
	servers, family, listErr := listServersFamily(ctx, c)
	pg := postgresInstallFor(servers, family, listErr)
	user := ""
	if on {
		user = portUserOf(servers, listErr)
	}
	if pg {
		printPortPG(out, p, user)
	} else {
		printPort(out, p, user)
	}
	if !on {
		return nil
	}
	switch {
	case p.Password != "":
		fmt.Fprintf(out, "\nPassword (shown only now, keep it): %s\n", p.Password)
		if pg {
			printPortSaved(out, checkPortPasswordPG(c, &p), "")
		} else {
			// printPort above gave the port connect line.
			printPortSaved(out, savePortClientFile(c, &p), "")
		}
	case p.HasPassword:
		fmt.Fprintf(out, "\nThe password is the one made%s. Lost it?  bintrail-console port new-password\n", sinceText(" on ", p.PasswordCreatedAt))
	default:
		return errors.New("the port is on and DBTrail reports no password for it. Make one:  bintrail-console port new-password")
	}
	// The error is the MySQL router's: it says nothing about the PostgreSQL
	// one, which is another service.
	if p.Error != "" && !pg {
		return errors.New("the MySQL port is saved as on and is not answering: " + p.Error)
	}
	return nil
}

func runPortStatus(ctx context.Context, c *ctlClient, out io.Writer) error {
	p, err := portAnswer(ctx, c, http.MethodGet, "/api/flashback", nil)
	if err != nil {
		return err
	}
	// One read of the list serves the mysql line and the lag limits
	// (#2783). It not loading never hides whether the port is on.
	servers, family, listErr := listServersFamily(ctx, c)
	user := ""
	if *p.Enabled {
		user = portUserOf(servers, listErr)
	}
	if postgresInstallFor(servers, family, listErr) {
		printPortPG(out, p, user)
		return nil
	}
	printPort(out, p, user)
	printMaxBehindList(out, servers, listErr)
	return nil
}

func runPortNewPassword(ctx context.Context, c *ctlClient, out io.Writer) error {
	p, err := portAnswer(ctx, c, http.MethodPost, "/api/flashback/password", nil)
	if err != nil {
		return err
	}
	if p.Password == "" {
		return errors.New("DBTrail took the request and gave no new password. The old one may still be the one in force: see `bintrail-console port status`")
	}
	fmt.Fprintf(out, "New password (shown only now, keep it): %s\nThe port takes it within a few seconds; the old one stops working.\n", p.Password)
	// Saved for port connect; for PostgreSQL servers it is only read back.
	servers, family, lerr := listServersFamily(ctx, c)
	line := portConnectLine(portUserOf(servers, lerr))
	if inKubernetes() {
		// port connect does not run in a pod (#3556): port status says what does.
		line = ""
	}
	if postgresInstallFor(servers, family, lerr) {
		printPortSaved(out, checkPortPasswordPG(c, &p), line)
	} else {
		printPortSaved(out, savePortClientFile(c, &p), line)
	}
	return nil
}

// printPortSaved says where the password was saved for port connect, and
// line, the command that uses it, when given; or why it was not saved.
// Nothing when saving was not tried.
func printPortSaved(out io.Writer, s portSaved, line string) {
	switch {
	case s.err != nil:
		fmt.Fprintf(out, "It could not be read back for port connect: %v\n", s.err)
	case s.ok && line != "":
		fmt.Fprintf(out, "port connect reads it by itself.%s Connect with no password to type:\n\n  %s\n", s.copyNote(), line)
	case s.ok:
		fmt.Fprintf(out, "port connect reads it by itself.%s\n", s.copyNote())
	}
}

func runPortRouting(ctx context.Context, c *ctlClient, on bool, out io.Writer) error {
	// Before anything is changed: Engine Routing forwards to a MySQL or
	// MariaDB source, and a PostgreSQL has none to forward to.
	if on {
		if servers, family, lerr := listServersFamily(ctx, c); postgresInstallFor(servers, family, lerr) {
			whose := "The servers here are PostgreSQL"
			if len(servers) == 0 {
				whose = "This installation is for PostgreSQL servers"
			}
			return errors.New("Engine Routing sends what the copy cannot answer to a MySQL or MariaDB source. " + whose + ": " + postgresOnlyRefusal)
		}
	}
	p, err := portAnswer(ctx, c, http.MethodPut, "/api/flashback", map[string]bool{"routing": on})
	if err != nil {
		return err
	}
	if p.RoutingOn != on {
		return fmt.Errorf("DBTrail took the request and Engine Routing is still %s", map[bool]string{true: "on", false: "off"}[p.RoutingOn])
	}
	if on {
		fmt.Fprintln(out, "Engine Routing is on: what the copy cannot answer goes to MySQL.")
		// On is not enough: each server forwards as a user of its own, and
		// one without it refuses those statements. The list not loading must
		// not turn a change that was made into a failure.
		if servers, err := listServers(ctx, c); err == nil {
			for _, s := range servers {
				if s.HasSource && (!s.HasRoute || s.RouteIsCapture) {
					fmt.Fprintf(out, "%q has no user to forward as yet, so it refuses those statements:  bintrail-console server forward-user %s -u <user> -p\n", s.Name, s.Name)
				}
			}
		}
		if !*p.Enabled {
			fmt.Fprintln(out, "The MySQL port is off, so it applies from the moment it is turned on:  bintrail-console port on")
		}
	} else {
		fmt.Fprintln(out, "Engine Routing is off: every statement runs on the copy.")
	}
	return nil
}

// portModeWait is how long `port mode <server> <mode>` waits for the router
// to say it applies the choice. It reads the server list every two seconds.
var (
	portModeWait = 8 * time.Second
	portModePoll = 2 * time.Second
)

// ctlRouterView is GET /api/router, as `port mode` reads it: whether this
// DBTrail knows its router, and the router's own status document.
type ctlRouterView struct {
	Configured bool   `json:"configured"`
	Error      string `json:"error"`
	// RoutersDiffer is what the routers do not all say, when the console
	// reads several (#3585): Status is then the first one's.
	RoutersDiffer []string `json:"routers_differ"`
	Status     *struct {
		Fresh          *bool  `json:"fresh"`
		SQLModeForced  string `json:"sql_mode_forced"`
		PerServerMode  bool   `json:"per_server_mode"`
		FreshByDefault bool   `json:"fresh_by_default"`
		Servers        map[string]struct {
			SQLMode     string `json:"sql_mode"`
			SQLModeFrom string `json:"sql_mode_from"`
		} `json:"servers"`
	} `json:"status"`
}

// modeDiffers says the routers do not all answer server id in one mode
// (#3585): its own mode, or a setting that decides it, differs between
// them, and the mode read is the first router's only.
func (v ctlRouterView) modeDiffers(id string) bool {
	for _, d := range v.RoutersDiffer {
		switch d {
		case "sql_mode of " + id, "fresh", "sql_mode_forced", "per_server_mode", "fresh_by_default":
			return true
		}
	}
	return false
}

// routerApplies is the mode the router answers server s in, and why it is
// that one: "" when the router cannot be read or says nothing about modes,
// with what to say instead.
func (v ctlRouterView) routerApplies(s ctlServer) (mode, note string) {
	switch {
	case !v.Configured:
		return "", "This DBTrail does not know where its router runs (ROUTER_URL in the compose .env), so what it applies cannot be said here. A router reads the saved choice within a few seconds."
	case v.Status == nil:
		why := v.Error
		if why == "" {
			why = "it gave no status"
		}
		return "", "The router could not be read (" + strings.TrimRight(why, ".") + "), so what it applies cannot be said here."
	case v.Status.SQLModeForced == "fresh" || v.Status.Fresh != nil && *v.Status.Fresh:
		return "fresh", "The router answers every server in fresh mode: SQL_FRESH=on in the compose .env (BINTRAIL_SQL_TAILS=on elsewhere) decides. The saved choice applies once that is removed (then docker compose up -d router)."
	case v.Status.SQLModeForced == "fast":
		return "fast", "The router answers every server in fast mode: SQL_FRESH=off in the compose .env (BINTRAIL_SQL_TAILS=off elsewhere) decides. The saved choice applies once that is removed (then docker compose up -d router)."
	case !v.Status.PerServerMode:
		return "fast", "The router is older than the per-server choice and answers every server in fast mode. Update the router to choose here."
	case !v.Status.FreshByDefault && !s.SQLFreshSaved:
		return "fast", "The router is older than fresh being the default, and answers a server with nothing saved in fast mode. Save fresh here, or update the router."
	}
	if n, ok := v.Status.Servers[s.ID]; ok && n.SQLMode != "" {
		return n.SQLMode, ""
	}
	// A router that reads the choice lists every server that is fresh: one
	// it does not list answers in fast mode.
	return "fast", ""
}

// runPortMode says, or sets and then says, server name's mode on the port.
func runPortMode(ctx context.Context, c *ctlClient, name, want string, wait time.Duration, out io.Writer) error {
	s, err := serverByName(ctx, c, name)
	if err != nil {
		return err
	}
	switch {
	case s.Kind == "ephemeral":
		return fmt.Errorf("%q was given where DBTrail starts and has no choice of its own: it answers in fast mode unless SQL_FRESH=on (BINTRAIL_SQL_TAILS=on) says fresh for every server. Add it as a server (dbtrail server add) to choose", s.Name)
	case !s.HasSource:
		port := "MySQL"
		if s.Flavor == console.FlavorPostgres {
			port = "PostgreSQL"
		}
		return fmt.Errorf("%q has no source database, so the %s port does not answer for it", s.Name, port)
	}
	pg := s.Flavor == console.FlavorPostgres
	if want != "" {
		var saved struct {
			Fresh      bool `json:"fresh"`
			FreshSaved bool `json:"fresh_saved"`
		}
		if err := c.do(ctx, http.MethodPut, "/api/servers/"+s.ID+"/sql-mode", map[string]bool{"fresh": want == "fresh"}, &saved); err != nil {
			return err
		}
		if saved.Fresh != (want == "fresh") {
			return fmt.Errorf("DBTrail took the request and %q is still saved as %s", s.Name, map[bool]string{true: "fresh", false: "fast"}[saved.Fresh])
		}
		s.SQLFresh, s.SQLFreshSaved = saved.Fresh, true
	}
	savedMode := map[bool]string{true: "fresh", false: "fast"}[s.SQLFresh]
	if s.SQLFreshSaved {
		fmt.Fprintf(out, "Saved for %q: %s.\n", s.Name, savedMode)
	} else {
		fmt.Fprintf(out, "Nothing is saved for %q: it is %s, the default.\n", s.Name, savedMode)
	}
	if pg {
		// GET /api/router is the MySQL router's status, which says nothing
		// about the PostgreSQL port's: what that router applies is not read
		// here, and is not guessed.
		fmt.Fprintln(out, pgPortModeNote)
		return nil
	}
	// What the router applies: read until it agrees with what was just
	// saved, for a little while, since it reads the choice every few
	// seconds. A plain look reads once.
	deadline := time.Now().Add(wait)
	for {
		var v ctlRouterView
		if err := c.do(ctx, http.MethodGet, "/api/router", nil, &v); err != nil {
			fmt.Fprintf(out, "The router could not be read (%v), so what it applies cannot be said here.\n", err)
			return nil
		}
		applied, note := v.routerApplies(s)
		forced := v.Status != nil && (v.Status.SQLModeForced != "" || v.Status.Fresh != nil && *v.Status.Fresh)
		differs := applied != "" && v.modeDiffers(s.ID)
		if (applied == savedMode && !differs) || applied == "" || forced || want == "" || !time.Now().Before(deadline) {
			switch {
			case applied == "":
				fmt.Fprintln(out, note)
			case differs:
				// Several routers, not all in one mode: the first one's is
				// all that was read, and is not said as every router's.
				fmt.Fprintf(out, "The routers do not all answer it in the same mode: the first one answers it in %s mode. Each reads the choice every few seconds; one that stays different reads other files, or was not restarted after a change.\n", applied)
			case applied == savedMode:
				fmt.Fprintf(out, "The router answers it in %s mode.\n", applied)
				if note != "" {
					fmt.Fprintln(out, note)
				}
			case note != "":
				fmt.Fprintf(out, "The router answers it in %s mode. %s\n", applied, note)
			default:
				fmt.Fprintf(out, "The router still answers it in %s mode. It reads the choice every few seconds:  bintrail-console port mode %s\n", applied, mysqlLineUser(s.Name))
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(portModePoll):
		}
	}
}

// printPortFingerprint says which certificate the port serves, when DBTrail
// made one (#3257): the router serves it unless it was given its own.
func printPortFingerprint(out io.Writer, p ctlPort) {
	if p.TLSFingerprint == "" {
		return
	}
	fmt.Fprintf(out, "Its TLS certificate, the one DBTrail made for it unless the router was given its own (--tls-cert), has the SHA-256 fingerprint\n  %s\nGive clients the certificate to check the port against:  bintrail-console port cert > dbtrail-port.pem\n", p.TLSFingerprint)
}

// runPortCert prints the certificate DBTrail made for the MySQL port, as PEM
// on stdout, so it can go straight into a file a client is given
// (--ssl-ca), and its fingerprint on stderr.
func runPortCert(ctx context.Context, c *ctlClient, out io.Writer) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/api/flashback/cert", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.hc.Do(req)
	if err != nil {
		return fmt.Errorf("DBTrail at %s does not answer: %w", c.base, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return errors.New("DBTrail made no certificate for the MySQL port: the router serves one it makes up at every start, which no client can check. Restart the capture service from this version, or give the router a certificate of your own (--tls-cert, --tls-key) and give clients its CA")
	default:
		return fmt.Errorf("DBTrail answered %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	fp, err := console.PEMFingerprint(data)
	if err != nil {
		return fmt.Errorf("DBTrail answered something that is not a certificate: %w", err)
	}
	if _, err := out.Write(data); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "SHA-256 fingerprint %s. The router serves this certificate unless it was given its own (--tls-cert).\n", fp)
	return nil
}
