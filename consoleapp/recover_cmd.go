package consoleapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/console"
)

// `recover`: the SQL that undoes recorded changes of a server, from the
// terminal. Like `views` and `snapshot`, it asks the running daemon (ctl.go),
// over the route the web interface's Undo uses (POST /api/recover), so the
// script is the same one, made under the same rules, and recorded in the
// audit trail the same way (console recover.generate). It runs nothing
// against the source: the script is handed over to be read and run by hand.

var (
	recFilters recoverFilters
	recOutput  string

	// recoverAnswerLimit bounds the answer read from the daemon. The route
	// allows a script of about 32 MiB of row data, and the SQL grows when it
	// is written into JSON, so the limit of the other commands
	// (ctlAnswerLimit) would refuse scripts the daemon is willing to send. A
	// larger answer is refused whole, never written cut short.
	recoverAnswerLimit int64 = 512 << 20
)

// recoverFilters are the filters of POST /api/recover, under the names the
// route reads (console.recoverRequest). An unset one is left out, so the
// route applies its own default.
type recoverFilters struct {
	Schema        string `json:"schema,omitempty"`
	Table         string `json:"table,omitempty"`
	PK            string `json:"pk,omitempty"`
	EventType     string `json:"event_type,omitempty"`
	GTID          string `json:"gtid,omitempty"`
	Since         string `json:"since,omitempty"`
	Until         string `json:"until,omitempty"`
	ChangedColumn string `json:"changed_column,omitempty"`
	Limit         int    `json:"limit,omitempty"`
	LimitPerPK    int    `json:"limit_per_pk,omitempty"`
}

// recoverAnswer is the route's answer (console.recoverResponse). SQL is a
// pointer so an answer without it is told from an empty script.
type recoverAnswer struct {
	SQL             *string  `json:"sql"`
	StatementCount  int      `json:"statement_count"`
	RowCount        int      `json:"row_count"`
	Warnings        []string `json:"warnings"`
	Notes           []string `json:"notes"`
	CascadeDetected bool     `json:"cascade_detected"`
	VictimCount     int      `json:"victim_count"`
	SetNullCount    int      `json:"set_null_count"`
	KeyRestoreCount int      `json:"key_restore_count"`
}

func init() {
	rootCmd.AddCommand(newRecoverCmd())
}

func newRecoverCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "recover <server>",
		Short: "Write the SQL that undoes recorded changes of a server",
		Long: `Writes the SQL that undoes recorded changes of a server: the script the web
interface's Undo gives. It runs nothing. Read the script, then run it against
your database yourself.

  bintrail-console recover shop --schema shop --table orders --event-type DELETE --since "2026-12-07 09:00:00"
  bintrail-console recover shop --schema shop --table orders --pk 1042 > undo.sql
  bintrail-console recover shop --schema shop --table orders --since 2026-12-07 --output undo.sql

The server is a name from "bintrail-console server list". --schema is
required; for a PostgreSQL server it is usually public. Times are UTC unless
they carry an offset: "2026-12-07 09:00:00", 2026-12-07T09:00:00-05:00, or
2026-12-07.

The script goes to standard output, or to the file --output names. What it
undoes, and anything that makes it partial, is said on standard error: read
that before you run the script. It undoes the newest --limit changes of the
window (1000 by default).

With Docker Compose, save the script with > instead of --output: --output
would write the file inside DBTrail's container.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := recFilters.check(); err != nil {
				return err
			}
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			// os.Stdout as it is, never cmdOut(): that one rewrites
			// "bintrail-console <verb>" to the name this process was started
			// as, and a row in the script may hold those words.
			return runRecover(cmd.Context(), c, args[0], recFilters, recOutput, os.Stdout, progWriter{os.Stderr})
		},
	}
	f := cmd.Flags()
	f.StringVar(&recFilters.Schema, "schema", "", "Schema of the changes to undo (required)")
	f.StringVar(&recFilters.Table, "table", "", "Table of the changes to undo")
	f.StringVar(&recFilters.PK, "pk", "", "Primary key value of one row, pipe-delimited for a composite key (needs --table)")
	f.StringVar(&recFilters.EventType, "event-type", "", "Undo only this kind of change: INSERT, UPDATE or DELETE")
	f.StringVar(&recFilters.GTID, "gtid", "", "Undo only the changes of this transaction (e.g. uuid:42)")
	f.StringVar(&recFilters.Since, "since", "", "Changes at or after this time (2006-01-02 15:04:05, read as UTC; RFC 3339 with an offset for another zone)")
	f.StringVar(&recFilters.Until, "until", "", "Changes at or before this time (same formats as --since)")
	f.StringVar(&recFilters.ChangedColumn, "changed-column", "", "Only updates that changed this column (needs --table)")
	f.IntVar(&recFilters.Limit, "limit", 0, fmt.Sprintf("Undo at most this many changes, the newest of the window (default 1000, at most %d)", console.RecoverMaxLimit))
	f.IntVar(&recFilters.LimitPerPK, "limit-per-pk", 0, "Undo only the newest N changes of the row (needs --pk)")
	f.StringVar(&recOutput, "output", "", "Write the script to this file instead of standard output")
	addCtlFlags(cmd, &srvURL, &srvAccessFile)
	return cmd
}

// check refuses, in the flags' words and before anything is asked, what the
// route would refuse in its own words, or would read other than meant.
func (f recoverFilters) check() error {
	if strings.TrimSpace(f.Schema) == "" {
		return errors.New("name the schema of the changes to undo with --schema (for a PostgreSQL server it is usually public). DBTrail does not write one script for every schema at once")
	}
	noTable := strings.TrimSpace(f.Table) == ""
	if f.PK != "" && noTable {
		return errors.New("--pk needs --table: a key names a row of one table")
	}
	if f.ChangedColumn != "" && noTable {
		return errors.New("--changed-column needs --table: a column belongs to one table")
	}
	if f.LimitPerPK < 0 {
		return errors.New("--limit-per-pk is 0 (no cap) or more")
	}
	if f.LimitPerPK > 0 && f.PK == "" {
		return errors.New("--limit-per-pk needs --pk: it keeps the newest changes of one row")
	}
	if f.Limit < 0 || f.Limit > console.RecoverMaxLimit {
		return fmt.Errorf("--limit is from 1 to %d (leave it out for 1000). For more changes than that, undo the window in parts with --since and --until", console.RecoverMaxLimit)
	}
	if _, err := cliutil.ParseEventType(f.EventType); err != nil {
		return fmt.Errorf("--event-type: %w", err)
	}
	since, err := cliutil.ParseTime(f.Since)
	if err != nil {
		return fmt.Errorf("--since: %w", err)
	}
	until, err := cliutil.ParseTime(f.Until)
	if err != nil {
		return fmt.Errorf("--until: %w", err)
	}
	if since != nil && until != nil && since.After(*until) {
		return fmt.Errorf("--since (%s) is after --until (%s), so no change is between them", since.UTC().Format("2006-01-02 15:04:05"), until.UTC().Format("2006-01-02 15:04:05"))
	}
	return nil
}

// runRecover asks the daemon for the undo script of the server named and
// writes it to out, or to the file output names. What is said about the
// script goes to note. On any failure nothing is written: the script is
// written only once all of it was read, and a file that could not be
// written whole is removed.
func runRecover(ctx context.Context, c *ctlClient, name string, f recoverFilters, output string, out, note io.Writer) error {
	if err := f.check(); err != nil {
		return err
	}
	s, err := serverByName(ctx, c, name)
	if err != nil {
		return err
	}
	hdr := http.Header{}
	hdr.Set(console.ServerHeader, s.ID)
	data, _, err := c.send(ctx, http.MethodPost, "/api/recover", f, hdr, recoverAnswerLimit)
	if err != nil {
		return recoverError(err, s)
	}
	var ans recoverAnswer
	if err := json.Unmarshal(data, &ans); err != nil || ans.SQL == nil {
		return fmt.Errorf("%s answered something that is not an undo script. Is that address DBTrail's?", c.base)
	}
	if output != "" {
		if err := writeScriptFile(output, *ans.SQL); err != nil {
			return err
		}
	} else if _, err := io.WriteString(out, *ans.SQL); err != nil {
		return fmt.Errorf("writing the script: %w", err)
	}
	fmt.Fprint(note, recoverSummary(s, ans, output))
	return nil
}

// writeScript writes the script into the open file. A variable so a test can
// make the write fail halfway.
var writeScript = func(w io.Writer, sql string) error {
	_, err := io.WriteString(w, sql)
	return err
}

// writeScriptFile writes the script readable by its owner alone: it holds
// rows of the database. A file that could not be written whole is removed,
// since part of an undo script is one someone may run. A file that could not
// even be opened is left as it was: it may be someone else's.
func writeScriptFile(path, sql string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("writing the script to %s: %w", path, err)
	}
	werr := writeScript(f, sql)
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		// Only a regular file: --output /dev/stdout names a device, which
		// is not this command's to remove.
		if st, err := os.Stat(path); err == nil && st.Mode().IsRegular() {
			_ = os.Remove(path)
		}
		return fmt.Errorf("writing the script to %s: %w", path, werr)
	}
	return nil
}

// recoverSummary is what is said after the script: what it undoes, where it
// is, and every warning and note of the route, which are what make a
// script partial.
func recoverSummary(s ctlServer, a recoverAnswer, output string) string {
	var b strings.Builder
	where, subject := "", "The script"
	if output != "" {
		where, subject = fmt.Sprintf("Wrote the script to %s. ", output), "It"
	}
	switch {
	case a.RowCount == 0:
		fmt.Fprintf(&b, "%sNo recorded change of %q matches these filters, so the script undoes nothing.\n", where, s.Name)
	case a.StatementCount == 0:
		fmt.Fprintf(&b, "%s%s matched, all of them history versions of a system-versioned table, which have no undo. The script undoes nothing.\n", where, plural(a.RowCount, "change"))
	default:
		fmt.Fprintf(&b, "%s%s undoes %s of %q in %s. Nothing was run: read it, then run it against your database.\n",
			where, subject, plural(a.RowCount, "change"), s.Name, plural(a.StatementCount, "statement"))
	}
	if a.CascadeDetected {
		fmt.Fprintf(&b, "It also repairs what a foreign-key cascade changed with them: %s put back, %s set to NULL restored, %s re-pointed.\n",
			plural(a.VictimCount, "child row"), plural(a.SetNullCount, "reference"), plural(a.KeyRestoreCount, "key"))
	}
	for _, w := range a.Warnings {
		fmt.Fprintf(&b, "Warning: %s\n", w)
	}
	for _, n := range a.Notes {
		fmt.Fprintf(&b, "Note: %s\n", n)
	}
	return b.String()
}

// recoverError says a refusal of the route in the terminal's words where the
// route's would send the person somewhere that is not there.
func recoverError(err error, s ctlServer) error {
	var apiErr *ctlAPIError
	if !errors.As(err, &apiErr) {
		return err
	}
	msg := apiErr.Msg
	if apiErr.Status == http.StatusUnprocessableEntity && strings.HasPrefix(msg, console.RecoverBudgetRefusalPrefix) {
		// The first sentence has the sizes. The rest names `bintrail
		// recover` and --max-script-bytes, which an install without the
		// core package does not have.
		first := msg
		if i := strings.Index(msg, ". "); i > 0 {
			first = msg[:i+1]
		}
		return fmt.Errorf("DBTrail did not write the script of %q: %s\nUndo fewer changes at a time: add --table or --pk, a shorter window with --since and --until, or a smaller --limit, and run the script of the newest window first", s.Name, first)
	}
	if apiErr.Status == http.StatusBadRequest || apiErr.Status == http.StatusUnprocessableEntity || apiErr.Status == http.StatusForbidden {
		return fmt.Errorf("DBTrail did not write the script of %q: %s", s.Name, msg)
	}
	return err
}
