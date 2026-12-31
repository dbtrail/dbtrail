package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/mongoundo"
	"github.com/dbtrail/dbtrail/internal/parquetquery"
	"github.com/dbtrail/dbtrail/internal/query"
)

var recoverCmd = &cobra.Command{
	Use:   "recover",
	Short: "Write the mongosh script that undoes changes (experimental)",
	Long: `EXPERIMENTAL. Writes a script for mongosh that undoes the changes that match, newest
first: a document that was deleted is put back, one that was inserted is removed and
the fields an update changed get the value they had. MongoDB is not touched: read
the script and run it yourself.

The script checks that each document is as the change left it and stops at the
first one that is not, for example because it was changed again after --until. It
works in transactions of 1,000 changes.

A collection that was dropped or renamed is not undone, nor are the changes that
capture could not store ('status' counts them). A field that an update removed
comes back as the document's last one.`,
	Example: `  # Put back what was deleted from shop.orders in ten minutes
  bintrail-mongo recover --index-dsn "dbtrail:secret@tcp(127.0.0.1:3306)/mongo_index" \
    --schema shop --table orders --event-type DELETE \
    --since "2026-12-31 14:00:00" --until "2026-12-31 14:10:00" --output undo.js
  mongosh "mongodb://mongo1:27017/?replicaSet=rs0" undo.js`,
	Args: cobra.NoArgs,
	RunE: runRecover,
}

var rec struct {
	dsn, schema, table, pk, eventType, gtid, since, until, output string
	limit                                                         int
	dryRun, noArchive, allowGaps                                  bool
}

func init() {
	f := recoverCmd.Flags()
	f.StringVar(&rec.dsn, "index-dsn", "", "DSN for the index MySQL database (required)")
	f.StringVar(&rec.schema, "schema", "", "Only this database")
	f.StringVar(&rec.table, "table", "", "Only this collection")
	f.StringVar(&rec.pk, "pk", "", "Only the document with this _id, written as 'query' shows it; needs --schema and --table")
	f.StringVar(&rec.eventType, "event-type", "", "Only this type of change: INSERT, UPDATE or DELETE")
	f.StringVar(&rec.gtid, "gtid", "", "Only the changes of this transaction, as 'query' shows it")
	f.StringVar(&rec.since, "since", "", "Only changes at or after this time (2006-01-02 15:04:05 in UTC, or RFC 3339)")
	f.StringVar(&rec.until, "until", "", "Only changes at or before this time")
	f.IntVar(&rec.limit, "limit", 1000, "Most changes to undo: the newest ones")
	f.StringVar(&rec.output, "output", "", "File to write the script to (required unless --dry-run)")
	f.BoolVar(&rec.dryRun, "dry-run", false, "Print the script instead of writing a file")
	f.BoolVar(&rec.noArchive, "no-archive", false, "Do not read the Parquet archives")
	f.BoolVar(&rec.allowGaps, "allow-gaps", false, "Go on when the index no longer has some hours of the range; the script may be incomplete")
	_ = recoverCmd.MarkFlagRequired("index-dsn")
	cli.BindCommandEnv(recoverCmd)
	rootCmd.AddCommand(recoverCmd)
}

func runRecover(cmd *cobra.Command, args []string) error {
	switch {
	case rec.dryRun == (rec.output != ""):
		return errors.New("give one of --output and --dry-run")
	case rec.pk != "" && (rec.schema == "" || rec.table == ""):
		return errors.New("--pk needs --schema and --table")
	case rec.limit < 1:
		return errors.New("--limit must be over 0")
	}
	typ, err := cliutil.ParseEventType(rec.eventType)
	if err != nil {
		return err
	}
	since, err := cliutil.ParseTime(rec.since)
	if err != nil {
		return fmt.Errorf("--since: %w", err)
	}
	until, err := cliutil.ParseTime(rec.until)
	if err != nil {
		return fmt.Errorf("--until: %w", err)
	}
	dsn, err := mysqldriver.ParseDSN(rec.dsn)
	if err != nil {
		return fmt.Errorf("--index-dsn: %w", err)
	}
	db, err := config.Connect(rec.dsn)
	if err != nil {
		return fmt.Errorf("connect to the index: %w", err)
	}
	defer db.Close()
	if f := query.SourceFlavor(db); f != query.FlavorMongoDB {
		return errors.New("this index does not hold the changes of a MongoDB source")
	}

	// Newest first: what --limit leaves out is the oldest, so what is undone ends in
	// a state that existed.
	opts := query.Options{Schema: rec.schema, Table: rec.table, PKValues: rec.pk, EventType: typ, GTID: rec.gtid,
		Since: since, Until: until, Limit: rec.limit, Order: "DESC"}
	if esc := event.EscapePKValue(rec.pk); esc != rec.pk {
		opts.PKValuesAlt = esc
	}
	rows, _, err := query.FetchMerged(cmd.Context(), db, query.New(db), query.FetchMergedOptions{
		Opts: opts, DBName: dsn.DBName, NoArchive: rec.noArchive, AllowGaps: rec.allowGaps, ArchiveFetcher: parquetquery.Fetch})
	var gap *query.GapError
	if errors.As(err, &gap) {
		return fmt.Errorf("%w; pass --allow-gaps to go on with what there is", err)
	}
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		fmt.Fprintln(cmd.ErrOrStderr(), "No change matches: nothing to undo.")
		return nil
	}
	var notes []string
	if len(rows) == rec.limit {
		notes = append(notes, "", fmt.Sprintf("Cut at %d changes, the newest: there may be older ones that match (--limit).", rec.limit))
	}
	var b bytes.Buffer
	if err := mongoundo.Write(&b, rows, notes...); err != nil {
		return err
	}
	if rec.dryRun {
		_, err = b.WriteTo(cmd.OutOrStdout())
	} else {
		err = os.WriteFile(rec.output, b.Bytes(), 0o600) // it holds documents
	}
	if err != nil {
		return err
	}
	ext.Record(cmd.Context(), ext.AuditEvent{Surface: "cli", Action: "recover.generate", Actor: ext.ProcessActor(""),
		Schema: rec.schema, Table: rec.table, Detail: map[string]string{"statements": strconv.Itoa(len(rows)),
			"dry_run": strconv.FormatBool(rec.dryRun), "output": rec.output, "gtid": rec.gtid}})
	out := cmd.ErrOrStderr()
	if !rec.dryRun {
		fmt.Fprintf(out, "Wrote %s, which undoes %d changes. Read it, and run it with: mongosh \"mongodb://...\" %s\n", rec.output, len(rows), rec.output)
	}
	if len(notes) > 0 {
		fmt.Fprintln(out, notes[1])
	}
	return nil
}
