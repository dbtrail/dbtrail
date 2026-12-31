package main

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/mongobaseline"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

var refreshCmd = &cobra.Command{
	Use:   "refresh",
	Short: "Bring the copy up to date with the captured changes (experimental)",
	Long: `EXPERIMENTAL. Applies the changes that 'stream' captured since the last time on the
newest copy 'baseline' took. It reads the index, never MongoDB. 'sql' reads the
copy as the last refresh left it.

With --interval it stays and does it again and again.

A collection that was renamed, or had a change capture could not store, has to be
copied again with 'baseline', and 'sql' says so when it is asked for it. So does
every collection when capture lost changes, was given other --schemas or --tables,
or --rotate-retain removed changes that were not applied yet.`,
	Example: `  bintrail-mongo refresh --interval 1m \
    --index-dsn "dbtrail:secret@tcp(127.0.0.1:3306)/mongo_index" \
    --baseline-dir /var/lib/dbtrail/mongo`,
	Args: cobra.NoArgs,
	RunE: runRefresh,
}

var sqlCmd = &cobra.Command{
	Use:   "sql STATEMENT",
	Short: "Run a SQL report on the copy of the collections (experimental)",
	Long: `EXPERIMENTAL. Runs one read-only statement on the copy that 'baseline' took and
'refresh' keeps up to date. MongoDB is not asked for anything. The time the answer
is of is written on standard error.

Each database is a schema and each collection a table of it. A nested object is
read with dots (customer.city) and an array is a list (tags[1], unnest(tags)). What
has no column of its own is in _rest, as JSON: _rest->>'$.field'. The language is
DuckDB's SQL.`,
	Example: `  bintrail-mongo sql --baseline-dir /var/lib/dbtrail/mongo --schema shop \
    "SELECT customer.city, count(*), sum(total) FROM orders GROUP BY ALL ORDER BY 3 DESC"`,
	Args: cobra.ExactArgs(1),
	RunE: runSQL,
}

var (
	refreshDSN, refreshDir string
	refreshInterval        time.Duration

	sqlDir, sqlSchema, sqlFormat string
	sqlLimits                    sqlsandbox.Limits
)

func init() {
	f := refreshCmd.Flags()
	f.StringVar(&refreshDSN, "index-dsn", "", "DSN for the index MySQL database (required)")
	f.StringVar(&refreshDir, "baseline-dir", "", "Folder given to 'baseline' as --output (required)")
	f.DurationVar(&refreshInterval, "interval", 0, "Do it again this long after each time, until stopped (0: once)")
	_ = refreshCmd.MarkFlagRequired("index-dsn")
	_ = refreshCmd.MarkFlagRequired("baseline-dir")
	cli.BindCommandEnv(refreshCmd)

	d := sqlsandbox.DefaultLimits()
	f = sqlCmd.Flags()
	f.StringVar(&sqlDir, "baseline-dir", "", "Folder given to 'baseline' as --output (required)")
	f.StringVar(&sqlSchema, "schema", "", "Database of the collections named without one")
	f.StringVar(&sqlFormat, "format", "table", "Output format: table, json, csv")
	f.IntVar(&sqlLimits.MaxRows, "limit", d.MaxRows, "Most rows to return")
	f.DurationVar(&sqlLimits.Timeout, "timeout", d.Timeout, "Stop the statement after this long")
	f.IntVar(&sqlLimits.Threads, "threads", d.Threads, "CPU threads for the statement")
	f.StringVar(&sqlLimits.MemoryLimit, "memory-limit", d.MemoryLimit, "Memory for the statement; past it, it uses disk")
	_ = sqlCmd.MarkFlagRequired("baseline-dir")
	cli.BindCommandEnv(sqlCmd)

	rootCmd.AddCommand(refreshCmd, sqlCmd)
}

func runRefresh(cmd *cobra.Command, args []string) error {
	if refreshInterval < 0 {
		return errors.New("--interval cannot be negative")
	}
	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	for {
		c, err := mongobaseline.Refresh(ctx, refreshDSN, refreshDir, nil)
		if refreshInterval == 0 {
			if err == nil {
				fmt.Fprintf(cmd.OutOrStdout(), "The copy is up to date with the changes until %s\n", asOf(c))
			}
			return err
		}
		switch {
		case ctx.Err() != nil:
			return nil
		case err != nil: // the next time may do: the index was down, a new copy was taken
			slog.Error("the copy was not brought up to date", "error", err)
		default:
			slog.Info("the copy is up to date", "changes_until", asOf(c))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(refreshInterval):
		}
	}
}

func asOf(c *mongobaseline.Copy) string {
	return time.Unix(int64(c.Position>>32), 0).UTC().Format(time.RFC3339)
}

func runSQL(cmd *cobra.Command, args []string) error {
	if !cliutil.IsValidFormat(sqlFormat) {
		return fmt.Errorf("invalid --format %q: must be table, json or csv", sqlFormat)
	}
	if sqlLimits.MaxRows < 1 || sqlLimits.Threads < 1 || sqlLimits.Timeout <= 0 {
		return errors.New("--limit, --threads and --timeout must be over 0")
	}
	if !cmd.Flags().Changed("log-level") { // the runner's notes are for a server
		observe.Setup(os.Stderr, logFormat, "warn")
	}
	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	c, err := mongobaseline.Open(ctx, sqlDir)
	if err != nil {
		return err
	}
	res, err := c.Query(ctx, sqlsandbox.New(sqlsandbox.Config{}), sqlSchema, args[0], sqlLimits)
	if err != nil {
		return err
	}
	if err := writeResult(cmd.OutOrStdout(), sqlFormat, res); err != nil {
		return err
	}
	note := cmd.ErrOrStderr()
	if c.Position != 0 {
		fmt.Fprintf(note, "As of %s\n", asOf(c))
	}
	if res.Truncated {
		fmt.Fprintf(note, "Cut at %d rows: there are more (--limit)\n", len(res.Rows))
	}
	if res.TruncatedCells > 0 {
		fmt.Fprintf(note, "%d values were cut at 1 MiB\n", res.TruncatedCells)
	}
	return nil
}

func writeResult(w io.Writer, format string, res sqlsandbox.Result) error {
	header := make([]string, len(res.Columns))
	for i, c := range res.Columns {
		header[i] = c.Name
	}
	switch strings.ToLower(format) {
	case "json":
		rows := res.Rows
		if rows == nil {
			rows = [][]any{}
		}
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{"columns": res.Columns, "rows": rows, "truncated": res.Truncated})
	case "csv":
		cw := csv.NewWriter(w)
		_ = cw.Write(header)
		for _, row := range res.Rows {
			_ = cw.Write(cells(row, ""))
		}
		cw.Flush()
		return cw.Error()
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, strings.Join(header, "\t"))
	for _, row := range res.Rows {
		out := cells(row, "NULL")
		for i := range out {
			out[i] = oneLine.Replace(out[i])
		}
		fmt.Fprintln(tw, strings.Join(out, "\t"))
	}
	return tw.Flush()
}

var oneLine = strings.NewReplacer("\n", `\n`, "\r", `\r`, "\t", `\t`)

func cells(row []any, null string) []string {
	out := make([]string, len(row))
	for i, v := range row {
		switch v := v.(type) {
		case nil:
			out[i] = null
		case string:
			out[i] = v
		case map[string]any, []any:
			b, err := json.Marshal(v)
			if err != nil {
				b = []byte(fmt.Sprint(v))
			}
			out[i] = string(b)
		default:
			out[i] = fmt.Sprint(v)
		}
	}
	return out
}
