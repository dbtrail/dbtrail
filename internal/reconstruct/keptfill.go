package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parquetquery"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// The rows deleted before the kept rows start (#3935).
//
// Kept rows begin with the first refresh that ran with the option on
// (keptrows.go). The deletes before it are still in the history: the index
// and the archived hours in the bucket. FillKeptRows takes them from there,
// one step back in time per call, newest first, and moves the record's From
// (baseline.KeptCoverage) back with each step. So the record is true at every
// moment, a process that stops half way goes on where it was, and the time a
// report can ask for reaches further back while the work goes on.
//
// It runs beside the refreshes and never inside one: a step can be a day with
// millions of deletes. What it writes is older than every row kept so far, so
// a key that is among them already stays as it is.

// keptFillStep is how much history one call reads.
const keptFillStep = 24 * time.Hour

// KeptFill is what one step did.
type KeptFill struct {
	From, To time.Time // the time it filled
	Rows     int64
	Done     bool   // there is nothing older to read
	Why      string // with Done, what the history stops at
}

// FillKeptRows does one step for the tables of cfg.Tables, whose snapshots and
// kept rows are under cfg.OutputDir. cfg.IndexDSN, Tables, OutputDir,
// ArchiveFetcher and FetchBatchSize are read.
func FillKeptRows(ctx context.Context, cfg FullTableConfig) (KeptFill, error) {
	root := cfg.OutputDir
	cov, err := baseline.ReadKeptCoverage(root)
	if err != nil {
		return KeptFill{}, err
	}
	if cov.Through.IsZero() {
		return KeptFill{Done: true, Why: "no update has kept a deleted row yet"}, nil
	}
	db, err := config.Connect(cfg.IndexDSN)
	if err != nil {
		return KeptFill{}, fmt.Errorf("connect to index DB: %w", err)
	}
	defer db.Close()
	dsn, err := mysqldriver.ParseDSN(cfg.IndexDSN)
	if err != nil {
		return KeptFill{}, err
	}
	start, why, err := keptFillStart(ctx, db, dsn.DBName, cov.From)
	if err != nil {
		return KeptFill{}, err
	}
	if !start.Before(cov.From) {
		return KeptFill{Done: true, Why: why}, nil
	}
	fetcher := cfg.ArchiveFetcher
	if fetcher == nil {
		fetcher = parquetquery.Fetch
	}
	resolver, err := loadRunResolver(db, query.SourceFlavor(db), false, dsn.Addr+"/"+dsn.DBName)
	if err != nil {
		return KeptFill{}, err
	}
	work := filepath.Join(baseline.KeptRoot(root), baseline.KeptFillingDirName)
	if err := os.RemoveAll(work); err != nil {
		return KeptFill{}, err
	}
	defer os.RemoveAll(work)
	fc := foldConfig{DB: db, Engine: query.New(db), DBName: dsn.DBName, Resolver: resolver,
		ArchiveFetcher: fetcher, BatchSize: cfg.FetchBatchSize}
	created := map[string]string{} // each table's columns as the staged rows have them
	for _, name := range cfg.Tables {
		schema, table, ok := strings.Cut(name, ".")
		if !ok {
			return KeptFill{}, fmt.Errorf("table %q is not schema.table", name)
		}
		fc.Schema, fc.Table = schema, table
		if created[name], err = fillTable(ctx, fc, root, work, start, cov.From); err != nil {
			return KeptFill{}, fmt.Errorf("%s: %w", name, err)
		}
	}
	rows, err := commitKeptFill(ctx, root, work, start, cov.From, created)
	if err != nil {
		return KeptFill{}, err
	}
	return KeptFill{From: start, To: cov.From, Rows: rows}, nil
}

// keptFillStart is where the step that ends at to starts: keptFillStep before
// it, at an hour, or the first hour after which the history has no hole. why
// says what stops it.
func keptFillStart(ctx context.Context, db *sql.DB, dbName string, to time.Time) (start time.Time, why string, err error) {
	start = to.UTC().Add(-keptFillStep).Truncate(time.Hour)
	sources, err := query.ResolveArchiveSources(ctx, db)
	if err != nil {
		return time.Time{}, "", err
	}
	plan, err := query.Plan(ctx, db, dbName, &start, &to, false, query.ScopeFromPaths(sources))
	if err != nil {
		return time.Time{}, "", err
	}
	if plan == nil || plan.ArchiveCoverageUnavailable {
		return time.Time{}, "", errors.New("which hours the history has could not be read")
	}
	for _, gap := range plan.GapHours {
		if next := gap.UTC().Add(time.Hour); next.After(start) {
			start = next
			why = "the history has nothing for the hour " + gap.UTC().Format("2006-01-02 15:04") + " UTC"
		}
	}
	if why != "" {
		// Capture began somewhere inside an hour, not at its start.
		if start, err = firstChangeFrom(ctx, db, start, to); err != nil {
			return time.Time{}, "", err
		}
	}
	if !start.Before(to) {
		return start, why, nil
	}
	lost, err := CaptureGapStatus(ctx, db, start, to)
	switch {
	case err != nil:
		return time.Time{}, "", err
	case lost != nil && lost.Unevaluable:
		return to, lost.Reason(), nil
	case lost != nil:
		if after := lost.At.UTC().Truncate(time.Second).Add(time.Second); after.After(start) {
			start = after
		}
		why = lost.Reason()
	}
	return start, why, nil
}

// firstChangeFrom is the time of the first change the history has from an hour
// on, looked for hour by hour; to when it has none before it.
func firstChangeFrom(ctx context.Context, db *sql.DB, hour, to time.Time) (time.Time, error) {
	for ; hour.Before(to); hour = hour.Add(time.Hour) {
		var live, archived sql.NullTime
		if err := db.QueryRowContext(ctx, `SELECT MIN(event_timestamp) FROM binlog_events
			WHERE event_timestamp >= ? AND event_timestamp < ?`, hour, hour.Add(time.Hour)).Scan(&live); err != nil {
			return time.Time{}, fmt.Errorf("find the first change of the history: %w", err)
		}
		if live.Valid {
			return live.Time.UTC(), nil
		}
		var files int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*), MIN(min_event_ts) FROM archive_state WHERE partition_name = ?`,
			indexer.PartitionName(hour)).Scan(&files, &archived); err != nil {
			var me *mysqldriver.MySQLError
			if !errors.As(err, &me) || me.Number != 1146 {
				return time.Time{}, fmt.Errorf("find the first change of the history: %w", err)
			}
		}
		if archived.Valid && archived.Time.After(hour) {
			return archived.Time.UTC(), nil
		}
		if files > 0 {
			return hour, nil
		}
	}
	return to, nil
}

// fillTable stages the table's rows deleted from start to end. created is the
// CREATE TABLE whose columns they have.
func fillTable(ctx context.Context, fc foldConfig, root, work string, start, end time.Time) (created string, err error) {
	created, err = newestCreateTable(ctx, root, fc.Schema, fc.Table)
	if err != nil {
		return "", err
	}
	tm, err := fc.Resolver.Resolve(fc.Schema, fc.Table)
	if err != nil || len(tm.PKColumnMetas()) == 0 || created == "" {
		slog.Info("kept rows: a table's older deletes are not read; it has no primary key or no recorded columns", "schema", fc.Schema, "table", fc.Table, "error", err)
		return created, nil
	}
	var pk []metadata.ColumnMeta
	if fc.SysVersioned, pk, err = sysVersioningFor(fc.Schema, fc.Table, created, tm.PKColumnMetas()); err != nil {
		return "", err
	}
	fc.PKCols = pk
	sink := newKeptSink(work, fc.Schema, fc.Table, created, pk)
	// Every rename up to now: the file has the columns the table has today.
	if sink.renamedBefore, err = keptRenamesBetween(ctx, fc.DB, fc.Schema, fc.Table, created, start, time.Now().UTC().Add(time.Minute)); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		slog.Warn("kept rows: columns renamed since may be empty in the older deleted rows", "schema", fc.Schema, "table", fc.Table, "error", err)
	}
	del := event.EventDelete
	fc.Opts = query.Options{Schema: fc.Schema, Table: fc.Table, EventType: &del, Since: &start, Until: &end}
	unread, first, err := sink.readDeletes(ctx, fc)
	if err != nil {
		sink.discard()
		return "", err
	}
	if unread > 0 {
		slog.Warn("kept rows: some older deleted rows do not fit the table as it is now and are not kept",
			"schema", fc.Schema, "table", fc.Table, "from", start.Format(time.RFC3339), "to", end.Format(time.RFC3339), "rows", unread, "error", first)
	}
	return created, sink.close()
}

// newestCreateTable is the CREATE TABLE recorded in the table's newest
// snapshot, "" when no snapshot has the table.
func newestCreateTable(ctx context.Context, root, schema, table string) (string, error) {
	path, _, _, err := FindBaseline(ctx, root, schema, table, time.Now().UTC().Add(time.Minute))
	if errors.Is(err, ErrNoBaseline) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	meta, err := baseline.ReadParquetMetadataAny(ctx, path)
	return meta.CreateTableSQL, err
}

// commitKeptFill moves the staged rows beside the kept ones (commitKeptFile)
// and the record's From to start. Nothing is moved when a refresh meanwhile
// started the record again, or published a table with other columns than the
// staged rows have: the step is done again.
func commitKeptFill(ctx context.Context, root, work string, start, from time.Time, created map[string]string) (rows int64, err error) {
	defer LockKeptRows(root)()
	cov, err := baseline.ReadKeptCoverage(root)
	if err != nil {
		return 0, err
	}
	if !cov.From.Equal(from) {
		return 0, errors.New("the record of the kept rows changed meanwhile")
	}
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		return 0, err
	}
	defer ddb.Close()
	for table, was := range created {
		schema, name, _ := strings.Cut(table, ".")
		staged := filepath.Join(work, schema, name+baseline.KeptFileSuffix)
		if _, err := os.Stat(staged); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		now, err := newestCreateTable(ctx, root, schema, name)
		if err != nil {
			return rows, err
		}
		if now != was {
			return rows, fmt.Errorf("%s: the table's columns changed meanwhile", table)
		}
		dir := baseline.KeptTableDir(root, schema, name)
		file, err := keptFillName(dir, start)
		if err != nil {
			return rows, err
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return rows, err
		}
		pkFile := filepath.Join(dir, baseline.KeptPKFileName)
		if _, err := os.Stat(pkFile); errors.Is(err, fs.ErrNotExist) {
			if err := os.Rename(staged+baseline.KeptPKFileSuffix, pkFile); err != nil {
				return rows, err
			}
		}
		// The renames are for files with the old names, and the files that
		// are here got theirs with the refresh that saw each rename.
		if err := os.Remove(staged + keptRenamesSuffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return rows, err
		}
		// A file written again here is newer than the last refresh's and
		// older than the next one's, and its name sorts so.
		run := snapshotdir.Name(cov.Through) + "." + strconv.FormatInt(time.Now().UnixNano(), 10)
		n, err := commitKeptFile(ctx, ddb, staged, dir, file, run)
		if err != nil {
			return rows, fmt.Errorf("%s: %w", table, err)
		}
		rows += n
	}
	cov.From = start
	return rows, baseline.WriteKeptCoverage(root, cov)
}

// keptFillName is a name, without the suffix, for a file of rows deleted from
// start on: start's own, or, when the table has older files (the record
// started again after a gap), the second before the oldest. A name inside
// what a joined file covers, or one used before, would say the file is
// replaced or removed.
func keptFillName(dir string, start time.Time) (string, error) {
	names, err := baseline.KeptFileNames(dir)
	if err != nil {
		return "", err
	}
	removed, err := baseline.ReadKeptRemoved(dir)
	if err != nil {
		return "", err
	}
	for n := range removed {
		names = append(names, n)
	}
	name := snapshotdir.Name(start)
	for _, n := range names {
		first, ok := baseline.KeptFileStart(n)
		if ok && !first.After(start) {
			start = first.Add(-time.Second)
			name = snapshotdir.Name(start)
		}
	}
	return name, nil
}
