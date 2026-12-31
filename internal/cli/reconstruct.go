package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/ext"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/status"
)

// pkChangeSuspected reports whether a single-row lookup that found no baseline
// row is better explained by a PK-changing UPDATE than by a genuinely-absent
// row (#782). Change events are stored keyed by their before-image PK, so an
// `UPDATE pk old→new` never appears in a fetch filtered by `new`; the row still
// looks absent even though it existed. Signature: the earliest fetched event
// for the searched PK is an UPDATE or DELETE — the row was assumed to pre-exist
// that event, yet the baseline (its only legitimate origin besides an INSERT)
// has no such row. events must be sorted ascending (FetchMerged guarantees it).
func pkChangeSuspected(events []query.ResultRow) bool {
	return len(events) > 0 && events[0].EventType != event.EventInsert
}

// unsupportedPKType returns the first primary-key column whose type the
// baseline canonicalizer cannot handle, or nil when every column is supported.
// It is the pointer-shaped adapter over reconstruct.FirstUnsupportedPKType,
// which the cascade Phase-2 provider shares (#1460) so the two cannot drift on
// which columns count as a verdict.
//
// An EMPTY DataType is not a verdict. It is the PostgreSQL snapshot signature —
// metadata.WritePGSnapshot leaves both data_type and column_type empty (#533),
// and single-row reconstruct deliberately runs generically for a PG source
// (whose raw-text baseline makes every PK a string-identity match, so it never
// needs the MySQL canonicalizer). Treating it as unsupported would tell every
// PostgreSQL operator their schema is unsupported when it works. That skip
// lives in the shared helper; see its doc for the callers that must NOT use it.
func unsupportedPKType(pkMetas []metadata.ColumnMeta) *metadata.ColumnMeta {
	if c, ok := reconstruct.FirstUnsupportedPKType(pkMetas); ok {
		return &c
	}
	return nil
}

var reconstructCmd = &cobra.Command{
	Use:   "reconstruct",
	Short: "Reconstruct the state of a row at a given point in time",
	Long: `Combine a baseline Parquet snapshot with indexed binlog events to reconstruct
the exact state of a row at a target timestamp.

Requires a baseline directory or S3 location produced by "bintrail baseline".
The most recent snapshot at or before --at is automatically selected.

Events are fetched from both live MySQL partitions and any Parquet archives
auto-discovered via archive_state. Pass --no-archive to query MySQL only.
By default, a coverage gap (an hour rotated out of MySQL with no archive)
aborts the reconstruction; pass --allow-gaps to proceed with a warning.

Full-table mode reconstructs entire tables at a target point in time. Use
--tables schema.table,... to select the tables and --output for the
destination. Two output formats:

  --output-format mydumper   a mydumper-compatible dump directory (schema
                             file + chunked INSERT files + metadata). The
                             files name no database: the loader picks it
                             (mysql scratch < file, myloader -s <db>
                             -B scratch), and a mysql client with none
                             selected stops at "No database selected".
  --output-format parquet    a baseline snapshot: the same artifact
                             "bintrail baseline" produces, written under
                             --output/<timestamp>/ and discoverable as
                             the newest baseline. --output is the
                             BASELINES ROOT here, not the file destination.
                             The snapshot carries the exact binlog
                             coordinate where the next reconstruct resumes,
                             so it can anchor the one after it.

A table with no snapshot at or before --at fails the run: without a snapshot
only the rows its recorded changes touched can be written, and every other
row would be missing. Nothing is written for that table. Pass
--allow-changes-only (mydumper output only) to write those rows anyway: the
command then exits 0, and the summary, the table's schema file and a
_CHANGES_ONLY file in the output say which tables are changes only.
"bintrail baseline" does not convert such a table into a snapshot.

--output can be a folder an earlier run wrote into. Before writing anything,
the run removes from it the files it writes for the tables it names (their
schema file and data files), so that no table holds rows of the earlier run,
even one this run refuses or fails on. Files of other tables stay.

Examples:
  # Current state of a row (baseline + all binlog events up to now)
  bintrail reconstruct --index-dsn "..." --schema mydb --table orders \
    --pk 12345 --pk-columns id --baseline-dir /data/baselines

  # Full-table point-in-time dump for multiple tables
  bintrail reconstruct --index-dsn "..." \
    --tables mydb.orders,mydb.users --baseline-dir /data/baselines \
    --at "2026-04-01 15:30:00" \
    --output-format mydumper --output ./dump-at-1530

  # Refresh the baselines from the index itself: no mydumper, no source
  bintrail reconstruct --index-dsn "..." \
    --tables mydb.orders,mydb.users --baseline-dir /data/baselines \
    --output-format parquet --output /data/baselines

  # State at a past timestamp
  bintrail reconstruct --index-dsn "..." --schema mydb --table orders \
    --pk 12345 --pk-columns id --baseline-dir /data/baselines \
    --at "2026-02-15 14:30:00"

  # Full change history (one entry per binlog event)
  bintrail reconstruct --index-dsn "..." --schema mydb --table orders \
    --pk 12345 --pk-columns id --baseline-dir /data/baselines --history

  # Baseline snapshot only: no binlog replay, no --index-dsn needed
  bintrail reconstruct --schema mydb --table orders \
    --pk 12345 --pk-columns id --baseline-dir /data/baselines --baseline-only

  # Free-form DuckDB SQL against a baseline directory
  bintrail reconstruct \
    --sql "SELECT * FROM parquet_scan('/data/baselines/2026-02-28T00-00-00Z/mydb/orders.parquet') LIMIT 10"

  # S3 baseline (uses standard AWS credential chain)
  bintrail reconstruct --index-dsn "..." --schema mydb --table orders \
    --pk 12345 --pk-columns id --baseline-s3 s3://bucket/baselines`,
	RunE: runReconstruct,
}

var (
	recIndexDSN     string
	recSchema       string
	recTable        string
	recPK           string
	recPKColumns    string
	recAt           string
	recBaselineDir  string
	recBaselineS3   string
	recBaselineOnly bool
	recHistory      bool
	recSQL          string
	recFormat       string
	recNoArchive    bool
	recAllowGaps    bool

	// Full-table mydumper output mode (#187).
	recOutputFormat     string
	recAllowChangesOnly bool
	recCarryForward     bool
	recOutputDir        string
	recTables           string
	recChunkSize        string
	recParallelism      int
	recWarnEvents       int64
	recFetchBatch       int
)

func init() {
	reconstructCmd.Flags().StringVar(&recIndexDSN, "index-dsn", "", "DSN for the index MySQL database (not required with --baseline-only or --sql)")
	reconstructCmd.Flags().StringVar(&recSchema, "schema", "", "Schema (database) name")
	reconstructCmd.Flags().StringVar(&recTable, "table", "", "Table name")
	reconstructCmd.Flags().StringVar(&recPK, "pk", "", "Primary key value(s), pipe-delimited for composite PKs (e.g. 12345 or 12345|2)")
	reconstructCmd.Flags().StringVar(&recPKColumns, "pk-columns", "", "Comma-separated PK column name(s) matching --pk order (e.g. id or order_id,item_id)")
	reconstructCmd.Flags().StringVar(&recAt, "at", "", "Target timestamp for reconstruction (default: now); accepts 2006-01-02 15:04:05 (interpreted as UTC) or RFC3339 (use an explicit offset, e.g. 2006-01-02T15:04:05-05:00, for another zone); 1-second granularity")
	reconstructCmd.Flags().StringVar(&recBaselineDir, "baseline-dir", "", "Local directory of baseline Parquet snapshots produced by bintrail baseline")
	reconstructCmd.Flags().StringVar(&recBaselineS3, "baseline-s3", "", "S3 URL prefix of baseline Parquet snapshots (e.g. s3://bucket/baselines/); uses the standard AWS credential chain")
	reconstructCmd.Flags().BoolVar(&recBaselineOnly, "baseline-only", false, "Return the baseline row without applying binlog events (no --index-dsn needed)")
	reconstructCmd.Flags().BoolVar(&recHistory, "history", false, "Return all intermediate states (one entry per binlog event) instead of just the final state")
	reconstructCmd.Flags().StringVar(&recSQL, "sql", "", "Execute arbitrary DuckDB SQL and print results (bypasses --schema/table/pk/at; --baseline-dir/s3 only controls whether the httpfs extension is loaded for S3 access)")
	reconstructCmd.Flags().StringVar(&recFormat, "format", "json", "Output format: json, table, or csv")
	reconstructCmd.Flags().BoolVar(&recNoArchive, "no-archive", false, "Disable auto-routing to Parquet archives (MySQL-only event fetch)")
	reconstructCmd.Flags().BoolVar(&recAllowGaps, "allow-gaps", false, "Proceed even when the event index has missing hours in the baseline-to-target range (may produce incomplete reconstruction)")
	// Full-table mydumper mode (#187).
	reconstructCmd.Flags().StringVar(&recOutputFormat, "output-format", "", "Output format for full-table mode: 'mydumper' for a mydumper-compatible dump directory, 'parquet' for a discoverable baseline snapshot, 'psql' for one SQL file per table that psql loads (PostgreSQL sources) (default: single-row mode)")
	reconstructCmd.Flags().BoolVar(&recAllowChangesOnly, "allow-changes-only", false, "With --output-format mydumper, write a table that has no snapshot at or before --at from its recorded changes alone: only the rows those changes touched, every other row missing. Without it such a table fails the run")
	reconstructCmd.Flags().BoolVar(&recCarryForward, "carry-forward-unchanged", false, "Off by default. With --output-format parquet, publish a table that had no changes by reusing the previous snapshot's file (hard link where possible) instead of writing it again")
	AddOutputFlag(reconstructCmd, &recOutputDir, "", "Output directory for full-table mode (created if missing); with --output-format=parquet this is the baselines root and the snapshot lands in a <timestamp>/ subdirectory", OutputDirAlias)
	reconstructCmd.Flags().StringVar(&recTables, "tables", "", "Comma-separated schema.table list for full-table mode (e.g. mydb.orders,mydb.users)")
	reconstructCmd.Flags().StringVar(&recChunkSize, "chunk-size", "256MB", "Max size per SQL chunk file in full-table mode (e.g. 64MB, 1GB)")
	reconstructCmd.Flags().IntVar(&recParallelism, "parallelism", 0, "Max tables to reconstruct concurrently in full-table mode (default: runtime.NumCPU())")
	reconstructCmd.Flags().Int64Var(&recWarnEvents, "warn-event-threshold", 5_000_000, "Full-table mode: log a memory warning when a table's reconstruct window exceeds this many events (#654; this threshold is divided by --parallelism, capped to the number of --tables, so it reflects the total concurrent RAM across tables reconstructing at once, #842; 0 disables)")
	reconstructCmd.Flags().IntVar(&recFetchBatch, "fetch-batch-size", 0, "Full-table mode: number of events fetched per page when streaming a table's event window (#1097). 0 uses the built-in default (100000). Lower it to cut peak memory on a small box; raise it to cut archive round trips; with S3 archives an hour's parquet file is re-fetched about (events in that hour / this value) times, and roughly double that counting the preceding hour's file, which pruning keeps, so a value well below your peak hourly event count multiplies downloads")
	AddDuckDBTuningFlags(reconstructCmd)
	BindCommandEnv(reconstructCmd)

}

func runReconstruct(cmd *cobra.Command, args []string) error {
	start := time.Now()

	if recAllowChangesOnly && recOutputFormat != reconstruct.OutputFormatMydumper {
		return errors.New(allowChangesOnlyMisuse)
	}

	// ── --output-format mydumper mode: full-table reconstruct (#187) ───────────
	if recOutputFormat != "" {
		if recOutputFormat != reconstruct.OutputFormatMydumper && recOutputFormat != reconstruct.OutputFormatParquet && recOutputFormat != reconstruct.OutputFormatPsql {
			return fmt.Errorf("--output-format: only %q, %q and %q are supported, got %q",
				reconstruct.OutputFormatMydumper, reconstruct.OutputFormatParquet, reconstruct.OutputFormatPsql, recOutputFormat)
		}
		return runReconstructFullTable(cmd, start)
	}

	// ── --sql mode: execute arbitrary DuckDB SQL ───────────────────────────────
	if recSQL != "" {
		return runReconstructSQL(cmd, start)
	}

	// ── Validate flags ─────────────────────────────────────────────────────────
	if !cliutil.IsValidFormat(recFormat) {
		return fmt.Errorf("invalid --format %q; must be json, table, or csv", recFormat)
	}
	if recSchema == "" {
		return fmt.Errorf("--schema is required")
	}
	if recTable == "" {
		return fmt.Errorf("--table is required")
	}
	if recPK == "" {
		return fmt.Errorf("--pk is required")
	}
	if recPKColumns == "" {
		return fmt.Errorf("--pk-columns is required")
	}
	// ── Parse --at ─────────────────────────────────────────────────────────────
	// Before the location check: a missing snapshot location is reported
	// with the moment it would have to precede (#1807).
	at := time.Now().UTC()
	if recAt != "" {
		parsed, err := cliutil.ParseTime(recAt)
		if err != nil {
			return fmt.Errorf("--at: %w", err)
		}
		if parsed != nil {
			at = *parsed
		}
	}
	if recBaselineDir == "" && recBaselineS3 == "" {
		return noSnapshotLocationError(cmd, recSchema+"."+recTable, at, recBaselineOnly)
	}
	if !recBaselineOnly && recIndexDSN == "" {
		return fmt.Errorf("--index-dsn is required unless --baseline-only is set")
	}
	if recHistory && recBaselineOnly {
		return fmt.Errorf("--history and --baseline-only are mutually exclusive")
	}

	// ── Build pkFilter from --pk and --pk-columns ──────────────────────────────
	// Note: --pk uses | as the composite PK separator. Literal | in PK values
	// is not supported (strings.Split cannot honour the \| escaping convention).
	pkCols := strings.Split(recPKColumns, ",")
	pkVals := strings.Split(recPK, "|")
	if len(pkCols) != len(pkVals) {
		return fmt.Errorf("--pk has %d value(s) but --pk-columns has %d column(s); they must match",
			len(pkVals), len(pkCols))
	}
	pkFilter := make(map[string]string, len(pkCols))
	for i, col := range pkCols {
		pkFilter[strings.TrimSpace(col)] = pkVals[i]
	}

	// ── Choose baseline source ─────────────────────────────────────────────────
	baselineSrc := recBaselineDir
	if baselineSrc == "" {
		baselineSrc = recBaselineS3
	}

	// ── Find and read the baseline snapshot ────────────────────────────────────
	// The stale-fallback warning (#466) is already logged inside FindBaseline;
	// the CLI relies on that server-side log.
	baselinePath, snapshotTime, _, err := reconstruct.FindBaseline(cmd.Context(), baselineSrc, recSchema, recTable, at)
	if errors.Is(err, reconstruct.ErrNoBaseline) {
		return noSnapshotBeforeError(cmd.Context(), cmd, recSchema, recTable, at, baselineSrc, recBaselineOnly, err)
	}
	if err != nil {
		return err
	}
	slog.Debug("found baseline snapshot", "path", baselinePath, "snapshot_time", snapshotTime.UTC().Format(time.RFC3339))

	// Read baseline position metadata (binlog file/pos for MySQL, the WAL LSN
	// anchor for PG). ReadParquetMetadataAny reads S3 too — the same reader the
	// full-table path uses (fulltable.go) — so an S3 baseline populates bmeta,
	// which the old local-only read silently skipped: without it, gap detection
	// and the PG rendering-GUC warn below were disabled for every S3 baseline (#916). A
	// read failure is non-fatal — warn and proceed with a zero bmeta (gap
	// detection then reports "unavailable", the pre-#916 S3 behavior).
	var bmeta baseline.DumpMetadata
	bm, metaErr := baseline.ReadParquetMetadataAny(cmd.Context(), baselinePath)
	if metaErr != nil {
		slog.Warn("could not read baseline metadata; a TRUNCATE, DROP or RENAME is looked for by time alone, so one indexed late is not seen",
			"error", metaErr)
	} else {
		bmeta = bm
		if bmeta.BinlogFile != "" {
			slog.Debug("baseline binlog position",
				"file", bmeta.BinlogFile, "pos", bmeta.BinlogPos, "gtid", bmeta.GTIDSet)
		}
	}

	// ── Baseline-only mode ─────────────────────────────────────────────────────
	// The index is never opened here, so no declared column widths are
	// available and the fixed BINARY(n) pad-and-retry inside ReadBaselineRow
	// is structurally excluded (nil metas): pass the full-width
	// `SELECT CONCAT('0x', HEX(pk_col))` spelling (documented in
	// docs/query-and-recovery.md). Unlike the full path below, a nil row is
	// final immediately — there are no events to consult for the #782
	// PK-changing-UPDATE diagnosis.
	if recBaselineOnly {
		if err := baselineOnlyPGCheck(cmd.Context(), bmeta, metaErr, recIndexDSN, recSchema, recTable, baselinePath, connectAndCheckPGPastRead); err != nil {
			return err
		}
		baselineRow, err := reconstruct.ReadBaselineRow(cmd.Context(), baselinePath, pkFilter, nil)
		if err != nil {
			return fmt.Errorf("read baseline: %w", err)
		}
		if baselineRow == nil {
			return fmt.Errorf("no row found in baseline %q matching pk filter %v", baselinePath, pkFilter)
		}
		if err := writeReconstructOutput(baselineRow, nil, snapshotTime, at, false, recFormat, os.Stdout); err != nil {
			return err
		}
		auditReconstruct(cmd.Context(), "baseline-only", recSchema, recTable, map[string]string{
			"pk":     recPK,
			"at":     at.UTC().Format(time.RFC3339),
			"format": recFormat,
		})
		slog.Info("reconstruct complete",
			"mode", "baseline-only",
			"snapshot", snapshotTime.UTC().Format(time.RFC3339),
			"duration_ms", time.Since(start).Milliseconds())
		return nil
	}

	// ── Fetch binlog events from live MySQL + archives ────────────────────────
	// Routed through query.FetchMerged so archived events are not silently
	// missed — the single-row path previously called engine.Fetch directly
	// (#209). Strict mode (AllowGaps=false) aborts on any condition that
	// would silently degrade coverage.
	db, err := config.Connect(recIndexDSN)
	if err != nil {
		return fmt.Errorf("connect to index database: %w", err)
	}
	defer db.Close()
	if err := query.RefuseMongoDB(db, "reconstruct"); err != nil {
		return err
	}
	// On PostgreSQL the footer says where the changes after the snapshot
	// start (its LSN floor, #1596); read from the time alone, a commit that
	// raced the snapshot's start is dropped with nothing to say so.
	if metaErr != nil && query.SourceFlavor(db) == "postgres" {
		return fmt.Errorf("read baseline metadata %q: %w; on PostgreSQL it records where the changes after the snapshot start, and reading from the snapshot's time instead can drop one", baselinePath, metaErr)
	}

	// Idempotent schema migration: the query engine SELECTs
	// post-initial-schema binlog_events columns (query_text/query_hash,
	// #699); without this, single-row/--history reconstruct against a
	// pre-upgrade index 1054s while full-table mode (which already calls
	// EnsureSchema in reconstruct.ReconstructTable) self-heals.
	if err := indexer.EnsureSchema(db); err != nil {
		return indexer.WrapSchemaMigrationErr(err)
	}

	// Single-row reconstruct (and the shim's _snapshot) run generically for a
	// PostgreSQL source — there is no PG-specific gate. Scalar types INCLUDING
	// the GUC-sensitive set (timestamptz/timestamp/date/time, float4/float8,
	// bytea, interval) are proven end-to-end through the baseline↔delta fold
	// under rendering GUCs pinned identically on the baseline COPY and
	// walsender sessions (#593 slice D, pgcapture/gucpin.go,
	// TestOne_PGTypeMatrixThroughReconstructFold); container types beyond the
	// tested ones are untested through the fold, which docs/postgres.md says.
	// Nothing is printed for that. --baseline-only returns above, before the DB
	// is ever opened, so it never reaches the warn below.
	//
	// A PG baseline (one carrying an LSN anchor, read from S3 too since #916)
	// whose rendering-GUC stamp is absent (pre-pin, rendered under the server's
	// session defaults) OR different from the current pin was rendered under
	// other GUCs; on a server whose defaults differ from the pin, its
	// GUC-sensitive text will not join post-pin deltas — the merge is an exact
	// text join. Warn with the remediation. (Comparing the VALUE, not mere
	// presence, also catches a baseline produced by a binary with a different
	// pinned set.)
	if bmeta.LSN != 0 && bmeta.RenderGUCs != baseline.RenderGUCsPinned {
		slog.Warn("this baseline's rendering-GUC stamp does not match the current pin (#593) — it predates GUC pinning or was produced under a different pin; on a server whose TimeZone/DateStyle/extra_float_digits/bytea_output/IntervalStyle defaults differ from the pinned values, its GUC-sensitive text will not match newer deltas; re-run `bintrail-pg baseline` to refresh it",
			"baseline_render_gucs", bmeta.RenderGUCs)
	}

	// Refuse if a TRUNCATE/DROP/RENAME hit this table in the window: it emits
	// no row events, so folding the fetched deltas onto the baseline below
	// would silently resolve a truncated-away row as if it still existed at
	// --at (#764; same guard as the full-table path and the shim's
	// _snapshot).
	ddlWin := reconstruct.DDLWindow{Since: snapshotTime, Until: at, Anchor: reconstruct.AnchorOf(bmeta),
		Mark: reconstruct.ParseDDLMark(bmeta.DDLMark)}
	if err := reconstruct.CheckDestructiveDDL(cmd.Context(), db, recSchema, recTable, ddlWin); err != nil {
		return err
	}

	engine := query.New(db)

	// Refuse/warn on a stamped capture gap inside the window (#765): a
	// query.GapError below only catches archive-coverage gaps (rotated hours
	// with no archive); stream_state.gap_lost_at records events permanently
	// lost at the source, which no archive can fill.
	if err := reconstruct.CheckCaptureGap(cmd.Context(), db, recSchema, recTable, snapshotTime, at, recAllowGaps); err != nil {
		return err
	}
	// PostgreSQL: changes of the table the capture dropped since the
	// snapshot (a table not at REPLICA IDENTITY FULL). No override.
	if err := reconstruct.CheckPGPastRead(cmd.Context(), db, recSchema, recTable, bmeta); err != nil {
		return err
	}

	// The planner needs a database name derived from the DSN.
	var dbName string
	if cfg, parseErr := mysqldriver.ParseDSN(recIndexDSN); parseErr != nil {
		slog.Warn("could not parse DSN for query planning", "error", parseErr)
	} else {
		dbName = cfg.DBName
	}

	// PK column metadata from the schema snapshot in effect when the BASELINE
	// was taken (#1159, metadata.EpochAt — not the latest snapshot, whose
	// declared width is wrong after a PK-widening ALTER), resolved before BOTH
	// lookups that need it: the event fetch just below (which matches
	// binlog_events.pk_values) and the baseline read (whose internal retry
	// matches the Parquet column). The two want the key spelled DIFFERENTLY —
	// see reconstruct.IndexPKSpelling and ReadBaselineRow (#1155/#1157).
	pkMetas := reconstruct.ResolvePKMetasAt(db, recSchema, recTable, snapshotTime)

	// A system-versioned table's changes are stored under the key plus ROW
	// END, and its binlog carries history versions and versioned deletes:
	// look the row up under the stored spellings and read its events for
	// what they mean to the current row (#2007).
	sysVer, pkSearch, err := reconstruct.PrepareSingleRowLookup(cmd.Context(), db, recSchema, recTable, recPK,
		bmeta.CreateTableSQL, pkMetas, slices.Collect(maps.Keys(pkFilter)), snapshotTime, at)
	if err != nil {
		return err
	}

	// A nil baselineRow (this PK absent from the snapshot) is NOT resolved here:
	// it flows past the event fetch below so the "no row found" error can be
	// told apart from a PK-changing UPDATE that stored the row under a
	// different (before-image) PK (#782).
	if err := reconstruct.CheckUntypedMariaDBFixedPK(cmd.Context(), baselinePath, pkFilter, pkMetas); err != nil {
		return err
	}
	baselineRow, err := reconstruct.ReadBaselineRow(cmd.Context(), baselinePath, pkFilter, pkMetas)
	if err != nil {
		return fmt.Errorf("read baseline: %w", err)
	}

	deltaSince, deltaFrom, deltaProven, err := reconstruct.PGDeltaWindow(bmeta, snapshotTime)
	if err != nil {
		return fmt.Errorf("reconstruct %s.%s: %w", recSchema, recTable, err)
	}
	opts := query.Options{
		Schema: recSchema,
		Table:  recTable,
		// A fixed BINARY(n) key is stored in pk_values with its trailing 0x00
		// padding stripped and its hex uppercased, so the full-width or
		// lowercase spelling an operator can legitimately produce
		// (`SELECT CONCAT('0x', HEX(k))`) matches NO event. Left uncorrected
		// that is silent and wrong rather than loud: the baseline lookup above
		// resolves such a key, the fetch returns zero events, and ApplyAt then
		// renders baseline-era state as the state at --at.
		PKValues: pkSearch,
		Since:    &deltaSince,
		// PostgreSQL: from the snapshot's LSN floor, not its time (#1596).
		SincePos: deltaFrom,
		Until:    &at,
	}
	if deltaProven {
		opts = opts.SinceProven()
	}
	if sysVer != nil {
		sysVer.ExpandKey(&opts)
	}
	duckTuning, err := DuckDBTuningFromFlags(cmd)
	if err != nil {
		return err
	}
	// FetchEventsAtomic (not a plain query.FetchMerged) cuts the `--at` upper
	// bound at the transaction boundary, not the row: a multi-statement
	// transaction straddling `at` is excluded whole rather than half-applied
	// (#783).
	events, _, err := reconstruct.FetchEventsAtomic(cmd.Context(), db, engine, query.FetchMergedOptions{
		Opts:           opts,
		DBName:         dbName,
		NoArchive:      recNoArchive,
		AllowGaps:      recAllowGaps,
		ArchiveFetcher: TunedArchiveFetcher(duckTuning),
	}, at)
	if err != nil {
		// Surface CLI hints only at the CLI layer; the library types
		// (query.GapError, query.SourceEmptyError) stay command-neutral.
		var gapErr *query.GapError
		if errors.As(err, &gapErr) {
			// The rebuilt-index case (archive_state empty, hours rotated out of
			// MySQL) also lands here; name the non-lossy remedy before the
			// lossy one (#961).
			return fmt.Errorf("%w; gap detection reads archive_state, so a rebuilt index reports already-archived hours as gaps too; if archives exist in storage, run `bintrail archive reconcile --repair --index-dsn ... --archive-s3 s3://...` (or --archive-dir) to repopulate archive_state and retry, or pass --allow-gaps to proceed with an incomplete reconstruction", err)
		}
		var emptyErr *query.SourceEmptyError
		if errors.As(err, &emptyErr) {
			return fmt.Errorf("%w; "+sourceEmptyHint, err)
		}
		return fmt.Errorf("fetch binlog events: %w", err)
	}
	slog.Debug("fetched binlog events", "count", len(events))
	// Rows a build before #3467 stored for a column of an extension type, and
	// a table capture leaves out now (its rows stop at the ALTER).
	if err := reconstruct.CheckExtensionTypeRows(cmd.Context(), db, recSchema, recTable, events, "the row is not reconstructed"); err != nil {
		return err
	}
	if err := reconstruct.CheckLeftOutNow(cmd.Context(), db, recSchema, recTable, "the row is not reconstructed"); err != nil {
		return err
	}
	if sysVer != nil {
		if events, err = sysVer.Normalize(events); err != nil {
			return err
		}
	}
	// ENUM/SET ordinals → labels (#476), each delta decoded with the
	// snapshot in effect at its event time (#475). No latest-resolver
	// fallback here: if the epoch lookup fails, ordinals pass through
	// raw — the pre-#476 CLI output.
	reconstruct.MapEventEnumLabels(db, nil, recSchema, recTable, events)
	// BLOB/TEXT columns are stored base64-encoded; decode them on the deltas
	// before the ApplyAt/BuildHistory fold so the output carries the real value,
	// not its base64 text (#666). Baseline rows are read raw and untouched.
	reconstruct.DecodeEventBinaries(db, recSchema, recTable, events)
	// Changes from before the snapshot (read from a PostgreSQL floor) go into
	// its row; what follows sees only the changes after it. The gap check
	// below keeps every fetched event: the first one is its evidence.
	fetched := events
	if baselineRow, events, err = reconstruct.FoldBeforeSnapshot(baselineRow, events, snapshotTime, pkMetas); err != nil {
		return err
	}

	// No baseline row for this PK (the fixed BINARY(n) pad-and-retry already
	// ran inside ReadBaselineRow). Refuse — but tell a genuinely-absent
	// row apart from one whose existence traces to a PK-changing UPDATE the
	// change map can't fold (#782): such an UPDATE is stored under its
	// BEFORE-image PK, so a fetch by the (new) searched PK never retrieves it
	// and the row looks absent. The earliest fetched event for the PK is the
	// tell (see pkChangeSuspected).
	if baselineRow == nil {
		// The PK-changing-UPDATE explanation below presumes the lookup itself
		// was capable of resolving this key. When the PK type is outside the
		// baseline canonicalizer's set, the lookup could never have matched, so
		// blaming a schema event that may never have happened sends the
		// operator after a remedy (re-run `bintrail baseline`) that cannot
		// help. Report the same reason `verify` reports (#1155), through the
		// shared discriminator (#1198): unsupportedPKType never flags an empty
		// DataType today, but if that ever changes the PG-shaped column gets
		// the honest wrong-path verdict instead of `has type ""` blame.
		if c := unsupportedPKType(pkMetas); c != nil {
			return fmt.Errorf(
				"reconstruct: no baseline row for %s.%s pk %q: %s, "+
					"so this row cannot be located in the snapshot regardless of whether it exists",
				recSchema, recTable, recPK, reconstruct.PKTypeGateReason(*c, "reconstruct", "reconstruct"))
		}
		if pkChangeSuspected(events) {
			return fmt.Errorf(
				"reconstruct: no baseline row for %s.%s pk %q, yet the earliest indexed event for it is not an INSERT: "+
					"a PK-changing UPDATE in the window likely brought this PK into existence under a different before-image key. "+
					"reconstruct folds events by the before-image primary key and cannot follow an UPDATE into its new key, so this "+
					"row cannot be resolved. Re-run `bintrail baseline` to capture a snapshot at or after the PK change, then reconstruct from there",
				recSchema, recTable, recPK)
		}
		return fmt.Errorf("no row found in baseline %q matching pk filter %v", baselinePath, pkFilter)
	}

	// Warn if there is a gap between the baseline position and the first indexed
	// event — events in that gap are missing from the reconstruction. The
	// comparable anchor is flavor-dependent (#593): PostgreSQL baselines carry
	// the numeric WAL LSN delta-replay floor (baseline.MetaKeyLSN — an
	// INCLUSIVE lower bound, corrected by #771 to be the replication slot's
	// own confirmed_flush_lsn/restart_lsn rather than the snapshot's live
	// pg_current_wal_lsn(); see MetaKeyLSN's doc comment); MySQL/MariaDB on
	// binlog file+pos. PG LSN TEXT ("0/1A2B3C4") is NOT lexically ordered, so
	// the binlog_file column must never be compared for a PG source — see
	// reconstruct.GapDetected and resolveGapCheck. NOTE: single-row reconstruct
	// (and the shim's _snapshot) DO run for a PG source today;
	// full-table reconstruct runs for PG to Parquet only (#1596). The
	// remaining slice-D GA hardening is end-to-end type-fidelity validation and
	// pinning the baseline COPY vs pgoutput rendering GUCs so their text agrees;
	// it must honor "replay at/after the floor", not "strictly after the
	// snapshot's live LSN".
	if len(fetched) > 0 {
		first := fetched[0]
		flavor, lineageGuard, anchorPresent, eventPosMissing := resolveGapCheck(
			query.SourceFlavor(db), bmeta, first.BinlogFile, first.StartPos)
		if lineageGuard {
			slog.Warn("source flavor unknown but baseline carries an LSN anchor — treating source as postgres for gap detection (LSN text is never compared lexically)",
				"baseline_lsn", bmeta.LSN)
		}
		switch {
		case !anchorPresent && flavor == "postgres":
			// The permanent steady state for every PG baseline until the
			// LSN-writing producer ships (#593 slice C): the reconstruction may
			// contain an undetectable hole, which deserves the same visibility
			// as the #318 missing-event-position warn below — not an INFO line
			// invisible at --log-level warn. No remediation command exists yet
			// ("bintrail baseline" is the MySQL/mydumper pipeline), so the
			// message must not recommend one.
			slog.Warn("gap detection unavailable — this baseline predates LSN anchoring (no bintrail.baseline_lsn metadata); a gap between the baseline and the first indexed event would go undetected",
				"flavor", flavor)
		case !anchorPresent:
			slog.Info("gap detection skipped — baseline lacks position metadata; consider re-running 'bintrail baseline' to embed position data",
				"flavor", flavor)
		case eventPosMissing:
			// A first event with no comparable position — NULL binlog_file
			// (MySQL) or a zero LSN (PostgreSQL; 0 is not a valid WAL position)
			// — skips the gap check rather than silently degrade to "no gap".
			// See dbtrail/bintrail#318.
			slog.Warn("gap detection skipped — first indexed event lacks position metadata",
				"event_id", first.EventID,
				"baseline_file", bmeta.BinlogFile,
				"baseline_pos", bmeta.BinlogPos,
				"baseline_lsn", bmeta.LSN,
				"flavor", flavor)
		default:
			// Both anchors are present. The per-table first event alone
			// cannot decide the question — on a healthy run it is EXPECTED
			// to sit past the anchor (it is simply the table's next write),
			// so file/pos ordering alone cries wolf (#1163). The index's
			// earliest surviving event is the evidence that can: at-or-before
			// the anchor proves capture was already running when the baseline
			// was taken. See reconstruct.DecideBaselineGap.
			start, startOK := query.CoverageStart(db, flavor)
			// What the index records of this table entering capture (#2862):
			// read for a PostgreSQL source only.
			entry := reconstruct.TableCaptureEntry(db, flavor, bmeta, recSchema, recTable)
			// Where capture started (#3613): for a MySQL or MariaDB source the
			// proof a fresh install has, where the oldest event cannot give one.
			var hist reconstruct.CaptureHistory
			if flavor != "postgres" {
				hist = reconstruct.ReadCaptureHistory(cmd.Context(), db, dbName)
			}
			verdict, why := reconstruct.DecideBaselineGapWithHistory(flavor, bmeta, first, start, startOK, entry, hist)
			switch verdict {
			case reconstruct.GapVerdictLateEntry:
				msg, args := reconstruct.LateEntryWarning(entry, bmeta, first)
				slog.Warn(msg, args...)
			case reconstruct.GapVerdictUnproven:
				args := []any{"baseline_file", bmeta.BinlogFile,
					"baseline_pos", bmeta.BinlogPos,
					"baseline_lsn", bmeta.LSN,
					"first_event_file", first.BinlogFile,
					"first_event_pos", first.StartPos,
					"oldest_indexed_file", start.BinlogFile,
					"oldest_indexed_pos", start.StartPos,
					"oldest_indexed_known", startOK,
					"flavor", flavor}
				if why != "" {
					args = append(args, "reason", why)
				}
				slog.Warn("possible gap between baseline and first indexed event — the index's earliest surviving event also starts past the baseline anchor, so coverage of the window between them cannot be proven (capture may have started after the baseline, or older events may have been rotated out)",
					args...)
			}
		}
	}

	// ── Reconstruct and format output ──────────────────────────────────────────
	// The fold takes the row's changes in binary log order where that can be
	// established (#2156); `events` stays as fetched for the counts below.
	ordered, order := reconstruct.EventsInBinlogOrder(events, at, query.BinlogOrderProof(cmd.Context(), db))
	if warn := order.Warning(); warn != "" {
		slog.Warn("reconstruct: " + warn)
	}
	if note := order.Note(); note != "" {
		slog.Info("reconstruct: " + note)
	}
	if warn := reconstruct.PastCutWarning(order, recAt != ""); warn != "" {
		slog.Warn("reconstruct: " + warn)
	}
	// An ALTER in the window that narrowed a column's character set wrote '?'
	// for what the new set cannot hold, with no row event (#2750): refuse the
	// row when a value it carries from before that ALTER lost a character,
	// in --history too (its last entry is the row at --at).
	narrowings, err := reconstruct.FindCharsetNarrowings(cmd.Context(), db, recSchema, recTable, ddlWin)
	if err != nil {
		return err
	}
	for _, note := range narrowings.Notes() {
		slog.Warn("reconstruct: "+note, "schema", recSchema, "table", recTable)
	}
	if err := narrowings.CheckFold(baselineRow, ordered, at); err != nil {
		return err
	}
	if err := writeReconstructOutput(baselineRow, ordered, snapshotTime, at, recHistory, recFormat, os.Stdout); err != nil {
		return err
	}

	mode := "row"
	if recHistory {
		mode = "history"
	}
	auditReconstruct(cmd.Context(), mode, recSchema, recTable, map[string]string{
		"pk":     recPK,
		"at":     at.UTC().Format(time.RFC3339),
		"events": strconv.Itoa(len(events)),
		"format": recFormat,
	})

	slog.Info("reconstruct complete",
		"schema", recSchema, "table", recTable, "pk", recPK,
		"at", at.UTC().Format(time.RFC3339),
		"snapshot", snapshotTime.UTC().Format(time.RFC3339),
		"events_applied", len(events),
		"duration_ms", time.Since(start).Milliseconds())
	if len(events) == 0 {
		if cfg, err := mysqldriver.ParseDSN(recIndexDSN); err == nil {
			HintSiblingIndexes(cmd.Context(), db, cfg.DBName, os.Stderr)
		}
	}
	return nil
}

// runReconstructSQL handles the --sql mode.
func runReconstructSQL(cmd *cobra.Command, start time.Time) error {
	if !cliutil.IsValidFormat(recFormat) {
		return fmt.Errorf("invalid --format %q; must be json, table, or csv", recFormat)
	}
	source := recBaselineDir
	if source == "" {
		source = recBaselineS3
	}
	results, cols, err := reconstruct.ExecSQL(cmd.Context(), source, recSQL)
	if err != nil {
		return err
	}
	switch recFormat {
	case "json":
		if err := reconstruct.WriteSQLResultsJSON(results, os.Stdout); err != nil {
			return err
		}
	case "csv":
		if err := reconstruct.WriteSQLResultsCSV(results, cols, os.Stdout); err != nil {
			return err
		}
	default:
		if err := reconstruct.WriteSQLResultsTable(results, cols, os.Stdout); err != nil {
			return err
		}
	}
	auditReconstruct(cmd.Context(), "sql", recSchema, recTable, map[string]string{
		"rows":   strconv.Itoa(len(results)),
		"format": recFormat,
	})

	slog.Info("reconstruct SQL complete",
		"rows", len(results),
		"duration_ms", time.Since(start).Milliseconds())
	return nil
}

// writeReconstructOutput formats the reconstructed state (or history) to w.
func writeReconstructOutput(baselineRow map[string]any, events []query.ResultRow, snapshotTime, at time.Time, history bool, format string, w io.Writer) error {
	if history {
		entries, err := reconstruct.BuildHistory(baselineRow, snapshotTime, events, at)
		if err != nil {
			return err
		}
		switch format {
		case "json":
			return reconstruct.WriteHistoryJSON(entries, w)
		case "csv":
			return reconstruct.WriteHistoryCSV(entries, w)
		default:
			return reconstruct.WriteHistoryTable(entries, w)
		}
	}
	state, err := reconstruct.ApplyAt(baselineRow, events, at)
	if err != nil {
		return err
	}
	switch format {
	case "json":
		return reconstruct.WriteStateJSON(state, w)
	case "csv":
		return reconstruct.WriteStateCSV(state, w)
	default:
		return reconstruct.WriteStateTable(state, w)
	}
}

// runReconstructFullTable handles --output-format mydumper. It validates
// flag combinations, builds a FullTableConfig, invokes
// reconstruct.ReconstructTables, and prints a one-line summary per table.
func runReconstructFullTable(cmd *cobra.Command, start time.Time) error {
	// ── Validate incompatible flags ────────────────────────────────────────
	if recPK != "" || recPKColumns != "" {
		return fmt.Errorf("full-table mode is incompatible with --pk / --pk-columns (full-table mode reconstructs every row)")
	}
	if recHistory {
		return fmt.Errorf("full-table mode is incompatible with --history")
	}
	if recBaselineOnly {
		return fmt.Errorf("full-table mode is incompatible with --baseline-only")
	}
	if recSQL != "" {
		return fmt.Errorf("full-table mode is incompatible with --sql")
	}
	if recSchema != "" || recTable != "" {
		return fmt.Errorf("full-table mode uses --tables for schema.table selection, not --schema/--table")
	}

	// ── Validate required flags ────────────────────────────────────────────
	if recTables == "" {
		return fmt.Errorf("--tables is required in full-table mode (e.g. --tables mydb.orders,mydb.users)")
	}
	if recOutputDir == "" {
		return fmt.Errorf("--output is required in full-table mode")
	}
	if recIndexDSN == "" {
		return fmt.Errorf("--index-dsn is required in full-table mode")
	}

	// ── Parse --at ─────────────────────────────────────────────────────────
	at := time.Now().UTC()
	explicitAt := false // a past --at bounds the renumbering check (#2182)
	if recAt != "" {
		parsed, err := cliutil.ParseTime(recAt)
		if err != nil {
			return fmt.Errorf("--at: %w", err)
		}
		if parsed != nil {
			at, explicitAt = *parsed, true
		}
	}
	if recBaselineDir == "" && recBaselineS3 == "" {
		return noSnapshotLocationError(cmd, recTables, at, false)
	}

	// ── Parse --chunk-size ─────────────────────────────────────────────────
	chunkSize, err := cliutil.ParseByteSize(recChunkSize)
	if err != nil {
		return fmt.Errorf("--chunk-size: %w", err)
	}
	if recFetchBatch < 0 {
		return fmt.Errorf("--fetch-batch-size must be >= 0 (0 uses the default)")
	}
	if recWarnEvents < 0 {
		return fmt.Errorf("--warn-event-threshold must be >= 0 (0 disables)")
	}

	// ── Parse --tables (comma-separated schema.table list) ────────────────
	// De-duplicated: a repeated entry would run two concurrent writers over
	// the same chunk/schema filenames, and with the #1162 error-path discard
	// one copy failing would unlink the files its twin just wrote.
	tables := dedupePreservingOrder(splitAndTrim(recTables, ","))
	if len(tables) == 0 {
		return fmt.Errorf("--tables: no entries after trimming")
	}
	for _, entry := range tables {
		if !strings.Contains(entry, ".") {
			return fmt.Errorf("--tables entry %q must be schema.table", entry)
		}
	}

	// ── Pick baseline source (local dir takes precedence) ─────────────────
	baselineSrc := recBaselineDir
	if baselineSrc == "" {
		baselineSrc = recBaselineS3
	}

	duckTuning, err := DuckDBTuningFromFlags(cmd)
	if err != nil {
		return err
	}

	// ── Run ────────────────────────────────────────────────────────────────
	cfg := reconstruct.FullTableConfig{
		IndexDSN:     recIndexDSN,
		BaselineSrc:  baselineSrc,
		Tables:       tables,
		At:           at,
		ExplicitAt:   explicitAt,
		OutputDir:    recOutputDir,
		OutputFormat: recOutputFormat,
		// Opt-in here too, and for the same reason the daemon needs its own
		// flag: this command can publish a discoverable snapshot (#1169), so
		// without it the one surface an operator drives by hand is the one
		// that can never reuse a file.
		CarryForwardUnchanged: recCarryForward,
		AllowChangesOnly:      recAllowChangesOnly,
		ChunkSize:             chunkSize,
		Parallelism:           recParallelism,
		AllowGaps:             recAllowGaps,
		WarnEventThreshold:    recWarnEvents,
		FetchBatchSize:        recFetchBatch,
		ArchiveFetcher:        TunedArchiveFetcher(duckTuning),
		// Same resolved --ultrafast/--duckdb-* budget as ArchiveFetcher above,
		// but for the merge/baseline DuckDB sessions ReconstructTables opens
		// directly (#842) — those previously ignored these flags entirely and
		// defaulted to ~80% of host RAM regardless of what the operator set.
		DuckDBTuning: duckTuning,
	}
	reports, _, err := reconstructTablesDetailed(cmd.Context(), cfg)
	if err != nil {
		return fullTableError(cmd.Context(), cmd, err, baselineSrc)
	}

	// ── Summary ────────────────────────────────────────────────────────────
	var totalRows, totalEvents int64
	for _, rep := range reports {
		totalRows += rep.BaselineRows + rep.UpdatesApplied + rep.InsertsEmitted
		totalEvents += rep.EventsApplied
		level, msg := tableSummary(rep)
		slog.Log(cmd.Context(), level, msg,
			"schema", rep.Schema, "table", rep.Table,
			"baseline_rows", rep.BaselineRows,
			"updates_applied", rep.UpdatesApplied,
			"inserts_emitted", rep.InsertsEmitted,
			"deletes_skipped", rep.DeletesSkipped,
			"events_applied", rep.EventsApplied,
			"files", len(rep.Files),
			"duration_ms", rep.Duration.Milliseconds())
	}
	// One event per reconstructed TABLE, not one per run: the audit trail's
	// unit is "who read which table's historical rows", and a --tables run
	// materializes each of them in full.
	for _, rep := range reports {
		detail := map[string]string{
			"at":            recAt,
			"rows":          strconv.FormatInt(rep.BaselineRows+rep.UpdatesApplied+rep.InsertsEmitted, 10),
			"events":        strconv.FormatInt(rep.EventsApplied, 10),
			"output_dir":    recOutputDir,
			"output_format": recOutputFormat,
		}
		if rep.BinlogOnly {
			detail["changes_only"] = "true"
		}
		auditReconstruct(cmd.Context(), "full-table", rep.Schema, rep.Table, detail)
	}

	closing := []any{
		"tables", len(reports),
		"total_rows", totalRows,
		"total_events_applied", totalEvents,
		"output_dir", recOutputDir,
		"duration_ms", time.Since(start).Milliseconds(),
	}
	// Listed on the last line too: it is the line a reader of a long run
	// sees, and the per-table lines above it may have scrolled away.
	if names := changesOnlyTables(reports); len(names) > 0 {
		closing = append(closing, "changes_only_tables", strings.Join(names, ","))
	}
	slog.Info("full-table reconstruct complete", closing...)
	return nil
}

// reconstructTablesDetailed is the engine behind a seam, so a test can hand
// the command a set of reports and failures without an index.
var reconstructTablesDetailed = reconstruct.ReconstructTablesDetailed

// allowChangesOnlyMisuse refuses --allow-changes-only outside the one mode it
// changes. Accepted in silence elsewhere, it would read as honored.
const allowChangesOnlyMisuse = "--allow-changes-only applies only to --output-format mydumper. " +
	"No other mode writes a row or a table from recorded changes alone"

// changesOnlySummaryMsg is the per-table summary line of a table written with
// --allow-changes-only in place of "table dump complete".
const changesOnlySummaryMsg = "table dump holds changes only: a row that no recorded change touched is missing"

// tableSummary is the level and message of a table's summary line. A table
// written from its recorded changes alone is not reported as a complete dump.
func tableSummary(rep *reconstruct.TableReport) (slog.Level, string) {
	if rep.BinlogOnly {
		return slog.LevelWarn, changesOnlySummaryMsg
	}
	return slog.LevelInfo, "table dump complete"
}

// changesOnlyTables is the sorted schema.table names of the reports written
// from recorded changes alone.
func changesOnlyTables(reports []*reconstruct.TableReport) []string {
	var names []string
	for _, rep := range reports {
		if rep.BinlogOnly {
			names = append(names, rep.Schema+"."+rep.Table)
		}
	}
	slices.Sort(names)
	return names
}

// fullTableRefusal is a failed full-table run worded by the command, with the
// engine's error still reachable (errors.Is, errors.As).
type fullTableRefusal struct {
	msg string
	err error
}

func (e *fullTableRefusal) Error() string { return e.msg }
func (e *fullTableRefusal) Unwrap() error { return e.err }

// fullTableError words a failed full-table run. A table refused because it
// has no snapshot (reconstruct.ChangesOnlyError, no --allow-changes-only)
// gets one line: the table, said once, what its output would have held, why
// the location had no snapshot for it, and the flag. Every other failure
// keeps the engine's words. One line per failure, so a run with a single
// refused table reads as one line, in the text form and inside the JSON one.
func fullTableError(ctx context.Context, cmd *cobra.Command, err error, location string) error {
	// Same CLI-layer hint as single-row reconstruct (the %w chain survives
	// ReconstructTables' errors.Join, so errors.As still unwraps the library
	// type).
	hint := ""
	var emptyErr *query.SourceEmptyError
	if errors.As(err, &emptyErr) {
		hint = "; " + sourceEmptyHint
	}
	refused, rest := reconstruct.SplitChangesOnly(err)
	if len(refused) == 0 {
		return fmt.Errorf("full-table reconstruct: %w"+hint, err)
	}
	var lines []string
	for _, e := range refused {
		lines = append(lines, changesOnlyAdvice(ctx, cmd, e, location))
	}
	slices.Sort(lines)
	for _, e := range rest {
		lines = append(lines, e.Error())
	}
	return &fullTableRefusal{msg: "full-table reconstruct: " + strings.Join(lines, "\n") + hint, err: err}
}

// changesOnlyAdvice is the line for one refused table.
func changesOnlyAdvice(ctx context.Context, cmd *cobra.Command, e *reconstruct.ChangesOnlyError, location string) string {
	name := e.Schema + "." + e.Table
	why, cause := noSnapshotWhy(ctx, cmd, e.Schema, e.Table, e.At, location)
	if cause == noSnapshotUnreadable {
		// No flag and no date of a CREATE: both are advice for a table that
		// has no snapshot, and this one may have one.
		return fmt.Sprintf("%s: no snapshot that could be read was found at or before %s to start it from, "+
			"so nothing was written for it. %s", name, e.At.UTC().Format(time.RFC3339), why)
	}
	var b strings.Builder
	b.WriteString(name + ": " + e.Error() + ". " + why + ". ")
	// The engine's own lookup found no snapshot, so the flag is still what
	// writes the table. What is said here is what the listing could not
	// tell, so that the flag is not added on a guess.
	switch cause {
	case noSnapshotListingFailed:
		b.WriteString("Why there is none is not known, because the location could not be listed. Find that out before adding the flag. ")
	case noSnapshotNotAccepted:
		b.WriteString("Why there is none is not known: the location shows a snapshot of it from at or before that moment, " +
			"and the lookup did not use it. Find that out before adding the flag. ")
	}
	if !e.CreateRecordedAt.IsZero() {
		fmt.Fprintf(&b, "If %s did not exist before %s, when the index recorded the newest CREATE TABLE for it, "+
			"and every change since then is still recorded, those rows are the whole table; the statement alone proves neither. ",
			name, e.CreateRecordedAt.UTC().Format(time.RFC3339))
	}
	b.WriteString("To write only those rows anyway, add --allow-changes-only; the summary then reports the table as changes only")
	return b.String()
}

// auditReconstruct reports a completed point-in-time reconstruction to the
// audit seam. reconstruct reads a baseline snapshot's row images and folds
// binlog deltas onto them — historical data access in the same class as
// query/shim time-travel, which is exactly what ext/audit.go's contract
// names. ext.Record is a no-op unless an embedding distribution installed a
// sink, and it cannot fail the command (see ext/audit.go).
//
// mode distinguishes the five shapes the one command serves: "row"
// (single-row AS OF), "history" (--history), "baseline-only"
// (--baseline-only: the raw baseline row, no deltas applied — it prints a
// row image straight out of the Parquet snapshot, so it is audited like
// the others; it was the unaudited fifth mode of #1123), "full-table"
// (--output-format mydumper) and "sql" (--sql, a direct read of the
// baseline Parquet).
// reconstruct has no --profile flag, so the actor carries no RBAC profile.
func auditReconstruct(ctx context.Context, mode, schema, table string, detail map[string]string) {
	if detail == nil {
		detail = map[string]string{}
	}
	detail["mode"] = mode
	ext.Record(ctx, ext.AuditEvent{
		Surface: "cli",
		Action:  "reconstruct.run",
		Actor:   ext.ProcessActor(""),
		Schema:  schema,
		Table:   table,
		Detail:  detail,
	})
}

// dedupePreservingOrder drops repeated entries, keeping the first occurrence's
// position. Used on the --tables list: ReconstructTables spawns one writer per
// entry into a shared output dir, so duplicates race on the same filenames.
func dedupePreservingOrder(entries []string) []string {
	seen := make(map[string]struct{}, len(entries))
	out := entries[:0]
	for _, e := range entries {
		if _, dup := seen[e]; dup {
			continue
		}
		seen[e] = struct{}{}
		out = append(out, e)
	}
	return out
}

// splitAndTrim splits s on sep and strips whitespace from each entry,
// dropping empty results.
func splitAndTrim(s, sep string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, sep)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

// resolveGapCheck computes the flavor-dependent decisions of runReconstruct's
// baseline↔first-event gap check. effectiveFlavor is what
// reconstruct.GapDetected must be called with; lineageGuard reports that the
// stream_state flavor read came back empty while the baseline carries an LSN
// anchor — the baseline itself proves a PostgreSQL lineage, so PG semantics
// are forced rather than ever falling through to the MySQL lexical compare on
// LSN text (that path being unreachable today only because PG baselines leave
// BinlogFile empty is a convention, not an invariant — this guard makes it
// structural, #593). anchorPresent reports whether the baseline has a
// comparable anchor for its flavor (binlog file vs LSN); eventPosMissing
// whether the first event lacks one (NULL binlog_file for MySQL; a zero
// StartPos for PG — 0 is not a valid WAL position).
func resolveGapCheck(flavor string, bmeta baseline.DumpMetadata, firstFile string, firstStartPos uint64) (effectiveFlavor string, lineageGuard, anchorPresent, eventPosMissing bool) {
	if flavor == "" && bmeta.LSN != 0 {
		flavor = "postgres"
		lineageGuard = true
	}
	anchorPresent = bmeta.BinlogFile != ""
	eventPosMissing = firstFile == ""
	if flavor == "postgres" {
		anchorPresent = bmeta.LSN != 0
		eventPosMissing = firstStartPos == 0
	}
	return flavor, lineageGuard, anchorPresent, eventPosMissing
}

// ── no snapshot (#1807) ──────────────────────────────────────────────────────
//
// reconstruct can only start from a snapshot taken at or before the moment
// asked for; the replay runs forward from there. The refusals below say so,
// with the table and the moment filled in, because the one-line versions
// they replace named only flags, and a person who then took a snapshot now
// got the same refusal again for any earlier moment. The flags stay named:
// they are how the location is given, and the CLI keeps calling snapshots
// baselines (#1793 is the separate question of renaming the flags).

// snapshotCommand is the command that writes snapshots, named after the root
// command: bintrail-pg has its own baseline command. The core's root is
// always "bintrail", so a build that embeds it under another binary name
// still prints "bintrail baseline".
func snapshotCommand(cmd *cobra.Command) string {
	root := "bintrail"
	if cmd != nil && cmd.HasParent() {
		root = cmd.Root().Name()
	}
	return root + " baseline"
}

// needsSnapshot is the opening every no-snapshot refusal shares: which
// snapshot, and what the mode does with it. --baseline-only does not replay.
func needsSnapshot(tables string, at time.Time, baselineOnly bool) string {
	what := "reconstruct needs a snapshot of %s taken at or before %s: " +
		"it starts from that snapshot and replays the changes recorded after it."
	if baselineOnly {
		what = "reconstruct --baseline-only needs a snapshot of %s taken at or before %s: " +
			"it reads the row as that snapshot holds it."
	}
	return fmt.Sprintf(what, strings.ReplaceAll(tables, ",", ", "), at.UTC().Format(time.RFC3339))
}

func noSnapshotLocationError(cmd *cobra.Command, tables string, at time.Time, baselineOnly bool) error {
	return fmt.Errorf("%s No snapshot location was given: set --baseline-dir (a folder) "+
		"or --baseline-s3 (an s3:// URL) to where `%s` wrote its snapshots",
		needsSnapshot(tables, at, baselineOnly), snapshotCommand(cmd))
}

// noSnapshotError keeps the lookup's error reachable (errors.Is on
// reconstruct.ErrNoBaseline) under a message that says what to do.
type noSnapshotError struct {
	msg string
	err error
}

func (e *noSnapshotError) Error() string { return e.msg }
func (e *noSnapshotError) Unwrap() error { return e.err }

// listSnapshots lists a snapshot location, with the snapshot folders it could
// not read; a variable so a test can make the listing fail.
var listSnapshots = reconstruct.ListBaselinesUnreadable

// baselineOnlyPGCheck is the PostgreSQL check of `reconstruct --baseline-only`
// (reconstruct.CheckPGPastRead): a table whose capture dropped changes since
// its rows were read is refused. It is a recovery path that needs no index,
// so it never fails for the index: with none given, one that cannot be
// reached, a record that cannot be read, or a footer that cannot be read
// (which leaves no way to tell a PostgreSQL snapshot), it says the snapshot
// was not checked and the read goes on. A snapshot with no WAL floor is not
// a PostgreSQL one, and is not asked about.
func baselineOnlyPGCheck(ctx context.Context, md baseline.DumpMetadata, metaErr error, indexDSN, schema, table, path string,
	check func(ctx context.Context, indexDSN, schema, table string, md baseline.DumpMetadata) error) error {
	notChecked := func(why string, args ...any) {
		slog.Warn("the snapshot was not checked against the capture's record of dropped changes ("+why+"): a PostgreSQL table that is not at REPLICA IDENTITY FULL can be older here than the snapshot's time says",
			append([]any{"schema", schema, "table", table, "snapshot", path}, args...)...)
	}
	switch {
	case metaErr != nil:
		// Nothing says this is a PostgreSQL snapshot: said without naming
		// what only PostgreSQL has.
		slog.Warn("the snapshot's footer could not be read, so it was not checked against the capture's record of dropped or lost changes",
			"schema", schema, "table", table, "snapshot", path, "error", metaErr)
		return nil
	case md.LSN == 0:
		return nil
	case indexDSN == "":
		notChecked("no --index-dsn")
		return nil
	}
	err := check(ctx, indexDSN, schema, table, md)
	switch {
	case errors.Is(err, reconstruct.ErrPGPastReadNotCovered):
		return err
	case errors.Is(err, errPGIndexNotChecked):
		_, why, _ := strings.Cut(err.Error(), ": ")
		notChecked(why)
	case err != nil:
		notChecked("the index could not be read", "error", err)
	}
	return nil
}

// connectAndCheckPGPastRead is baselineOnlyPGCheck's check against the index.
//
// The index must be this PostgreSQL capture's: CheckPGPastRead asks nothing
// of another (a MySQL source's index on the same server, a database with no
// capture state), and would answer covered. And the record of lost events
// must be readable here, since this path runs no capture-gap check of its
// own. Either missing is errPGIndexNotChecked, with why.
func connectAndCheckPGPastRead(ctx context.Context, indexDSN, schema, table string, md baseline.DumpMetadata) error {
	db, err := config.Connect(indexDSN)
	if err != nil {
		return fmt.Errorf("connect to index: %w", err)
	}
	defer db.Close()
	if flavor, _ := query.SourceFlavorDetail(db); flavor != "postgres" {
		return fmt.Errorf("%w: the index given is not this PostgreSQL capture's", errPGIndexNotChecked)
	}
	st, err := status.LoadStreamState(ctx, db)
	switch {
	case err != nil:
		return fmt.Errorf("read the capture's state: %w", err)
	case st == nil || !st.GapColumnsPresent:
		return fmt.Errorf("%w: the index does not record lost events", errPGIndexNotChecked)
	}
	return reconstruct.CheckPGPastRead(ctx, db, schema, table, md)
}

// errPGIndexNotChecked marks an index baselineOnlyPGCheck cannot check the
// snapshot against; its message after the colon is why.
var errPGIndexNotChecked = errors.New("not checked")

// noSnapshotBeforeError is the refusal when the location holds no snapshot
// of the table from at or before the moment. The lookup cannot say why, so
// the location is listed, on this failure path only, to tell the three cases
// apart: every snapshot of the table is later (the moment is too early), no
// snapshot includes the table, or the location holds none at all. When the
// listing fails, or shows a snapshot the lookup did not accept, the message
// claims no case.
func noSnapshotBeforeError(ctx context.Context, cmd *cobra.Command, schema, table string, at time.Time,
	location string, baselineOnly bool, err error) error {
	why, _ := noSnapshotWhy(ctx, cmd, schema, table, at, location)
	return &noSnapshotError{err: err, msg: needsSnapshot(schema+"."+table, at, baselineOnly) + " " + why}
}

// What noSnapshotWhy could tell about a location with no snapshot of a table
// from at or before a moment.
const (
	noSnapshotCaseKnown     = iota // one of the three cases, named in the text
	noSnapshotListingFailed        // the location could not be listed
	noSnapshotNotAccepted          // it shows such a snapshot, and the lookup did not use it
	noSnapshotUnreadable           // a snapshot from at or before the moment could not be read
)

// noSnapshotWhy is the part of noSnapshotBeforeError that tells the cases
// apart and says what to do, shared with the full-table refusal. cause says
// whether it could tell them apart.
func noSnapshotWhy(ctx context.Context, cmd *cobra.Command, schema, table string, at time.Time, location string) (why string, cause int) {
	name := schema + "." + table
	when := at.UTC().Format(time.RFC3339)
	take := snapshotCommand(cmd)
	files, unreadable, listErr := listSnapshots(ctx, location)
	snapshots := map[time.Time]bool{}
	var earliest time.Time
	ofTable, beforeAt := 0, false
	for _, f := range files {
		snapshots[f.SnapshotTime] = true
		if f.Schema != schema || f.Table != table {
			continue
		}
		ofTable++
		if !f.SnapshotTime.After(at) {
			beforeAt = true
		}
		if earliest.IsZero() || f.SnapshotTime.Before(earliest) {
			earliest = f.SnapshotTime
		}
	}
	// A snapshot folder from at or before the moment that could not be read
	// may hold the table, whatever the folders that could be read say. The
	// lookup skips such a folder when a newer one was read, so it answers "no
	// snapshot" while the table may have one. A folder of another schema
	// cannot hold it. And when the listing shows a readable snapshot of the
	// table from at or before the moment, an unreadable folder explains
	// nothing: the lookup had that snapshot and did not use it, which is the
	// "not known" case below, not a permission to fix.
	var blind *reconstruct.UnreadableSnapshot
	if listErr == nil && !beforeAt {
		for i := range unreadable {
			u := &unreadable[i]
			if u.SnapshotTime.After(at) || (u.Schema != "" && u.Schema != schema) {
				continue
			}
			if blind == nil || u.SnapshotTime.After(blind.SnapshotTime) {
				blind = u
			}
		}
	}
	switch {
	case blind != nil:
		cause = noSnapshotUnreadable
		why = fmt.Sprintf("The snapshot taken at %s could not be read (%s: %v), and it may hold %s. "+
			"Make it readable and run again",
			blind.SnapshotTime.UTC().Format(time.RFC3339), blind.Path, blind.Err, name)
	case listErr != nil || beforeAt:
		cause = noSnapshotNotAccepted
		if listErr != nil {
			cause = noSnapshotListingFailed
		}
		why = fmt.Sprintf("No snapshot of %s from at or before %s was found in %q. "+
			"A snapshot only answers moments at or after it was taken (`%s` writes them)",
			name, when, location, take)
	case ofTable > 0:
		first := earliest.UTC().Format(time.RFC3339)
		why = fmt.Sprintf("The snapshots of %s in %q are all from after %s; the earliest is %s. "+
			"A snapshot only answers moments at or after it was taken, so ask for a moment at or after %s, "+
			"or point --baseline-dir or --baseline-s3 at a location holding an older one",
			name, location, when, first, first)
	case len(snapshots) > 0:
		held := "holds 1 snapshot, and it does not include"
		if len(snapshots) > 1 {
			held = fmt.Sprintf("holds %d snapshots, and none of them includes", len(snapshots))
		}
		why = fmt.Sprintf("%q %s %s. Take one that includes it (`%s` writes them); "+
			"it answers moments from then on, not earlier ones", location, held, name, take)
	default:
		why = fmt.Sprintf("%q holds no snapshots. Take one (`%s` writes them); "+
			"it answers moments from then on, not earlier ones", location, take)
	}
	return why, cause
}
