package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/parquetquery"
	"github.com/dbtrail/dbtrail/internal/query"
)

// ErrPGFullTableMydumper refuses a full-table PostgreSQL reconstruct to a
// mydumper dump: the dump is MySQL's, and so is every consumer of it (drill
// restores it into a MySQL scratch). Parquet is the PostgreSQL output.
var ErrPGFullTableMydumper = errors.New("a full-table reconstruct of a PostgreSQL table is written as a snapshot (`--output-format parquet`) " +
	"or as SQL files psql loads (`--output-format psql`); a mydumper dump is MySQL's. Use single-row `reconstruct` or the shim `_flashback` to read one row")

// ErrPsqlNeedsPostgres refuses the psql output on an index that records no
// PostgreSQL source: it is PostgreSQL's SQL.
var ErrPsqlNeedsPostgres = errors.New("`--output-format psql` writes PostgreSQL's SQL, and this index records no PostgreSQL source; use `--output-format mydumper` for a MySQL dump")

// pgTableInput is what ReconstructTable already found for a PostgreSQL table.
type pgTableInput struct {
	schema, table string
	db            *sql.DB
	engine        *query.Engine
	resolver      *metadata.Resolver
	dbName        string
	baselinePath  string
	snapshotTime  time.Time
	bmeta         baseline.DumpMetadata
	// chainFault: the chain beside the file holds keys wrongly, or could not
	// be checked (pgChainKeysError), found when the run before this one set
	// out to end it. The table is then written row by row by the merge, never
	// as its file and a pair (a pair written again would be found the way the
	// one that missed a row was), and that chain is never published again
	// (pgCarryForward).
	chainFault *pgChainKeysError
}

// reconstructPGTable is ReconstructTable for a PostgreSQL table in Parquet
// mode (#1596): the snapshot folded to cfg.At, a starting point for the next
// fold. Its own path, because every MySQL step reads a CREATE TABLE or a
// binlog coordinate a PostgreSQL snapshot does not have:
//
//   - The schema checks are the recorded shape (checkPGFoldable) against the
//     shapes the stream recorded from the floor to where this fold stops
//     (checkPGShape): a type-only change refuses too.
//   - The window is read from the snapshot's LSN floor and its recorded time
//     bound (PGDeltaWindow), up to the run's end (pgRunEnd). Events from
//     before the snapshot's time come with it: a change the snapshot already
//     holds is applied again, which leaves the same row: a key change among
//     them is a delete of the old key and an insert of the new one (#2760,
//     splitPGKeyChange), applied again the same way. The per-event guards of
//     the fold see them too, so an unchanged-TOAST marker, or a key change
//     that cannot be proven whole, refuses even when a later change
//     overwrote it.
//   - The destructive-DDL check starts at the same time bound: a TRUNCATE
//     that raced the snapshot writes no row events and may be missing from
//     it, and the fold would bring its rows back. By time only: the anchor is
//     an LSN.
//   - No MySQL table delta. A table that changed can be published as its
//     previous file and a chain of pairs of PostgreSQL's own beside it, one
//     per update (pgPairEligible, writePGPair, #3082), on unless
//     PGTableDeltaEnv turns it off. A table with no change is carried
//     forward only when its footer records its own time bound
//     (pgCarryForwardEligible, #2757):
//     a carried file keeps the previous floor and bound, and a bound the
//     footer does not record is a margin a reader would measure from this
//     snapshot's later time.
//   - The window-empty skip is pgFoldBounds.empty, never
//     windowEmptyByPosition: a window whose end equals its start holds the
//     whole transaction at that LSN.
//   - With a chain beside the previous file (pgPrevPairOf), the window is
//     read from where its last pair's ended, not from the file's floor: the
//     chain holds every change before that, and the new pair, holding the
//     window alone, is published after it (writePGPair). Every check below
//     is then of that window: the updates that wrote the chain made them of
//     the ones before. When such a run cannot end in a pair, or in the file
//     and its chain carried as they are, nothing has been written and the
//     table is done again from the file's floor, which starts a new chain.
func reconstructPGTable(ctx context.Context, cfg FullTableConfig, p pgTableInput, rep *TableReport, start time.Time) (*TableReport, error) {
	if rel, err := checkPGFoldable(p.schema, p.table, p.bmeta); err == nil {
		cols := make([]string, len(rel.Columns))
		for i, c := range rel.Columns {
			cols[i] = c.Name
		}
		prev, why := pgPrevPairOf(ctx, cfg, p.baselinePath, p.bmeta, cols)
		if why != "" {
			slog.Warn("the table delta beside the previous file is not continued; the changes are read again from where the file starts",
				"schema", p.schema, "table", p.table, "baseline", p.baselinePath, "reason", why)
		}
		if prev != nil {
			try := *rep
			out, declined, err := reconstructPGTableWindow(ctx, cfg, p, &try, start, prev)
			if err != nil {
				return nil, err
			}
			if declined == "" {
				*rep = *out
				return rep, nil
			}
			slog.Info("the table delta beside the previous file is not continued by this update; the changes are read again from where the file starts",
				"schema", p.schema, "table", p.table, "baseline", p.baselinePath, "reason", declined)
			p.chainFault = prev.fault
		}
	}
	out, _, err := reconstructPGTableWindow(ctx, cfg, p, rep, start, nil)
	return out, err
}

// reconstructPGTableWindow is reconstructPGTable reading its window from the
// file's floor (prev nil) or from where the pair beside the file ended
// (prev). declined, only from a run with prev, is why that run could not
// publish the table as the file and a pair: it left nothing of the table in
// the new folder, and the caller runs again from the file's floor.
func reconstructPGTableWindow(ctx context.Context, cfg FullTableConfig, p pgTableInput, rep *TableReport, start time.Time, prev *pgPrevPair) (out *TableReport, declined string, _ error) {
	var closeKept func() error
	schema, table, db, bmeta := p.schema, p.table, p.db, p.bmeta
	rel, err := checkPGFoldable(schema, table, bmeta)
	if err != nil {
		return nil, "", err
	}
	// The source's columns now, when the caller read them (#3112): before
	// every way this table can be published, the carried-forward ones too.
	// A difference is refused below unless it is columns added since the
	// file was read, which are then filled in (#3533).
	srcShapeErr := checkPGSourceShape(ctx, schema, table, rel)
	if srcShapeErr != nil && prev != nil {
		return nil, "columns differ from the source's; the table is written again from its file", nil
	}
	since, from, _, err := PGDeltaWindow(bmeta, p.snapshotTime)
	if err != nil {
		return nil, "", fmt.Errorf("%s.%s: %w", schema, table, err)
	}
	// fileSince is the file's own bound, which the file keeps while it is
	// published again: what decides whether it still can be. since, from,
	// floor and windowAt are this run's window.
	fileSince, floor, windowAt := since, bmeta.LSN, p.snapshotTime
	if prev != nil {
		windowAt = prev.meta.SnapshotTimestamp
		if since, from, _, err = PGDeltaWindow(prev.meta, windowAt); err != nil {
			return nil, "the delta's footer: " + err.Error(), nil
		} else if from == nil {
			return nil, "the delta's footer records no LSN to continue from", nil
		}
		floor = prev.meta.LSN
		if windowAt.After(rep.sourceAt) {
			// The kept rows' gap (#3935) is up to the last pair, not to the
			// start of its chain: this window holds what came after it alone.
			rep.sourceAt = windowAt.UTC()
		}
	}
	b, err := cfg.pgRun.boundsFor(floor, windowAt, since)
	if err != nil {
		return nil, "", fmt.Errorf("%s.%s: %w", schema, table, err)
	}
	// A file capture started after is known to miss changes (#3078): refused
	// before anything is read or carried forward.
	if err := pgRefuseFileBeforeCapture(db, cfg, schema, table, bmeta); err != nil {
		return nil, "", err
	}
	// A full read's file that capture has not passed is published as it is
	// (pgHeldForFullRead): its rows are newer than the changes this run
	// could lay over them.
	if why, err := pgHeldForFullRead(ctx, db, cfg, p.baselinePath, bmeta, b); err != nil {
		return nil, "", fmt.Errorf("%s.%s: %w", schema, table, err)
	} else if why != "" {
		if srcShapeErr != nil {
			return nil, "", srcShapeErr
		}
		linked, delta, cerr := pgCarryForward(ctx, p.baselinePath, cfg.snapshotDir, schema, table, p.chainFault)
		if cerr != nil {
			return nil, "", fmt.Errorf("carry %s.%s forward as its full read left it: %w", schema, table, cerr)
		}
		rep.PG, rep.CarriedForward, rep.CarriedByLink = true, true, linked
		rep.keptPending = true
		rep.Files = append([]string{filepath.Join(schema, table+".parquet")}, delta...)
		rep.Duration = time.Since(start)
		slog.Info("table published as its full read left it: the changes captured so far are older than its rows",
			"schema", schema, "table", table, "linked", linked, "reason", why)
		return rep, "", nil
	}
	shapes, err := cfg.pgRun.shapes.from(floor, func() ([]metadata.PGShape, error) { return metadata.LoadPGShapes(ctx, db, floor) })
	if err != nil {
		return nil, "", fmt.Errorf("%s.%s: %w", schema, table, err)
	}
	// added is the plan that brings the file to the source's columns, of
	// either kind: columns added (#3533), or dropped, renamed or widened
	// (#3749, changed). nil: the file's columns are the source's.
	var added *pgAddedPlan
	var changed *pgColumnChanges
	var key []string
	if srcShapeErr != nil {
		plan, why := planPGAddedColumns(ctx, schema, table, rel, floor, b.Next, shapes)
		if plan == nil {
			var why2 string
			if plan, changed, why2 = planPGColumnChanges(ctx, schema, table, rel, floor, b.Next, shapes); plan == nil {
				if why2 != "" {
					return nil, "", explainPGColumnChanges(srcShapeErr, why2)
				}
				return nil, "", explainPGAddedColumns(srcShapeErr, why)
			}
		}
		added, key = plan, plan.key
		if changed != nil {
			slog.Info("columns changed since the table's copy was read are applied to it, not read from the source again",
				"schema", schema, "table", table, "changes", changed.said())
		} else {
			slog.Info("columns added since the table's copy was read are filled in from it, not read from the source again",
				"schema", schema, "table", table, "columns", plan.fill.names())
		}
	} else if key, err = checkPGShapeKey(schema, table, rel, floor, b.Next, shapes); err != nil {
		return nil, "", err
	}
	tm, err := p.resolver.Resolve(schema, table)
	// noShape: the index records no shape of the table. The stream records
	// one when it first carries a change of the table, so a table nothing
	// has written to since capture began (a lookup table, a table of
	// settings) has none, however long capture has run. Its shape is then
	// the one its own file records (PGShapeFromFile), for as long as the
	// window holds no change of it: checked after the fold, below.
	var noShape error
	if err != nil {
		noShape = fmt.Errorf("resolve schema for %s.%s: %w", schema, table, err)
		if tm = PGShapeFromFile(schema, table, rel); tm == nil {
			// A file that records its columns and no key is a table without
			// a primary key nothing has written to since capture began: it
			// is published as it is, like the one below. A file with no
			// columns, or whose key names a column it does not have, is
			// refused as it always was.
			if len(rel.Columns) > 0 && len(rel.PrimaryKey) == 0 {
				if out, ok, cerr := pgCarryNoKey(ctx, cfg, p, rep, start); cerr != nil || ok {
					return out, "", cerr
				}
			}
			return nil, "", noShape
		}
	}
	pkCols := tm.PKColumnMetas()
	if len(pkCols) == 0 {
		if out, ok, cerr := pgCarryNoKey(ctx, cfg, p, rep, start); cerr != nil || ok {
			return out, "", cerr
		}
		return nil, "", fmt.Errorf("%s.%s has no primary key in the loaded snapshot; full-table reconstruct requires a PK", schema, table)
	}
	// The key the rows are joined by is the newest shape's, which can be
	// past the point. The changes in the window name their rows by the key
	// they were captured under: another one would match no snapshot row,
	// turning an UPDATE into a second copy and a DELETE into a no-op.
	if key != nil {
		now := make([]string, len(pkCols))
		for i, c := range pkCols {
			now[i] = c.Name
		}
		if !slices.Equal(now, key) {
			return nil, "", fmt.Errorf("%s.%s: the table's primary key is now (%s), but the changes since the snapshot were captured under (%s); %s",
				schema, table, strings.Join(now, ", "), strings.Join(key, ", "), pgRebaseline)
		}
	}
	if bmeta.CaptureGap != "" {
		slog.Warn("the snapshot this reconstruction is anchored on was itself published over a KNOWN capture gap; "+
			"its missing events are missing here too",
			"schema", schema, "table", table, "baseline", p.baselinePath, "capture_gap", bmeta.CaptureGap)
	}

	if err := CheckDestructiveDDL(ctx, db, schema, table, DDLWindow{Since: since, Until: cfg.At}); err != nil {
		return nil, "", err
	}
	afterDestructiveDDLCheck()
	// A lost slot is stamped by the capture daemon's clock, since by the
	// PostgreSQL server's, and the loss records no WAL position: a loss up to
	// PGSkipClockMargin before since counts as inside the window.
	capGap, err := CheckCaptureGapStatus(ctx, db, schema, table, since.Add(-PGSkipClockMargin), cfg.At, cfg.AllowGaps)
	if err != nil {
		return nil, "", err
	}
	// Changes of the table capture dropped since its rows were read
	// (pgskips.go): checked before the table can be folded, which would lay
	// the changes the index has over its file and stamp the result as
	// current. The table is published as the file it is, footer and all, so
	// every reader that asks PGSkippedSince of that footer still finds it not
	// covered, and the other tables of the snapshot are brought up to date.
	// notCovered: the table is folded although capture dropped some of its
	// changes (AllowGaps), so it does not hold through the run's end.
	notCovered := false
	if why, err := PGNotCovered(ctx, db, schema, table, bmeta); err != nil {
		return nil, "", err
	} else if why != "" {
		switch {
		case cfg.AllowGaps:
			notCovered = true
			slog.Warn("the table is rebuilt from the index although capture dropped some of its changes; they are missing from the result",
				"schema", schema, "table", table, "reason", why)
		case added != nil:
			// The file lacks the added columns: carried as it is, it would
			// not be the source's table (#3533).
			return nil, "", srcShapeErr
		case carryForwardEligible(cfg.CarryForwardUnchanged, cfg.OutputFormat, p.baselinePath, 0, nil) && bmeta.PGDeltaSince != "":
			linked, delta, cerr := pgCarryForward(ctx, p.baselinePath, cfg.snapshotDir, schema, table, p.chainFault)
			if cerr != nil {
				return nil, "", fmt.Errorf("carry %s.%s forward as its last read left it: %w", schema, table, cerr)
			}
			rep.PG, rep.CarriedForward, rep.CarriedByLink = true, true, linked
			rep.NotCovered = why
			rep.Files = append([]string{filepath.Join(schema, table+".parquet")}, delta...)
			rep.Duration = time.Since(start)
			slog.Warn("table published as its last read left it, not brought up to date: capture dropped some of its changes since; statements on it are not answered from the copy where they can go to the source, and its next full read brings it up to date",
				"schema", schema, "table", table, "linked", linked, "reason", why)
			return rep, "", nil
		default:
			// Nowhere to publish it as it is (a snapshot read from S3, a
			// format other than Parquet, carrying off): the update is refused.
			return nil, "", pgSkippedError(why)
		}
	}

	fetchOpts := query.Options{
		Schema: schema, Table: table,
		Since: &since, SincePos: from,
		Until: &cfg.At, UntilPos: b.Until,
	}.SinceProven()
	fetcher := cfg.ArchiveFetcher
	if fetcher == nil {
		fetcher = parquetquery.Fetch
	}
	fc := withFoldBudgets(cfg, foldConfig{
		DB: db, Engine: p.engine, DBName: p.dbName, Resolver: p.resolver,
		Schema: schema, Table: table, PKCols: pkCols,
		Opts: fetchOpts, AllowGaps: cfg.AllowGaps, ArchiveFetcher: fetcher,
		SpillOverBudget:        true,
		PG:                     true,
		PGColumns:              pgShapeColumnNames(rel),
		NeverPartitionedBefore: pgNeverPartitionedBefore(ctx, db, p.dbName, schema, table, floor),
	})
	if cfg.KeepDeletedRows && cfg.OutputFormat == OutputFormatParquet && cfg.snapshotDir != "" {
		// The kept rows of this window (#3935). A run that publishes nothing
		// of the table leaves none: the caller may run again from another
		// floor.
		shape := added.relationText()
		if shape == "" {
			shape = bmeta.PGRelation
		}
		kept := newKeptSink(baseline.KeptStagingDir(cfg.OutputDir, filepath.Base(cfg.snapshotDir)), schema, table, shape, pkCols)
		kept.renamed, kept.added = changed.renamedPlan(), added.fillPlan()
		defer func() {
			if out == nil {
				kept.discard()
			}
		}()
		if !cfg.keptSoFar.Through.IsZero() && rep.sourceAt.After(cfg.keptSoFar.Through) {
			kept.renamedBefore = pgKeptRenames(ctx, cfg.OutputDir, schema, table, bmeta.PGRelation, cfg.keptSoFar.Through, rep.sourceAt)
			if rep.keptLost, err = kept.addBefore(ctx, fc, cfg.keptSoFar, rep.sourceAt); err != nil {
				return nil, "", err
			}
		}
		fc.Deleted = kept.add
		closeKept = func() error {
			if err := kept.close(); err != nil {
				return err
			}
			rep.KeptRows = kept.rows
			return nil
		}
	}
	fold := &foldResult{Changes: map[string]*query.ResultRow{}}
	if b.empty(floor) {
		// Nothing past the floor up to the run's end; the coverage check
		// the fetch would have run still runs (see ReconstructTable).
		if cerr := verifyFoldCoverage(ctx, fc); cerr != nil {
			return nil, "", annotateFoldFetchError(cerr, fc)
		}
		slog.Info("skipping the event fetch: the run ends at or before this snapshot's LSN, so the window cannot hold an event",
			"schema", schema, "table", table, "lsn", lsnText(floor))
	} else if fold, err = foldWindow(ctx, fc); err != nil {
		return nil, "", err
	}
	defer fold.close()
	if closeKept != nil {
		if err := closeKept(); err != nil {
			return nil, "", err
		}
	}
	// A large value an UPDATE left as it was (pgCarry). Carried from an
	// earlier change it is that change's value only when no change between
	// the two was lost, so a known loss in the window refuses the table. A
	// value no change of the window gave is in what the window started
	// from: read from a pair's end, the window is read again from the file,
	// where every change since the file is in hand and the file's row has
	// the value (below, once the file is here).
	if fold.pgUSeen && capGap != nil {
		return nil, "", fmt.Errorf("%s.%s: a change left a large value as it was without PostgreSQL sending it "+
			"(the table was not at REPLICA IDENTITY FULL), and capture lost changes in the same window, "+
			"so the value an earlier change holds may not be the row's. Take a new snapshot of the table", schema, table)
	}
	if left, n := fold.pgResidualToast(0); n > 0 {
		if prev != nil {
			return nil, "a change leaves a large value as it was and no change since the delta holds it", nil
		}
		// Before the file is fetched: a value lost behind a DELETE is not
		// in the file either, and a file that may not hold the row the
		// change was made to is not read for it.
		for i, res := range left {
			if len(res.Gone) > 0 {
				return nil, "", pgToastResidueErr(schema, table, left[i], n-1)
			}
		}
		if why := pgBaseNotTheRow(cfg, bmeta, b); why != "" {
			return nil, "", fmt.Errorf("%s.%s: %d rows were changed leaving a large value as it was, which PostgreSQL did not send "+
				"(the table was not at REPLICA IDENTITY FULL), and no change since the table's copy holds it. "+
				"It is not read from the copy: %s. Take a new snapshot of the table", schema, table, n, why)
		}
	}
	if noShape != nil && added != nil {
		return nil, "", srcShapeErr
	}
	if changed != nil && capGap != nil {
		return nil, "", explainPGColumnChanges(srcShapeErr, "capture lost changes inside the window")
	}
	if changed != nil && fold.pgUSeen {
		// The value is looked up in an earlier change or in the file by
		// the column's name, which may have changed (#3749).
		return nil, "", explainPGColumnChanges(srcShapeErr, "a change inside the window left a large value as it was, which PostgreSQL did not send")
	}
	if added != nil && capGap != nil {
		// A lost change of the table may be one the added column's fill
		// would then stand in for (#3533).
		return nil, "", explainPGAddedColumns(srcShapeErr, "capture lost changes inside the window")
	}
	if noShape != nil {
		// A change of a table the index has no shape of was captured under
		// a shape this run cannot read: refused as it always was.
		if fold.Total > 0 || fold.First != nil {
			return nil, "", noShape
		}
		// Once per index and table in this process (#3610): a table nothing
		// writes to stays in this state, and the line at every update said
		// nothing new.
		level := slog.LevelDebug
		if noShapeFromFileFirst(cfg.pgRun.indexKey, schema, table) {
			level = slog.LevelInfo
		}
		slog.Log(ctx, level, "the index records no shape of this table and no change of it since its snapshot; its shape is read from its own file until its first captured change. Said once per table",
			"schema", schema, "table", table, "baseline", p.baselinePath)
	}
	rep.EventsApplied = fold.Total
	rep.FetchDuration, rep.FoldDuration = fold.FetchDuration, fold.FoldDuration
	// Not for a window that starts at a pair's end: its first change says
	// nothing of when capture began beside the file.
	if fold.First != nil && prev == nil {
		start, startOK := query.CoverageStart(db, "postgres")
		// The start is about the index; whether capture held THIS table when
		// the snapshot was taken is what the index records of it (#2862).
		entry := TableCaptureEntry(db, "postgres", bmeta, schema, table)
		WarnBaselineFirstEventGapForTable("postgres", bmeta, *fold.First, start, startOK, entry, CaptureHistory{}, schema, table)
	}

	rep.PG = true
	// Nothing changed: publish the previous file instead of rewriting it
	// (#2757). After the fold, so the change map is known, and after every
	// refusal above (see ReconstructTable's step 5b for why each matters).
	if added == nil && pgCarryForwardEligible(cfg, p.baselinePath, bmeta, fileSince, b.Since, fold.changeCount(), capGap) {
		linked, delta, cerr := pgCarryForward(ctx, p.baselinePath, cfg.snapshotDir, schema, table, p.chainFault)
		if cerr != nil {
			return nil, "", fmt.Errorf("carry %s.%s forward unchanged: %w", schema, table, cerr)
		}
		rep.CarriedForward, rep.CarriedByLink = true, linked
		rep.Files = append([]string{filepath.Join(schema, table+".parquet")}, delta...)
		rep.Duration = time.Since(start)
		pgHoldThroughRun(cfg, schema, table, capGap, notCovered, pgEnteredCaptureLate(db, bmeta, schema, table))
		slog.Info("table carried forward unchanged", "schema", schema, "table", table,
			"reason", "no events in the window", "linked", linked,
			"lsn", lsnText(bmeta.LSN), "reads_from", fileSince.UTC().Format(time.RFC3339),
			"fetch_ms", rep.FetchDuration.Milliseconds(), "fold_ms", rep.FoldDuration.Milliseconds())
		return rep, "", nil
	}

	// The run before found the chain beside the file wrong, or could not
	// check it: what follows is written row by row, and the report says why.
	if p.chainFault != nil {
		rep.PGChainFault = "the delta beside the previous file was not used: " + pgFaultDetail(p.chainFault)
	}

	// From a pair's end the table is published as the file and a pair, or
	// written in full from the two of them (fromPair): never from the file
	// alone, which would lose what only the pair held.
	fromPair := ""
	if prev != nil {
		switch {
		case prev.over != "":
			fromPair = prev.over
		case !pgPairEligible(cfg, p.baselinePath, bmeta, fileSince, fold, capGap):
			fromPair = "no delta can be written for this window (no change and the file too old to carry, changes too many to hold in memory that left a large value as it was, a loss of captured changes, or the file starts before the line the index keeps events to)"
		}
	}

	localPath, cleanup, err := materializeBaselineLocalIn(ctx, p.baselinePath, cfg.DuckDBTuning, cfg.DownloadDir, cfg.SpaceCheck)
	if err != nil {
		return nil, "", fmt.Errorf("materialize baseline: %w", err)
	}
	defer cleanup()

	generated := map[string]bool{}
	for _, c := range tm.Columns {
		if c.IsGenerated {
			generated[c.Name] = true
		}
	}
	in := mergeInput{
		LocalBaselinePath: localPath,
		Schema:            schema,
		Table:             table,
		PKCols:            pkCols,
		Columns:           tm.Columns,
		Changes:           fold.Changes,
		Packed:            fold.pgPacked,
		Spill:             fold.Spill,
		ImageColumns:      fold.ImageColumns,
		SawImage:          fold.SawImage,
		OutputDir:         cfg.OutputDir,
		ChunkSize:         cfg.ChunkSize,
		SpaceCheck:        cfg.SpaceCheck,
		DuckDBTuning:      cfg.DuckDBTuning,
		SnapshotDir:       cfg.snapshotDir,
		SnapshotAt:        cfg.At,
		CaptureGap:        capGap,
		SourceBaseline:    baselineMeta{Path: p.baselinePath, Time: p.snapshotTime, Metadata: bmeta},
		FoldedFrom:        baseline.SourceReadOf(bmeta),
		PG:                true,
		PGCutLSN:          b.Next,
		PGDeltaSince:      b.Since,
		PGGenerated:       generated,
		Added:             added.fillPlan(),
		Dropped:           changed.droppedPlan(),
		Renamed:           changed.renamedPlan(),
		PGRelationNow:     added.relationText(),
	}
	// A table that changed, as its previous file and a delta beside it
	// (#2757, on unless PGTableDeltaEnv turns it off). After every refusal above,
	// like the carry; when it declines, the merge below writes the table.
	// A pair that has ended is folded into its file by the engine when this
	// window's changes are in memory and none was lost (writePGPair's end);
	// otherwise, and when the engine cannot, the merge below does it.
	// The values the window did not hold, from the file's rows; before the
	// pair or the merge reads the changes.
	if given, ferr := fold.pgFillFromBase(ctx, localPath, pkCols, cfg.DuckDBTuning, scaledEventThreshold(fc.MaxChangeBytes, fc.Parallelism)); ferr != nil {
		if errors.Is(ferr, errPGFoldInternal) {
			return nil, "", ferr
		}
		return nil, "", fmt.Errorf("%s.%s: its changes left large values as they were, which PostgreSQL did not send "+
			"(the table was not at REPLICA IDENTITY FULL), and they could not be read from the table's copy: %w. "+
			"Take a new snapshot of the table", schema, table, ferr)
	} else if given > 0 {
		slog.Info("large values the changes left as they were, read from the table's copy",
			"schema", schema, "table", table, "values", given)
	}
	if left, n := fold.pgResidualToast(1); n > 0 {
		return nil, "", pgToastResidueErr(schema, table, left[0], n-1)
	}
	tryPair := added == nil && fromPair == "" && p.chainFault == nil && pgPairEligible(cfg, p.baselinePath, bmeta, fileSince, fold, capGap)
	// A window written to disk ends a chain the same way (pgPairFromFold).
	foldPair := prev != nil && fromPair != "" && pgPairFromFold(fold) && capGap == nil
	if tryPair || foldPair {
		written, perr := writePGPair(ctx, in, fold, rep, prev, fromPair, start)
		if perr != nil {
			return nil, "", perr
		}
		if written {
			rep.Duration = time.Since(start)
			pgHoldThroughRun(cfg, schema, table, capGap, notCovered, pgEnteredCaptureLate(db, bmeta, schema, table))
			return rep, "", nil
		}
		if prev != nil && fromPair == "" {
			fromPair = "the delta was not written (the line before this one says why)"
		}
	}
	// The pair before has ended. The table is the file and that pair, and
	// the window's changes go over the two: the changes the pair holds are
	// not read again from the index, which on a table whose file is hours
	// old was most of what ending a pair cost. If the pair is not to be
	// trusted, or the two cannot be put together (no room for the temporary
	// file among the reasons), nothing has been written and the caller reads
	// every change since the file, as before: slower, and needing no
	// temporary file.
	if prev != nil {
		if prev.distrust != "" {
			return nil, "the delta beside the previous file could not be continued: " + prev.distrust, nil
		}
		tmp := cfg.DownloadDir
		if tmp == "" {
			tmp = cfg.snapshotDir
		}
		materializeAt := time.Now()
		merged, done, merr := materializePGBaseWithPair(ctx, p.baselinePath, prev, pgKeyCheck{schema, table, pgKeyNames(pkCols)}, cfg.DuckDBTuning, tmp, cfg.SpaceCheck)
		materialize := time.Since(materializeAt)
		if merr != nil {
			if cerr := ctx.Err(); cerr != nil {
				return nil, "", cerr
			}
			var bad *pgChainKeysError
			if errors.As(merr, &bad) {
				// The chain itself cannot be trusted (or could not be
				// checked): the table is written row by row from its file
				// and every change since it, with no pair
				// (pgTableInput.chainFault).
				prev.fault = bad
				attrs := append(append([]any{"schema", schema, "table", table}, bad.logAttrs()...), "error", merr)
				if bad.err != nil {
					slog.Warn("the delta beside a table's previous file could not be checked; it is not used, and the table is written row by row from its file and every change since it", attrs...)
					return nil, fmt.Sprintf("%s; and the file and its delta could not be checked: %v", fromPair, merr), nil
				}
				slog.Error("the delta beside a table's previous file holds some keys more than once, keeps rows it deletes, or spells its keys unlike the file; it is not used, and the table is written row by row from its file and every change since it. "+
					"The snapshots published with this delta since the pair that went wrong may have shown rows too many or rows already deleted", attrs...)
				return nil, fmt.Sprintf("%s; and the file and its delta hold some keys wrongly: %v", fromPair, merr), nil
			}
			slog.Warn("a table could not be written from its previous file and the delta beside it; every change since the file is read instead",
				"schema", schema, "table", table, "error", merr)
			return nil, fmt.Sprintf("%s; and the file and its delta could not be put together: %v", fromPair, merr), nil
		}
		defer done()
		in.LocalBaselinePath = merged
		rep.DeltaCompacted = fromPair
		slog.Info("table written in full from its previous file and the delta beside it",
			"schema", schema, "table", table, "reason", fromPair, "file_lsn", lsnText(bmeta.LSN), "delta_lsn", lsnText(prev.meta.LSN),
			"fetch_ms", rep.FetchDuration.Milliseconds(), "fold_ms", rep.FoldDuration.Milliseconds(),
			"materialize_ms", materialize.Milliseconds(), "total_ms", time.Since(start).Milliseconds())
	}
	merge := mergeBaselineIntoParquet
	if cfg.OutputFormat == OutputFormatPsql {
		merge = mergeBaselineIntoPsql
	}
	mergeAt := time.Now()
	if err := merge(ctx, in, rep); err != nil {
		return nil, "", err
	}
	rep.Duration = time.Since(start)
	pgHoldThroughRun(cfg, schema, table, capGap, notCovered, pgEnteredCaptureLate(db, bmeta, schema, table))
	slog.Info("table reconstructed",
		"schema", schema, "table", table,
		"lsn", lsnText(b.Next),
		"baseline_rows", rep.BaselineRows,
		"events_applied", rep.EventsApplied,
		"updates_applied", rep.UpdatesApplied,
		"inserts_emitted", rep.InsertsEmitted,
		"deletes_skipped", rep.DeletesSkipped,
		"fetch_ms", rep.FetchDuration.Milliseconds(),
		"fold_ms", rep.FoldDuration.Milliseconds(),
		"merge_ms", time.Since(mergeAt).Milliseconds(),
		"duration_ms", rep.Duration.Milliseconds())
	return rep, "", nil
}

// pgShapeColumnNames are the columns of a snapshot's recorded shape, in its
// order: the ones a change's row holds when the fold may put it away
// (foldConfig.PGColumns).
func pgShapeColumnNames(rel baseline.PGRelation) []string {
	names := make([]string, len(rel.Columns))
	for i, c := range rel.Columns {
		names[i] = c.Name
	}
	return names
}

// pgBaseNotTheRow says why the table's file cannot be read for a large value
// a change left as it was, "" when it can. The file's row is the row the
// change was made to only when every change between the two is in hand:
//
//   - not in a run told to go on over missing changes (AllowGaps): the
//     change that set the value may be among the missing;
//   - not over a file that was itself written over changes capture lost;
//   - not over a full read of the source this run does not reach
//     (pgHeldForFullRead, where the file cannot be published as it is): the
//     file's row may be newer than the change, and the two together a row
//     the source never held.
func pgBaseNotTheRow(cfg FullTableConfig, bmeta baseline.DumpMetadata, b pgFoldBounds) string {
	switch anchor := bmeta.PGAnchorLSN; {
	case cfg.AllowGaps:
		return "this run was told to go on over missing changes, and the change that set the value may be one of them"
	case bmeta.CaptureGap != "":
		return "the copy was itself written over changes capture lost"
	case anchor != 0 && (b.Until == nil || b.Until.Pos < anchor):
		return fmt.Sprintf("the copy is a full read of the source at LSN %s and this update holds the changes up to an earlier one, so its rows may be newer than the change", lsnText(anchor))
	}
	return ""
}

// pgHeldForFullRead says why a table's file is published as it is instead of
// having this run's changes laid over it, "" when the run goes on.
//
// A full read's rows are the source as of a position PAST the file's floor
// (baseline.MetaKeyPGAnchorLSN, #2963): the floor is where the replication
// slot stood, the rows are as of where the WAL stood when the read opened.
// Every commit between the two is in the file already. A run that ends short
// of that position has some of those commits and not the later ones: for a
// row that changed twice in between it holds the first change, and would
// write it over the second, which the file holds. The snapshot published
// would show that row older than the one before it did, or a deleted row
// back, until an update that reaches the position put it right.
//
// So the run goes on only when it holds every commit below that position:
// it ends at or past it, or capture says it has indexed the source through
// it (PGSentThrough, which moves on a source with no commit too) and the run
// ends at the newest change the index holds. Otherwise the file is the
// table: every change the index holds is in it. The next update reads from
// the same floor.
//
// Only where a file can be carried (Parquet out of a local folder, with the
// option on, a file that records its own bound); elsewhere the run goes on
// as it always did, and says so.
func pgHeldForFullRead(ctx context.Context, db *sql.DB, cfg FullTableConfig, srcPath string, bmeta baseline.DumpMetadata, b pgFoldBounds) (string, error) {
	anchor := bmeta.PGAnchorLSN
	if anchor == 0 || (b.Until != nil && b.Until.Pos >= anchor) {
		return "", nil
	}
	sent, ok, err := PGSentThrough(ctx, db)
	if err != nil {
		return "", err
	}
	if ok && sent >= anchor && cfg.pgRun.allIn {
		return "", nil
	}
	why := fmt.Sprintf("the full read is of the source at LSN %s, and capture has not said it indexed the source that far", lsnText(anchor))
	if ok {
		why = fmt.Sprintf("the full read is of the source at LSN %s, and this update holds the changes up to an earlier one (capture has indexed through %s)", lsnText(anchor), lsnText(sent))
	}
	// A file that records no bound of its own cannot be published again as
	// it is either (pgCarryForwardEligible says why).
	if !carryForwardEligible(cfg.CarryForwardUnchanged, cfg.OutputFormat, srcPath, 0, nil) || bmeta.PGDeltaSince == "" {
		slog.Warn("the changes captured so far are laid over a full read whose rows may be newer than them; rows that changed more than once since can read older until the next update",
			"baseline", srcPath, "reason", why)
		return "", nil
	}
	return why, nil
}

// pgNeverPartitionedBefore is the index's first hour when a PostgreSQL fold
// may read through the hours before it, and the zero time when it may not
// (query.FetchMergedOptions.NeverPartitionedBefore).
//
// The planner calls an hour a gap when no partition is named after it and no
// archive covers it. An index's first partition is its creation hour, so a
// snapshot whose window starts in an hour before it (taken before the
// index's tables were created, or in the first PGDeltaMargin of that hour)
// was refused as "rotated and not archived" for an hour that never had a
// partition to rotate, and the refusal ended in a full read of the source.
// The first partition has no lower bound and holds every older event; the
// fetch's start and its time bound stay where they were, so it reads them.
//
// Two records say the events are there. Nothing was ever dropped, so the
// first partition is still the one that holds them (the fetch checks that it
// is live). And the capture's recorded start is at or before the snapshot's
// floor: an index created after the snapshot whose capture started later
// (emptied and created again) does not hold the changes between. An index
// with no history (an older build's, a restored one), or one whose history
// cannot be read, is judged as before.
func pgNeverPartitionedBefore(ctx context.Context, db *sql.DB, dbName, schema, table string, floor uint64) time.Time {
	hist, err := indexer.ReadPartitionHistory(ctx, db, dbName)
	if err != nil {
		slog.Warn("the index's partition history could not be read; an hour before its first partition is judged as one that was rotated out",
			"schema", schema, "table", table, "error", err)
		return time.Time{}
	}
	if !hist.Known || !hist.DroppedBelow.IsZero() {
		return time.Time{}
	}
	start, ok := query.CoverageStart(db, "postgres")
	if !ok || start.StartPos == 0 || start.StartPos > floor {
		return time.Time{}
	}
	return hist.CreatedAt.UTC().Truncate(time.Hour)
}

// pgCarryForwardEligible reports whether a PostgreSQL table with no change
// in the window is published by carrying its previous file forward (#2757),
// on top of carryForwardEligible's rule.
//
// A carried file keeps its footer: the LSN floor and the time bound
// (MetaKeyPGDeltaSince) the previous snapshot's readers used, both older
// than the ones a rewrite would record. Reading from them stays right: the
// fold just showed the table has no change from that floor to the run's end
// (or, continuing a delta, none since the delta, which holds the ones before),
// and the bound was already true of every change past the floor. What it
// costs is that the readers of the new snapshot start further back, in
// events the index has to still hold. So:
//
//   - The footer must record the bound. A file a full read wrote has none,
//     and its reader takes PGDeltaMargin before the snapshot's time: carried
//     into a later snapshot, that would be measured from the later time, past
//     changes the fold never looked at. Such a file is rewritten once, and
//     the file the rewrite leaves is the one carried.
//   - The bound must still be young: after cfg.ChainStartFloor, the line
//     the daemon draws from how far back the index keeps events (#1904).
//     Past it the table is rewritten, which records the run's bound. With no
//     line (a command-line run, or an index the daemon could not read)
//     nothing says how long the index keeps the events the file starts from,
//     so nothing is carried on this ground.
//   - Unless the rewrite would record no newer bound (newSince, what the run
//     would write: on a source with no change at all it is the old one). The
//     rewrite would then cost the whole table and move nothing.
func pgCarryForwardEligible(cfg FullTableConfig, srcPath string, bmeta baseline.DumpMetadata, since, newSince time.Time, changes int, capGap *CaptureGap) bool {
	if !carryForwardEligible(cfg.CarryForwardUnchanged, cfg.OutputFormat, srcPath, changes, capGap) || bmeta.PGDeltaSince == "" {
		return false
	}
	young := !cfg.ChainStartFloor.IsZero() && since.After(cfg.ChainStartFloor)
	return young || !newSince.After(since)
}
