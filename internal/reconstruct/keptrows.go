package reconstruct

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/ddltext"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// This file writes the kept rows of a refresh (#3935): the rows its window
// deleted, for a reader that asks for a table "since X, deletes not applied".
// The layout and the one-row-per-key rule are in internal/baseline/kept.go.
//
// A refresh writes them in two steps, because a refresh publishes all of its
// tables or none:
//
//  1. While a table's window is folded, every DELETE's before-image goes to
//     a file in the staging folder of the snapshot being written
//     (keptSink, called from foldPage on the untrimmed event).
//  2. Once the snapshot is complete, each staged file is moved beside the
//     table's earlier ones (CommitKeptRows). A run that publishes nothing
//     removes its staging folder, so a window folded again by the next run
//     does not leave its rows twice.
//
// A daemon stopped between the snapshot's completion and step 2 leaves the
// staging folder; the next run of the same baselines root commits it first
// (sweepKeptStaging).
//
// What is NOT kept, on purpose or for now:
//
//   - the old key of an UPDATE that changed the primary key: the row is alive
//     under its new key, and keeping the old one would count it twice;
//   - deletes nobody can read any more: no refresh folded them, and the hours
//     that hold them left the index without an archive.
//
// A PostgreSQL table's rows are kept as the text the source sent, every column,
// as its table delta and its tail hold them; a reader casts them as it casts
// those (views.keptRowsBody). Capture takes a table only at REPLICA IDENTITY
// FULL, so a DELETE brings the whole row. Its window starts before the last
// update's end, so it brings deletes that were kept already: every row of one
// is numbered as history is (keptHistorySeq), and an earlier file's stays.
//
// A full read takes a table's rows from the source, so the deletes between the
// last refresh and that read are in no window. The next refresh reads them from
// the history first (addBefore), and so it does after any time without keeping.

// keptSink receives the DELETE events of one table's window and writes their
// before-images to one staged file. The file is created at the first row, so
// a window with no DELETE leaves nothing. Not safe for concurrent use: one
// table is folded by one goroutine.
type keptSink struct {
	path          string
	schema, table string
	// created is the table's shape: a MySQL table's CREATE TABLE, or what a
	// PostgreSQL table's file records (baseline.PGRelation, pg then).
	created string
	pg      bool
	// pk is the table's primary key columns, written beside the staged file
	// for the readers (baseline.KeptPKFileName).
	pk []string
	// renamed and added are what the window's ALTER TABLE did, nil for
	// neither: an image from before it is written with the table's columns
	// after it, as the merge writes the table.
	renamed *renamedColumnsPlan
	added   *addedColumnsPlan
	// renamedBefore are the renames before the read the table came from, for
	// the rows addBefore brings.
	renamedBefore []renamedColumn

	w    *parquetTableWriter
	seq  int64
	rows int64
	// partial counts a PostgreSQL window's deletes that brought no whole row.
	partial int64
}

func newKeptSink(stagingDir, schema, table, created string, pkCols []metadata.ColumnMeta) *keptSink {
	s := &keptSink{
		path:   filepath.Join(stagingDir, schema, table+baseline.KeptFileSuffix),
		schema: schema, table: table, created: created, pg: keptPG(created),
	}
	if s.pg {
		s.seq = keptHistorySeq
	}
	for _, c := range pkCols {
		s.pk = append(s.pk, c.Name)
	}
	return s
}

// keptPG says created is a PostgreSQL table's shape, which is JSON.
func keptPG(created string) bool { return strings.HasPrefix(created, "{") }

// columns are the table's columns as the file holds them.
func (s *keptSink) columns() ([]baseline.Column, error) {
	if !s.pg {
		return baseline.ParseSchemaText(s.created)
	}
	rel, ok, err := baseline.ParsePGRelation(s.created)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("the snapshot records no columns")
	}
	return rawTextColumns(pgShapeColumnNames(rel)), nil
}

// add writes one DELETE's before-image. ev is the untrimmed event; its
// before-image is copied, not changed.
func (s *keptSink) add(ev *query.ResultRow) error {
	if ev.RowBefore == nil {
		// A DELETE with no image has nothing to keep (binlog_row_image is
		// not FULL, or an index row from before the column existed).
		return nil
	}
	if s.pg {
		if cols := append(event.NotCapturedColumns(ev.RowBefore), event.UnresolvedToastColumns(ev.RowBefore)...); len(cols) > 0 {
			// An index from before capture asked for FULL.
			if s.partial++; s.partial == 1 {
				slog.Warn("kept rows: a deleted row is not kept, PostgreSQL sent only a part of it: the table was not at REPLICA IDENTITY FULL. Said once per table and update",
					"schema", s.schema, "table", s.table, "columns", strings.Join(cols, ", "))
			}
			return nil
		}
	}
	if err := s.open(); err != nil {
		return err
	}
	image := ev.RowBefore
	if s.seq >= 0 {
		var err error
		if image, err = s.renamed.apply(image); err != nil {
			return fmt.Errorf("kept rows of %s.%s: %w", s.schema, s.table, err)
		}
	}
	row := maps.Clone(image)
	if s.seq < 0 {
		renameKeptColumns(row, s.allRenames())
	}
	if s.added != nil {
		// Deleted before the column existed: NULL, not the default the live
		// rows got.
		for _, c := range s.added.Columns {
			if _, ok := row[c.Name]; !ok {
				row[c.Name] = nil
			}
		}
	}
	s.seq++
	row[baseline.KeptPKColumn] = ev.PKValues
	row[baseline.KeptDeletedAtColumn] = ev.EventTimestamp.Unix()
	row[baseline.KeptSeqColumn] = s.seq
	if err := s.w.WriteRow(row, s.schema, s.table); err != nil {
		return fmt.Errorf("kept rows: %w", err)
	}
	s.rows++
	return nil
}

// open creates the staged file, once.
func (s *keptSink) open() error {
	if s.w != nil {
		return nil
	}
	cols, err := s.columns()
	if err != nil {
		return fmt.Errorf("kept rows of %s.%s: parse the snapshot's columns: %w", s.schema, s.table, err)
	}
	keptCols, err := baseline.KeptColumns(cols)
	if err != nil {
		return fmt.Errorf("kept rows of %s.%s: %w", s.schema, s.table, err)
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("kept rows of %s.%s: %w", s.schema, s.table, err)
	}
	if err := os.WriteFile(s.path+baseline.KeptPKFileSuffix, []byte(strings.Join(s.pk, "\n")+"\n"), 0o644); err != nil {
		return fmt.Errorf("kept rows of %s.%s: %w", s.schema, s.table, err)
	}
	w, err := newParquetTableWriter(s.path, keptCols, map[string]string{"bintrail.kept_rows": "1"}, false, false)
	if err != nil {
		return err
	}
	s.w = w
	return nil
}

// close finishes the staged file; discard removes it. Both are safe on a
// sink that wrote nothing.
//
// close also stages the window's renames, rows or none: the table's earlier
// kept rows are under the old names (commitKeptFile).
func (s *keptSink) close() error {
	if renames := s.allRenames(); len(renames) > 0 {
		body, err := json.Marshal(renames)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
			return fmt.Errorf("kept rows of %s.%s: %w", s.schema, s.table, err)
		}
		if err := os.WriteFile(s.path+keptRenamesSuffix, body, 0o644); err != nil {
			return fmt.Errorf("kept rows of %s.%s: %w", s.schema, s.table, err)
		}
	}
	if s.w == nil {
		return nil
	}
	w := s.w
	s.w = nil
	if err := w.Close(); err != nil {
		_ = os.Remove(s.path)
		return fmt.Errorf("close the kept rows of %s.%s: %w", s.schema, s.table, err)
	}
	return nil
}

// allRenames is every rename since the last kept snapshot, in order: those
// before the read the table came from, then the window's.
func (s *keptSink) allRenames() []renamedColumn {
	out := slices.Clone(s.renamedBefore)
	if s.renamed != nil {
		out = append(out, s.renamed.Columns...)
	}
	return out
}

// renameKeptColumns gives row's columns the names they have now. A row can be
// from before, between or after the renames.
func renameKeptColumns(row map[string]any, renames []renamedColumn) {
	for _, r := range renames {
		if _, cur := row[r.To]; cur {
			continue
		}
		for name, v := range row {
			if strings.EqualFold(name, r.From) {
				delete(row, name)
				row[r.To] = v
				break
			}
		}
	}
}

// keptRenamesBetween returns the columns the table's recorded ALTER TABLEs
// renamed from since up to until, spelled as createSQL has them where it does.
// Both times are to the second, so a statement in since's own second counts: a
// rename that was applied already changes nothing.
func keptRenamesBetween(ctx context.Context, db *sql.DB, schema, table, createSQL string, since, until time.Time) ([]renamedColumn, error) {
	rows, err := loadWindowDDLs(ctx, db, schema, table, DDLWindow{Since: since.Add(-time.Second), Until: until})
	if errors.Is(err, errSchemaChangesMissing) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	cols, err := baseline.ParseSchemaText(createSQL)
	if err != nil {
		return nil, err
	}
	spelled := map[string]string{}
	for _, c := range cols {
		spelled[strings.ToLower(c.Name)] = c.Name
	}
	var out []renamedColumn
	for _, d := range rows {
		if !d.AfterSince || !d.AtOrBeforeUntil || !strings.HasPrefix(strings.ToUpper(d.Type), "ALTER") {
			continue
		}
		_, renames, ok := ddltext.ColumnRenames(d.Query, d.Schema)
		if !ok {
			return out, fmt.Errorf("the ALTER TABLE at %s cannot be read", d.at())
		}
		for _, r := range renames {
			to := r.To
			if name, ok := spelled[strings.ToLower(to)]; ok {
				to = name
			}
			out = append(out, renamedColumn{From: r.From, To: to})
		}
	}
	return out, nil
}

func (s *keptSink) discard() {
	if s.w != nil {
		_ = s.w.Discard()
		s.w = nil
	}
	_ = os.Remove(s.path + baseline.KeptPKFileSuffix)
	_ = os.Remove(s.path + keptRenamesSuffix)
	if err := os.Remove(s.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.Warn("could not remove staged kept rows", "path", s.path, "error", err)
	}
}

// keptGapMost is how much history one refresh reads to keep what was deleted
// before its table's source. A longer gap (the option was off for weeks) would
// hold every update back while it is read, so it stays a gap: the record of
// what is complete starts again (recordKeptCoverage).
const keptGapMost = 48 * time.Hour

// keptGapOverlap is how far before the last complete snapshot that read
// starts. A window ends at a binary log position and the history is read here
// by the time a statement started, so one that started before the snapshot and
// committed after it is behind the snapshot's time. A delete that was kept
// already stays as it was kept (keptHistorySeq), and where the record has an
// event mark none of them is read at all: a purge of millions of rows in that
// hour would hold the update back for minutes.
const keptGapOverlap = time.Hour

// keptHistorySeq is where the numbers of rows read from the history start: all
// of them negative, below any the fold gives. A window's own row wins over one
// from the history, and so does a row an earlier file has for the same key and
// the same or a later delete: that one was written with the columns of its
// time renamed since, and the history's image still has the old names.
const keptHistorySeq = -1 << 62

// addBefore keeps the rows deleted between so.Through, the snapshot up to which
// the kept rows are complete, and source, the one this table is folded from: a
// full read, or a refresh that kept nothing. lost says some could not be read;
// that fails nothing, since the snapshot itself does not depend on them.
//
// The end is open to the run's own time, past source, for the same reason the
// start is early. What it finds past the fold's window is a row the snapshot
// still has, which a reader takes from the table, and the next refresh keeps
// it again.
func (s *keptSink) addBefore(ctx context.Context, fc foldConfig, so baseline.KeptCoverage, source time.Time) (lost bool, err error) {
	through := so.Through
	warn := func(msg string, args ...any) bool {
		slog.Warn("kept rows: "+msg, append([]any{"schema", s.schema, "table", s.table,
			"from", through.UTC().Format(time.RFC3339), "to", source.UTC().Format(time.RFC3339)}, args...)...)
		return true
	}
	if source.Sub(through) > keptGapMost {
		return warn("the rows deleted in this time were not kept, and it is too long for an update to read"), nil
	}
	since, del := through.Add(-keptGapOverlap), event.EventDelete
	fc.Opts = query.Options{Schema: fc.Schema, Table: fc.Table, EventType: &del, Since: &through, Until: fc.Opts.Until}
	// Every hour from through on has to be there. The overlap is read if it
	// is: on a new install it starts before there was any history.
	fc.AllowGaps = false
	if err := verifyFoldCoverage(ctx, fc); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return warn("the rows deleted in this time could not be read from the history", "error", err), nil
	}
	fc.Opts.Since, fc.AllowGaps = &since, true
	if mark := ParseEventMark(so.Mark); mark != nil {
		holds, why, err := eventIDFloorHolds(ctx, fc.DB, mark.ID, mark)
		switch {
		case ctx.Err() != nil:
			return false, ctx.Err()
		case holds && err == nil:
			fc.Opts.ByEventID, fc.Opts.SinceEventID = true, mark.ID
		default:
			slog.Info("kept rows: reading the history by time, its event ids cannot be used", "schema", s.schema, "table", s.table, "reason", why, "error", err)
		}
	}
	if err := s.open(); err != nil {
		return false, err
	}
	if s.pg {
		// pgKeptRenames: the source sends no ALTER TABLE to read a rename from.
	} else if s.renamedBefore, err = keptRenamesBetween(ctx, fc.DB, s.schema, s.table, s.created, through, source); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		warn("columns renamed in this time may be empty in the rows deleted before", "error", err)
	}
	before := s.rows
	unread, first, err := s.readDeletes(ctx, fc)
	switch {
	case ctx.Err() != nil:
		return false, ctx.Err()
	case err != nil:
		return warn("the rows deleted in this time could not be read from the history", "error", err), nil
	case unread > 0:
		return warn("some rows deleted in this time do not fit the table as it is now", "rows", unread, "error", first), nil
	}
	slog.Info("kept rows: rows deleted in a time no update had kept were taken from the history",
		"schema", s.schema, "table", s.table, "rows", s.rows-before)
	return false, nil
}

// pgKeptRenames is the columns of a PostgreSQL table that were renamed since
// the snapshot of through, the last one that kept rows: the same column number
// (attnum) under another name in now, the shape of the snapshot of source. Each
// snapshot from through to source is asked, for the names in between; one that
// is gone, or whose table was another one (its OID), says nothing.
func pgKeptRenames(ctx context.Context, root, schema, table, now string, through, source time.Time) []renamedColumn {
	unknown := func(why any) {
		slog.Warn("kept rows: columns renamed since the last update that kept rows may be empty in the rows deleted before",
			"schema", schema, "table", table, "reason", why)
	}
	cur, ok, err := baseline.ParsePGRelation(now)
	if err != nil || !ok {
		unknown("the snapshot records no columns")
		return nil
	}
	names := map[int]string{}
	for _, c := range cur.Columns {
		names[c.Ordinal] = c.Name
	}
	var out []renamedColumn
	for at := source; at.After(through); {
		f, err := FindBaselineFile(ctx, root, schema, table, at.Add(-time.Second))
		if errors.Is(err, ErrNoBaseline) {
			unknown("the snapshot of that update is gone")
			break
		}
		if err != nil {
			unknown(err)
			break
		}
		at = f.SnapshotTime
		meta, err := baseline.ReadParquetMetadataAny(ctx, f.Path)
		if err != nil {
			unknown(err)
			continue
		}
		old, ok, err := baseline.ParsePGRelation(meta.PGRelation)
		if err != nil || !ok || old.OID != cur.OID {
			continue
		}
		for _, c := range old.Columns {
			r := renamedColumn{From: c.Name, To: names[c.Ordinal]}
			if c.Ordinal != 0 && r.To != "" && r.To != r.From && !slices.Contains(out, r) {
				out = append(out, r)
			}
		}
	}
	return out
}

// readDeletes keeps every DELETE fc.Opts selects from the history. unread
// counts the rows that did not go in, first is why the first did not; err is a
// read that failed.
func (s *keptSink) readDeletes(ctx context.Context, fc foldConfig) (unread int, first, err error) {
	dec := newEventDecoder(fc.DB, fc.Schema, fc.Table, fc.Resolver)
	if !s.pg {
		s.seq = keptHistorySeq
		defer func() { s.seq = 0 }()
	}
	_, err = query.FetchMergedStream(ctx, fc.DB, fc.Engine, foldFetchOptions(fc), fc.BatchSize, func(page []query.ResultRow) error {
		if !s.pg {
			dec.mapEnums(page)
			dec.decodeBinaries(page)
		}
		for i := range page {
			ev := &page[i]
			keep := true
			var err error
			if fc.SysVersioned != nil {
				keep, err = fc.SysVersioned.normalize(ev)
			}
			// One value that does not fit a column whose type changed
			// since costs its row, not the update.
			if err == nil && keep {
				err = s.add(ev)
			}
			if err != nil {
				if unread++; first == nil {
					first = err
				}
			}
		}
		return ctx.Err()
	})
	return unread, first, err
}

// keptRenamesSuffix ends the staged file that lists the columns a window
// renamed, beside the table's staged rows when it has any.
const keptRenamesSuffix = ".renames"

// keptLocks holds one mutex per baselines root (LockKeptRows).
var keptLocks sync.Map

// LockKeptRows makes the caller the only one in this process that changes the
// kept rows under baselinesRoot, until it calls what this returns. Two runs of
// one root would otherwise both rewrite the same earlier file, and a copy to
// the bucket made while rows are moved into place could send the record of
// what is kept without the rows it speaks of.
func LockKeptRows(baselinesRoot string) (unlock func()) {
	l, _ := keptLocks.LoadOrStore(filepath.Clean(baselinesRoot), &sync.Mutex{})
	mu := l.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// CommitKeptRows moves every file staged for snapshot under baselinesRoot
// beside its table's earlier kept rows, and removes the staging folder. It
// returns how many rows it added. Calling it again after a crash is safe:
// what it already moved is no longer staged.
func CommitKeptRows(ctx context.Context, baselinesRoot, snapshot string) (rows int64, err error) {
	return commitKeptRows(ctx, baselinesRoot, snapshot, nil)
}

// commitKeptRows is CommitKeptRows; done, when set, runs once every row is in
// place and before the staging folder goes, so a reader that finds no staging
// folder finds what done wrote.
func commitKeptRows(ctx context.Context, baselinesRoot, snapshot string, done func() error) (rows int64, err error) {
	defer LockKeptRows(baselinesRoot)()
	staging := baseline.KeptStagingDir(baselinesRoot, snapshot)
	var staged []string
	walkErr := filepath.WalkDir(staging, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p = strings.TrimSuffix(p, keptRenamesSuffix); !d.IsDir() && strings.HasSuffix(p, baseline.KeptFileSuffix) && !slices.Contains(staged, p) {
			staged = append(staged, p)
		}
		return nil
	})
	if errors.Is(walkErr, fs.ErrNotExist) {
		if done != nil {
			return 0, done()
		}
		return 0, nil
	}
	if walkErr != nil {
		return 0, fmt.Errorf("list staged kept rows: %w", walkErr)
	}
	sort.Strings(staged)
	if len(staged) > 0 {
		ddb, err := openKeptDuckDB(ctx)
		if err != nil {
			return 0, fmt.Errorf("open duckdb for kept rows: %w", err)
		}
		defer ddb.Close()
		for _, p := range staged {
			rel, err := filepath.Rel(staging, p)
			if err != nil {
				return rows, err
			}
			schema := filepath.Dir(rel)
			table := strings.TrimSuffix(filepath.Base(rel), baseline.KeptFileSuffix)
			tableDir := baseline.KeptTableDir(baselinesRoot, schema, table)
			n, err := commitKeptFile(ctx, ddb, p, tableDir, snapshot, snapshot)
			if err != nil {
				return rows, fmt.Errorf("kept rows of %s.%s: %w", schema, table, err)
			}
			if n > 0 {
				if err := os.Rename(p+baseline.KeptPKFileSuffix, filepath.Join(tableDir, baseline.KeptPKFileName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
					return rows, fmt.Errorf("kept rows of %s.%s: %w", schema, table, err)
				}
			}
			rows += n
			// The rows are in place whatever this gives: many small files
			// cost a reader time, not rows.
			if err := joinSmallKeptFiles(ctx, ddb, tableDir, snapshot); err != nil {
				slog.Warn("kept rows: small files could not be joined into one; the next update tries again",
					"table", schema+"."+table, "error", err)
			}
		}
	}
	if done != nil {
		if err := done(); err != nil {
			return rows, err
		}
	}
	if err := os.RemoveAll(staging); err != nil {
		slog.Warn("could not remove the staging folder of kept rows", "path", staging, "error", err)
	}
	return rows, nil
}

// openKeptDuckDB opens a session for the kept rows' files, under the memory of
// the job on ctx: a purge can delete more than the machine's.
func openKeptDuckDB(ctx context.Context) (*sql.DB, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	applyDuckDBTuning(ctx, db, duckdbutil.Tuning{})
	return db, nil
}

// commitKeptFile makes staged the table's newest kept-rows file, keeping the
// store at one row per key:
//
//  1. staged itself is reduced to the last row of each key, when a key is in
//     it twice (deleted, inserted again and deleted again inside one window),
//     and to the rows of the history that no earlier file has, less the ones
//     erased for good (reduceStagedKept);
//  2. every earlier file that holds a key of staged is written again without
//     those keys, under a new name (baseline.KeptRewrittenName), or removed
//     when nothing is left: the newer DELETE is the row's last image. A
//     file never changes under its name, and the new name says which file
//     it replaces; one that left nothing goes to the table's list of
//     removed files. That is how the copy in a bucket follows
//     (baseline.SyncKeptRows);
//  3. staged is renamed into place.
//
// An earlier file whose columns were renamed, or have another type now, is also
// written again with the table's columns, whether or not it holds a key of
// staged: a reader takes all the files together.
//
// 2 comes before 3 so that a crash between them loses nothing: the rows 2
// took out are still in the staged file, which the next run commits.
//
// name is the new file's name without its suffix, and run what the names of
// the files written again end with: for a refresh both are its snapshot.
func commitKeptFile(ctx context.Context, ddb *sql.DB, staged, tableDir, name, run string) (int64, error) {
	lit := keptFileLit
	pk := `"` + baseline.KeptPKColumn + `"`
	renames, err := readKeptRenames(staged)
	if err != nil {
		return 0, err
	}
	// staged may not exist (a rename in a window with no DELETE), or hold no
	// row and still say what the table's columns are now (addBefore).
	exists := true
	if _, err := os.Stat(staged); errors.Is(err, fs.ErrNotExist) {
		exists = false
	}
	if !exists && len(renames) == 0 {
		return 0, nil
	}
	names, err := baseline.KeptFileNames(tableDir)
	if err != nil {
		return 0, err
	}
	// What a run stopped between writing a file and removing the ones it
	// stands for left behind.
	names, replaced := baseline.CurrentKeptFiles(names)
	for _, name := range replaced {
		if err := removeKeptFile(tableDir, name); err != nil {
			return 0, err
		}
	}
	final := filepath.Join(tableDir, name+baseline.KeptFileSuffix)
	var total int64
	if exists {
		if total, err = reduceStagedKept(ctx, ddb, staged, tableDir, names, final); err != nil {
			return 0, err
		}
	}
	hasRows := total > 0
	var types map[string]string
	if exists {
		if types, err = keptFileTypes(ctx, ddb, staged); err != nil {
			return 0, err
		}
	}
	if !hasRows && len(names) == 0 {
		return 0, nil // the table never kept a row
	}
	if err := os.MkdirAll(tableDir, 0o755); err != nil {
		return 0, err
	}
	for _, name := range names {
		old := filepath.Join(tableDir, name)
		if old == final {
			// The same snapshot committed before (a run repeated by hand
			// over the same moment): the staged file replaces it whole.
			continue
		}
		var shared, oldRows int64
		if !hasRows {
			// The columns alone.
		} else if err := ddb.QueryRowContext(ctx, fmt.Sprintf(
			"SELECT count(*) FILTER (WHERE %s IN (SELECT %s FROM read_parquet(%s))), count(*) FROM read_parquet(%s)",
			pk, pk, lit(staged), lit(old))).Scan(&shared, &oldRows); err != nil {
			return 0, fmt.Errorf("compare with %s: %w", name, err)
		}
		again := baseline.KeptRewrittenName(name, run)
		selected := "*"
		if again != name { // else this run renamed them before a crash
			if selected, err = keptFileSelect(ctx, ddb, old, renames, types); err != nil {
				return 0, err
			}
		}
		if shared == 0 && selected == "*" {
			continue
		}
		if hasRows && shared == oldRows {
			if err := dropKeptFile(tableDir, name); err != nil {
				return 0, err
			}
			continue
		}
		if again == name {
			// Written again by this very snapshot's run before a crash: it
			// holds no key of staged any more, or shared would be 0.
			return 0, fmt.Errorf("%s was written again by this run and still holds its keys", name)
		}
		where := ""
		if hasRows {
			where = fmt.Sprintf("WHERE %s NOT IN (SELECT %s FROM read_parquet(%s)) ", pk, pk, lit(staged))
		}
		tmp := old + ".rewrite"
		if _, err := ddb.ExecContext(ctx, fmt.Sprintf(
			"COPY (SELECT %s FROM read_parquet(%s) %s) TO %s (FORMAT parquet, COMPRESSION zstd)",
			selected, lit(old), where, lit(tmp))); err != nil {
			_ = os.Remove(tmp)
			return 0, fmt.Errorf("write %s again for the keys deleted again or the columns changed: %w", name, err)
		}
		if err := os.Rename(tmp, filepath.Join(tableDir, again)); err != nil {
			return 0, err
		}
		if err := removeKeptFile(tableDir, name); err != nil {
			return 0, err
		}
		slog.Info("kept rows: an earlier file was written again, without keys that were deleted again or with the table's columns as they are now",
			"file", old, "keys", shared, "columns", selected != "*")
	}
	if !hasRows {
		return 0, nil
	}
	if err := os.Rename(staged, final); err != nil {
		return 0, err
	}
	return total, nil
}

// readKeptRenames is the renames staged beside a table's rows, nil for none.
func readKeptRenames(staged string) ([]renamedColumn, error) {
	body, err := os.ReadFile(staged + keptRenamesSuffix)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the staged renames: %w", err)
	}
	var out []renamedColumn
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("read the staged renames: %w", err)
	}
	return out, nil
}

// reduceStagedKept leaves in staged the last row of each key, and of the rows
// read from the history (keptHistorySeq) those no earlier file of the table
// has. It returns how many are left.
func reduceStagedKept(ctx context.Context, ddb *sql.DB, staged, tableDir string, names []string, final string) (int64, error) {
	pk := `"` + baseline.KeptPKColumn + `"`
	seq := `"` + baseline.KeptSeqColumn + `"`
	at := `"` + baseline.KeptDeletedAtColumn + `"`
	var total, distinct, history int64
	if err := ddb.QueryRowContext(ctx, fmt.Sprintf(
		"SELECT count(*), count(DISTINCT %s), count(*) FILTER (WHERE %s < 0) FROM read_parquet(%s)", pk, seq, keptFileLit(staged))).Scan(&total, &distinct, &history); err != nil {
		return 0, fmt.Errorf("read the staged rows: %w", err)
	}
	var earlier []string
	for _, n := range names {
		if p := filepath.Join(tableDir, n); p != final {
			earlier = append(earlier, keptFileLit(p))
		}
	}
	where := ""
	if history > 0 && len(earlier) > 0 {
		where = fmt.Sprintf("WHERE (s.%s >= 0 OR NOT EXISTS (SELECT 1 FROM (SELECT %s, %s FROM read_parquet([%s], union_by_name = true)) AS e WHERE e.%s = s.%s AND e.%s >= s.%s)) ",
			seq, pk, at, strings.Join(earlier, ", "), pk, pk, at, at)
	}
	erased, err := baseline.ReadKeptErased(tableDir)
	if err != nil {
		return 0, err
	}
	if len(erased) > 0 {
		word := "AND"
		if where == "" {
			word = "WHERE"
		}
		where += fmt.Sprintf("%s NOT EXISTS (SELECT 1 FROM %s AS x WHERE x.hash = sha256(s.%s) AND x.at >= s.%s) ", word, keptErasedRead(tableDir), pk, at)
	}
	if distinct == total && where == "" {
		return total, nil
	}
	tmp := staged + ".dedup"
	// The rows to keep are chosen by their numbers, which are unique in a
	// file, and copied in the order they have: whole rows are never sorted nor
	// held together, since a purge's can be larger than the memory there is.
	if _, err := ddb.ExecContext(ctx, fmt.Sprintf(
		"COPY (SELECT * FROM read_parquet(%s) WHERE %s IN (SELECT max(s.%s) FROM read_parquet(%s) AS s %sGROUP BY s.%s)) TO %s (FORMAT parquet, COMPRESSION zstd)",
		keptFileLit(staged), seq, seq, keptFileLit(staged), where, pk, keptFileLit(tmp))); err != nil {
		_ = os.Remove(tmp)
		return 0, fmt.Errorf("keep one row per key of the staged rows: %w", err)
	}
	if err := ddb.QueryRowContext(ctx, "SELECT count(*) FROM read_parquet("+keptFileLit(tmp)+")").Scan(&total); err != nil {
		_ = os.Remove(tmp)
		return 0, fmt.Errorf("count the staged rows: %w", err)
	}
	return total, os.Rename(tmp, staged)
}

// keptErasedRead is the table folder's list of erased keys as DuckDB reads it:
// hash and at, in epoch seconds.
func keptErasedRead(tableDir string) string {
	return fmt.Sprintf("read_csv(%s, delim = ' ', header = false, auto_detect = false, columns = {'hash': 'VARCHAR', 'at': 'BIGINT'})",
		keptFileLit(filepath.Join(tableDir, baseline.KeptErasedFileName)))
}

type keptColumnType struct{ name, typ string }

func keptFileColumnList(ctx context.Context, ddb *sql.DB, path string) ([]keptColumnType, error) {
	rows, err := ddb.QueryContext(ctx, "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet("+keptFileLit(path)+"))")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []keptColumnType
	for rows.Next() {
		var c keptColumnType
		if err := rows.Scan(&c.name, &c.typ); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// keptFileTypes is the type of each column of a kept-rows file, by name.
func keptFileTypes(ctx context.Context, ddb *sql.DB, path string) (map[string]string, error) {
	cols, err := keptFileColumnList(ctx, ddb, path)
	out := map[string]string{}
	for _, c := range cols {
		out[c.name] = c.typ
	}
	return out, err
}

// keptFileSelect is the select list that gives the columns of the kept-rows
// file at path the names renames gives them and the types the table has now,
// "*" when nothing changes. A value the new type cannot hold is NULL.
//
// A column the file holds under a new name already is an older one that was
// dropped since, so it goes; unless it is renamed too, as in a swap.
func keptFileSelect(ctx context.Context, ddb *sql.DB, path string, renames []renamedColumn, types map[string]string) (string, error) {
	if len(renames) == 0 && len(types) == 0 {
		return "*", nil
	}
	cols, err := keptFileColumnList(ctx, ddb, path)
	if err != nil {
		return "", err
	}
	to := map[string]string{}
	taken := map[string]bool{}
	for _, c := range cols {
		name := c.name
		for _, r := range renames {
			if strings.EqualFold(r.From, name) {
				name = r.To
			}
		}
		if name != c.name {
			to[c.name] = name
			taken[strings.ToLower(name)] = true
		}
	}
	quote := func(n string) string { return `"` + strings.ReplaceAll(n, `"`, `""`) + `"` }
	var list []string
	changed := false
	for _, c := range cols {
		name, renamed := to[c.name]
		if !renamed {
			if taken[strings.ToLower(c.name)] {
				continue
			}
			name = c.name
		}
		expr := quote(c.name)
		if typ, ok := types[name]; ok && typ != c.typ {
			expr, renamed = "TRY_CAST("+expr+" AS "+typ+")", true
		}
		if renamed {
			expr, changed = expr+" AS "+quote(name), true
		}
		list = append(list, expr)
	}
	if !changed {
		return "*", nil
	}
	return strings.Join(list, ", "), nil
}

// Joining. A purge leaves one small file per refresh, and every reader opens
// all of them, so once a table has keptJoinAt files under keptJoinSmall they
// are joined. Joining every time would write the same rows again and again;
// joining at a count writes each row about once per keptJoinAt refreshes
// until its file is no longer small.
const keptJoinAt = 24

// Variables so a test needs no 32 MB file.
var (
	keptJoinSmall int64 = 32 << 20
	keptJoinMost  int64 = 128 << 20
)

// joinSmallKeptFiles joins runs of neighbouring small files of one table.
// Only neighbours, since a joined file's name covers every snapshot between
// its first and its last; only files with the same columns, since a joined
// file has one set; and never the file of the snapshot being committed.
func joinSmallKeptFiles(ctx context.Context, ddb *sql.DB, tableDir, snapshot string) error {
	names, err := baseline.KeptFileNames(tableDir)
	if err != nil {
		return err
	}
	names, _ = baseline.CurrentKeptFiles(names)
	sizes := map[string]int64{}
	small := 0
	for _, n := range names {
		fi, err := os.Stat(filepath.Join(tableDir, n))
		if err != nil {
			return err
		}
		sizes[n] = fi.Size()
		if fi.Size() < keptJoinSmall && n != snapshot+baseline.KeptFileSuffix {
			small++
		}
	}
	if small < keptJoinAt {
		return nil
	}
	var run []string
	var runBytes int64
	var runColumns string
	flush := func() error {
		files := run
		run, runBytes, runColumns = nil, 0, ""
		if len(files) < 2 {
			return nil
		}
		return joinKeptFiles(ctx, ddb, tableDir, files)
	}
	for _, n := range names {
		if sizes[n] >= keptJoinSmall || n == snapshot+baseline.KeptFileSuffix {
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		cols, err := keptFileColumns(ctx, ddb, filepath.Join(tableDir, n))
		if err != nil {
			return err
		}
		if len(run) > 0 && (cols != runColumns || runBytes+sizes[n] > keptJoinMost) {
			if err := flush(); err != nil {
				return err
			}
		}
		run, runBytes, runColumns = append(run, n), runBytes+sizes[n], cols
	}
	return flush()
}

// keptFileColumns is a file's columns with their types, in order.
func keptFileColumns(ctx context.Context, ddb *sql.DB, path string) (string, error) {
	cols, err := keptFileColumnList(ctx, ddb, path)
	return fmt.Sprintf("%q", cols), err
}

// joinKeptFiles writes files, oldest first, as one, and removes them. The
// rows go by the time they were deleted, which is what a reader filters by.
func joinKeptFiles(ctx context.Context, ddb *sql.DB, tableDir string, files []string) error {
	lits := make([]string, len(files))
	for i, n := range files {
		lits[i] = keptFileLit(filepath.Join(tableDir, n))
	}
	from := "read_parquet([" + strings.Join(lits, ", ") + "])"
	joined := filepath.Join(tableDir, baseline.KeptJoinedName(files[0], files[len(files)-1]))
	tmp := joined + ".join"
	if _, err := ddb.ExecContext(ctx, fmt.Sprintf(
		`COPY (SELECT * FROM %s ORDER BY "%s", "%s") TO %s (FORMAT parquet, COMPRESSION zstd)`,
		from, baseline.KeptDeletedAtColumn, baseline.KeptSeqColumn, keptFileLit(tmp))); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("join %d files: %w", len(files), err)
	}
	var before, after int64
	if err := ddb.QueryRowContext(ctx, fmt.Sprintf("SELECT (SELECT count(*) FROM %s), (SELECT count(*) FROM read_parquet(%s))",
		from, keptFileLit(tmp))).Scan(&before, &after); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("count the joined rows: %w", err)
	}
	if before != after {
		_ = os.Remove(tmp)
		return fmt.Errorf("the joined file holds %d rows and its %d files hold %d", after, len(files), before)
	}
	if err := os.Rename(tmp, joined); err != nil {
		return err
	}
	for _, n := range files {
		if err := removeKeptFile(tableDir, n); err != nil {
			return err
		}
	}
	slog.Info("kept rows: small files joined into one", "file", joined, "files", len(files), "rows", after)
	return nil
}

// keptFileLit is a file's path as a DuckDB literal that names it alone.
func keptFileLit(path string) string {
	return "'" + strings.ReplaceAll(duckdbutil.FileGlob(path), "'", "''") + "'"
}

// recordKeptCoverage records that the run that published at kept every DELETE of
// its tables' windows. A table's window starts at the snapshot it was folded
// from (TableReport.sourceAt). mark is the run's event mark, "" when ids do not
// order the index's changes.
func recordKeptCoverage(baselinesRoot string, reports []*TableReport, at time.Time, mark string) error {
	var newest, lost time.Time
	for _, r := range reports {
		if r == nil {
			continue
		}
		if r.keptPending {
			// The record stays where it is, so the next refresh reads
			// again from there.
			return nil
		}
		if r.sourceAt.After(newest) {
			newest = r.sourceAt
		}
		if r.keptLost && r.sourceAt.After(lost) {
			lost = r.sourceAt
		}
	}
	if newest.IsZero() {
		return nil
	}
	cov, err := baseline.ReadKeptCoverage(baselinesRoot)
	if err != nil {
		// A record that cannot be read says nothing: start a new one, which
		// claims less and never more.
		slog.Warn("kept rows: the record of what they cover could not be read; it starts again from this update", "error", err)
		cov = baseline.KeptCoverage{}
	}
	if !cov.Through.IsZero() {
		// Every table's deletes since then are kept, but for a lost one's.
		newest = lost
	}
	return baseline.WriteKeptCoverage(baselinesRoot, cov.Next(newest, at, mark))
}

// keptSoFar is the record of what the kept rows under baselinesRoot cover,
// zero for none or one that cannot be read (which recordKeptCoverage says).
func keptSoFar(baselinesRoot string) baseline.KeptCoverage {
	cov, err := baseline.ReadKeptCoverage(baselinesRoot)
	if err != nil {
		return baseline.KeptCoverage{}
	}
	return cov
}

// dropKeptFile records that file name of tableDir went away with nothing in
// its place, and removes it. The record comes first: a file that is gone and
// not recorded would be brought back from the bucket. A file another one
// stands for needs no record, its name says so (baseline.CurrentKeptFiles).
func dropKeptFile(tableDir, name string) error {
	removed, err := baseline.ReadKeptRemoved(tableDir)
	if err != nil {
		return err
	}
	if !removed[name] {
		removed[name] = true
		if err := baseline.WriteKeptRemoved(tableDir, removed); err != nil {
			return err
		}
	}
	return removeKeptFile(tableDir, name)
}

func removeKeptFile(tableDir, name string) error {
	if err := os.Remove(filepath.Join(tableDir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// discardKeptStaging removes what a run that published nothing staged.
func discardKeptStaging(baselinesRoot, snapshot string) {
	if err := os.RemoveAll(baseline.KeptStagingDir(baselinesRoot, snapshot)); err != nil {
		slog.Warn("could not remove the staging folder of kept rows", "snapshot", snapshot, "error", err)
	}
}

// sweepKeptStaging deals with the staging folders earlier runs left under
// baselinesRoot, except skip's (the run that is starting): one whose snapshot
// is complete is committed, any other is removed, since its window is folded
// again by the run that publishes it.
func sweepKeptStaging(ctx context.Context, baselinesRoot, skip string) {
	root := filepath.Join(baseline.KeptRoot(baselinesRoot), baseline.KeptStagingDirName)
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	for _, e := range entries {
		if !e.IsDir() || e.Name() == skip {
			continue
		}
		// The marker itself, not baseline.SnapshotComplete: that one calls a
		// folder with no marker complete, and so a folder that is gone.
		if _, err := os.Stat(filepath.Join(baselinesRoot, e.Name(), baseline.SuccessMarker)); err == nil {
			n, err := CommitKeptRows(ctx, baselinesRoot, e.Name())
			if err != nil {
				slog.Warn("could not commit the kept rows an earlier run staged; they stay staged",
					"snapshot", e.Name(), "error", err)
				continue
			}
			slog.Info("kept rows an earlier run staged were committed", "snapshot", e.Name(), "rows", n)
			continue
		}
		discardKeptStaging(baselinesRoot, e.Name())
	}
}
