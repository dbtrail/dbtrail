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
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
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
//   - a PostgreSQL window (its fold is another call site, pgtable.go);
//   - deletes of a window that ended in a full read of the table instead of
//     a refresh: no fold reads those events.

// keptSink receives the DELETE events of one table's window and writes their
// before-images to one staged file. The file is created at the first row, so
// a window with no DELETE leaves nothing. Not safe for concurrent use: one
// table is folded by one goroutine.
type keptSink struct {
	path           string
	schema, table  string
	createTableSQL string
	// pk is the table's primary key columns, written beside the staged file
	// for the readers (baseline.KeptPKFileName).
	pk []string
	// renamed and added are what the window's ALTER TABLE did, nil for
	// neither: an image from before it is written with the table's columns
	// after it, as the merge writes the table.
	renamed *renamedColumnsPlan
	added   *addedColumnsPlan

	w    *parquetTableWriter
	seq  int64
	rows int64
}

func newKeptSink(stagingDir, schema, table, createTableSQL string, pkCols []metadata.ColumnMeta) *keptSink {
	s := &keptSink{
		path:   filepath.Join(stagingDir, schema, table+baseline.KeptFileSuffix),
		schema: schema, table: table, createTableSQL: createTableSQL,
	}
	for _, c := range pkCols {
		s.pk = append(s.pk, c.Name)
	}
	return s
}

// add writes one DELETE's before-image. ev is the untrimmed event; its
// before-image is copied, not changed.
func (s *keptSink) add(ev *query.ResultRow) error {
	if ev.RowBefore == nil {
		// A DELETE with no image has nothing to keep (binlog_row_image is
		// not FULL, or an index row from before the column existed).
		return nil
	}
	if s.w == nil {
		cols, err := baseline.ParseSchemaText(s.createTableSQL)
		if err != nil {
			return fmt.Errorf("kept rows of %s.%s: parse the snapshot's CREATE TABLE: %w", s.schema, s.table, err)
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
	}
	image, err := s.renamed.apply(ev.RowBefore)
	if err != nil {
		return fmt.Errorf("kept rows of %s.%s: %w", s.schema, s.table, err)
	}
	row := maps.Clone(image)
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

// close finishes the staged file; discard removes it. Both are safe on a
// sink that wrote nothing.
//
// close also stages the window's renames, rows or none: the table's earlier
// kept rows are under the old names (commitKeptFile).
func (s *keptSink) close() error {
	if s.renamed != nil {
		body, err := json.Marshal(s.renamed.Columns)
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

// keptRenamesSuffix ends the staged file that lists the columns a window
// renamed, beside the table's staged rows when it has any.
const keptRenamesSuffix = ".renames"

// keptCommitMu serializes commits in one process: two runs of one baselines
// root would otherwise both rewrite the same earlier file.
var keptCommitMu sync.Mutex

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
	keptCommitMu.Lock()
	defer keptCommitMu.Unlock()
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
		ddb, err := sql.Open("duckdb", "")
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
			n, err := commitKeptFile(ctx, ddb, p, tableDir, snapshot)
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

// commitKeptFile makes staged the table's newest kept-rows file, keeping the
// store at one row per key:
//
//  1. staged itself is reduced to the last row of each key, when a key is in
//     it twice (deleted, inserted again and deleted again inside one window);
//  2. every earlier file that holds a key of staged is written again without
//     those keys, under a new name (baseline.KeptRewrittenName), or removed
//     when nothing is left: the newer DELETE is the row's last image. A
//     file never changes under its name, and the new name says which file
//     it replaces; one that left nothing goes to the table's list of
//     removed files. That is how the copy in a bucket follows
//     (baseline.SyncKeptRows);
//  3. staged is renamed into place.
//
// A window that renamed columns also writes every earlier file again with the
// new names, whether or not it holds a key of staged; staged itself may then
// not exist, for a window with no DELETE.
//
// 2 comes before 3 so that a crash between them loses nothing: the rows 2
// took out are still in the staged file, which the next run commits.
func commitKeptFile(ctx context.Context, ddb *sql.DB, staged, tableDir, snapshot string) (int64, error) {
	lit := keptFileLit
	pk := `"` + baseline.KeptPKColumn + `"`
	seq := `"` + baseline.KeptSeqColumn + `"`
	renames, err := readKeptRenames(staged)
	if err != nil {
		return 0, err
	}
	hasRows := true
	if _, err := os.Stat(staged); errors.Is(err, fs.ErrNotExist) && len(renames) > 0 {
		hasRows = false
	}
	var total, distinct int64
	if !hasRows {
		if _, err := os.Stat(tableDir); errors.Is(err, fs.ErrNotExist) {
			return 0, nil // the table never kept a row
		}
	} else if err := ddb.QueryRowContext(ctx, fmt.Sprintf(
		"SELECT count(*), count(DISTINCT %s) FROM read_parquet(%s)", pk, lit(staged))).Scan(&total, &distinct); err != nil {
		return 0, fmt.Errorf("read the staged rows: %w", err)
	}
	if hasRows && total == 0 {
		if err := os.Remove(staged); err != nil {
			return 0, err
		}
		hasRows = false
	}
	if !hasRows && len(renames) == 0 {
		return 0, nil
	}
	if distinct != total {
		tmp := staged + ".dedup"
		if _, err := ddb.ExecContext(ctx, fmt.Sprintf(
			"COPY (SELECT * FROM read_parquet(%s) QUALIFY row_number() OVER (PARTITION BY %s ORDER BY %s DESC) = 1 ORDER BY %s) TO %s (FORMAT parquet, COMPRESSION zstd)",
			lit(staged), pk, seq, seq, lit(tmp))); err != nil {
			_ = os.Remove(tmp)
			return 0, fmt.Errorf("keep one row per key of the staged rows: %w", err)
		}
		if err := os.Rename(tmp, staged); err != nil {
			return 0, err
		}
		total = distinct
	}
	if err := os.MkdirAll(tableDir, 0o755); err != nil {
		return 0, err
	}
	final := filepath.Join(tableDir, snapshot+baseline.KeptFileSuffix)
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
	for _, name := range names {
		old := filepath.Join(tableDir, name)
		if old == final {
			// The same snapshot committed before (a run repeated by hand
			// over the same moment): the staged file replaces it whole.
			continue
		}
		var shared, oldRows int64
		if !hasRows {
			// Renames alone.
		} else if err := ddb.QueryRowContext(ctx, fmt.Sprintf(
			"SELECT count(*) FILTER (WHERE %s IN (SELECT %s FROM read_parquet(%s))), count(*) FROM read_parquet(%s)",
			pk, pk, lit(staged), lit(old))).Scan(&shared, &oldRows); err != nil {
			return 0, fmt.Errorf("compare with %s: %w", name, err)
		}
		again := baseline.KeptRewrittenName(name, snapshot)
		selected := "*"
		if again != name { // else this run renamed them before a crash
			if selected, err = keptRenameSelect(ctx, ddb, old, renames); err != nil {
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
			"COPY (SELECT %s FROM read_parquet(%s) %sORDER BY %s, %s) TO %s (FORMAT parquet, COMPRESSION zstd)",
			selected, lit(old), where, `"`+baseline.KeptDeletedAtColumn+`"`, seq, lit(tmp))); err != nil {
			_ = os.Remove(tmp)
			return 0, fmt.Errorf("write %s again for the keys deleted again or the columns renamed: %w", name, err)
		}
		if err := os.Rename(tmp, filepath.Join(tableDir, again)); err != nil {
			return 0, err
		}
		if err := removeKeptFile(tableDir, name); err != nil {
			return 0, err
		}
		slog.Info("kept rows: an earlier file was written again, without keys that were deleted again or with columns that were renamed",
			"file", old, "keys", shared, "renamed", selected != "*")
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

// keptRenameSelect is the select list that gives the columns of the kept-rows
// file at path their new names, "*" when it has none of the old ones. A
// column the file holds under a new name already is an older one that was
// dropped since, so it goes; unless it is renamed too, as in a swap.
func keptRenameSelect(ctx context.Context, ddb *sql.DB, path string, renames []renamedColumn) (string, error) {
	if len(renames) == 0 {
		return "*", nil
	}
	rows, err := ddb.QueryContext(ctx, "SELECT column_name FROM (DESCRIBE SELECT * FROM read_parquet("+keptFileLit(path)+"))")
	if err != nil {
		return "", err
	}
	defer rows.Close()
	to := map[string]string{}
	gone := map[string]bool{}
	for _, c := range renames {
		to[c.From] = c.To
		gone[strings.ToLower(c.To)] = true
	}
	quote := func(n string) string { return `"` + strings.ReplaceAll(n, `"`, `""`) + `"` }
	var list []string
	renamed := false
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return "", err
		}
		switch n, ok := to[name]; {
		case ok:
			list, renamed = append(list, quote(name)+" AS "+quote(n)), true
		case !gone[strings.ToLower(name)]:
			list = append(list, quote(name))
		}
	}
	if err := rows.Err(); err != nil || !renamed {
		return "*", err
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
	rows, err := ddb.QueryContext(ctx, "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet("+keptFileLit(path)+"))")
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "%q %s\n", name, typ)
	}
	return b.String(), rows.Err()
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
// from (TableReport.sourceAt).
func recordKeptCoverage(baselinesRoot string, reports []*TableReport, at time.Time) error {
	var newest time.Time
	for _, r := range reports {
		if r != nil && r.sourceAt.After(newest) {
			newest = r.sourceAt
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
	return baseline.WriteKeptCoverage(baselinesRoot, cov.Next(newest, at))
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
