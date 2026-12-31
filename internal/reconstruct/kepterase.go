package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// KeptErase says which of a table's kept rows to erase: the ones with one of
// Keys, or the ones whose columns have every value of Match. One of the two.
type KeptErase struct {
	// Keys are primary keys as the kept rows spell them: the value, or the
	// values of a key of several columns with a | between them.
	Keys []string
	// Match is column to value, compared as text.
	Match map[string]string
}

// ErrKeptEraseInput wraps what is wrong with a request, as opposed to what
// went wrong with it.
var ErrKeptEraseInput = errors.New("erase deleted rows")

// EraseKeptRows takes rows out of the kept rows of schema.table under root for
// good (baseline/kepterased.go), and says how many there were. With dryRun it
// only counts them. The caller sends the result to the bucket
// (baseline.SyncKeptRows), which removes the files that held them there.
//
// It does not touch the change history or the snapshots taken while the rows
// were in the table.
func EraseKeptRows(ctx context.Context, root, schema, table string, sel KeptErase, dryRun bool) (rows int64, err error) {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrKeptEraseInput}, args...)...)
	}
	if (len(sel.Keys) == 0) == (len(sel.Match) == 0) {
		return 0, bad("name the rows by key or by the value of a column, one of the two")
	}
	defer LockKeptRows(root)()
	dir := baseline.KeptTableDir(root, schema, table)
	files, columns, err := baseline.KeptFilesOf(root, schema, table)
	if err != nil {
		return 0, err
	}
	var where []string
	var args []any
	if len(sel.Keys) > 0 {
		marks := make([]string, len(sel.Keys))
		for i, k := range sel.Keys {
			marks[i], args = "?", append(args, k)
		}
		where = append(where, `"`+baseline.KeptPKColumn+`" IN (`+strings.Join(marks, ", ")+")")
	}
	names := make([]string, 0, len(sel.Match))
	for c := range sel.Match {
		names = append(names, c)
	}
	sort.Strings(names)
	for _, c := range names {
		if len(files) > 0 && !columns[strings.ToLower(c)] || strings.HasPrefix(strings.ToLower(c), "bintrail_") {
			return 0, bad("the deleted rows of %s.%s have no column %s", schema, table, c)
		}
		where, args = append(where, `CAST("`+strings.ReplaceAll(c, `"`, `""`)+`" AS VARCHAR) = ?`), append(args, sel.Match[c])
	}
	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		return 0, err
	}
	defer ddb.Close()
	pk := `"` + baseline.KeptPKColumn + `"`
	found := map[string]bool{}
	if len(files) > 0 {
		lits := make([]string, len(files))
		for i, f := range files {
			lits[i] = keptFileLit(f)
		}
		res, err := ddb.QueryContext(ctx, fmt.Sprintf("SELECT %s FROM read_parquet([%s], union_by_name = true) WHERE %s",
			pk, strings.Join(lits, ", "), strings.Join(where, " AND ")), args...)
		if err != nil {
			return 0, fmt.Errorf("look for the rows to erase: %w", err)
		}
		defer res.Close()
		for res.Next() {
			var key string
			if err := res.Scan(&key); err != nil {
				return 0, err
			}
			found[baseline.KeptErasedHash(key)] = true
			rows++
		}
		if err := res.Err(); err != nil {
			return 0, err
		}
	}
	if dryRun {
		return rows, nil
	}
	// The keys go on the list before their rows leave the files, so an erase
	// that stops half way brings nothing back, and goes on when asked again.
	// A key named by hand is listed with no row found too: its delete may be
	// in the history, or in the table still.
	for _, k := range sel.Keys {
		found[baseline.KeptErasedHash(k)] = true
	}
	if len(found) == 0 {
		return 0, nil
	}
	erased, err := baseline.ReadKeptErased(dir)
	if err != nil {
		return 0, err
	}
	now := time.Now().UTC()
	for h := range found {
		erased.Add(h, now)
	}
	if len(erased) > baseline.KeptErasedMost {
		return 0, bad("a table can have %d erased keys at most, and this would make %d", baseline.KeptErasedMost, len(erased))
	}
	if err := baseline.WriteKeptErased(dir, erased); err != nil {
		return 0, err
	}
	cov, err := baseline.ReadKeptCoverage(root)
	if err != nil {
		return 0, err
	}
	if cov.Through.IsZero() {
		cov.Through = now
	}
	run := keptRunName(cov.Through)
	keep := fmt.Sprintf("NOT EXISTS (SELECT 1 FROM %s AS x WHERE x.hash = sha256(s.%s) AND x.at >= s.\"%s\")",
		keptErasedRead(dir), pk, baseline.KeptDeletedAtColumn)
	for _, f := range files {
		var total, left int64
		if err := ddb.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*), count(*) FILTER (WHERE %s) FROM read_parquet(%s) AS s", keep, keptFileLit(f))).Scan(&total, &left); err != nil {
			return 0, fmt.Errorf("look for the rows to erase in %s: %w", filepath.Base(f), err)
		}
		switch {
		case left == total:
			continue
		case left == 0:
			if err := dropKeptFile(dir, filepath.Base(f)); err != nil {
				return 0, err
			}
			continue
		}
		tmp := f + ".rewrite"
		if _, err := ddb.ExecContext(ctx, fmt.Sprintf(`COPY (SELECT * FROM read_parquet(%s) AS s WHERE %s ORDER BY "%s", "%s") TO %s (FORMAT parquet, COMPRESSION zstd)`,
			keptFileLit(f), keep, baseline.KeptDeletedAtColumn, baseline.KeptSeqColumn, keptFileLit(tmp))); err != nil {
			_ = os.Remove(tmp)
			return 0, fmt.Errorf("write %s again without the erased rows: %w", filepath.Base(f), err)
		}
		if err := os.Rename(tmp, filepath.Join(dir, baseline.KeptRewrittenName(filepath.Base(f), run))); err != nil {
			return 0, err
		}
		if err := removeKeptFile(dir, filepath.Base(f)); err != nil {
			return 0, err
		}
	}
	slog.Info("kept rows: rows erased for good by request", "schema", schema, "table", table, "rows", rows)
	return rows, nil
}

// keptRunName ends the name of a file written again outside a refresh: newer
// than the files of the last one, through, and older than the next one's,
// which is how their names sort.
func keptRunName(through time.Time) string {
	return snapshotdir.Name(through) + "." + strconv.FormatInt(time.Now().UnixNano(), 10)
}
