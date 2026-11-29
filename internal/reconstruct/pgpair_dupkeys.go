package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"

	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// pgChainKeysError is a table file and the chain beside it that, together,
// leave a key in the table that the chain says is not there as it says:
//
//   - twice: a key whose newest change in the chain is a row, held more than
//     once where the file held it once. A row of the file the chain replaces
//     was not taken away by the chain's .pgdead files, so the old row and its
//     replacement are both in the table. extra is how many rows too many.
//   - gone: a key whose newest change in the chain is a delete, still in the
//     table. The row of the file the chain deletes was not taken away.
//     goneRows is how many such rows are left.
//
// The count of rows does not show either (pgPairRowCount): it counts the
// rows the .pgdead files take away, not the rows they should have.
//
// A table read this way is never published: whoever finds it writes the
// table row by row instead (the merge), which holds one row per key and
// none for a deleted key.
type pgChainKeysError struct {
	twice, extra, gone, goneRows int64
}

func (e *pgChainKeysError) Error() string {
	var parts []string
	if e.twice > 0 {
		parts = append(parts, fmt.Sprintf("hold %s more than once (%s too many)", plural(e.twice, "key"), plural(e.extra, "row")))
	}
	if e.gone > 0 {
		parts = append(parts, fmt.Sprintf("still hold %s the delta deletes (%s)", plural(e.gone, "key"), plural(e.goneRows, "row")))
	}
	return "the table file and its delta together " + strings.Join(parts, " and ") +
		": a row the delta replaces or deletes was not taken away from the file"
}

// plural is n and noun, with an s past one.
func plural(n int64, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// pgChainKeyFaults is a *pgChainKeysError when the table that the file at
// base and the chain beside it (dead and rows: its files, one entry per
// pair) leave holds a key twice that base did not, or a key the chain
// deletes; nil when it does neither. keyColumns are the table's key
// columns, in the order the index writes a key in (pgKeyNames).
//
// Only the keys the chain holds a change of are looked at: a key the chain
// does not name is in the table as the file holds it, so the chain cannot
// have made it wrong. That keeps the check to one read of the file's key
// columns, joined with the chain's keys, whatever the table's size, and it
// needs no key index: it runs with BINTRAIL_KEY_INDEX=0 and when the index
// was skipped for room on disk.
//
// A key is compared as the index names it (pgdelta.KeyOf), as its bytes:
// on the table's side built from PostgreSQL's text of its key columns, as
// the rows of the file and of the chain are put side by side
// (pgdelta.TextStateSQL), and on the chain's side the key each change is
// filed under, which is the only part of a delete a .pgnew file holds. The
// newest change of a key in the chain is the one that counts, as when the
// table is read. A row with a NULL in a key column has no key and is left
// out, so two such rows are not taken for one key twice.
//
// What the file already held is not the chain's doing and is not an error
// here, since rewriting the table row by row would keep it as it is: a key
// the file held n times may be there n times after a change, and n-1 times
// after a delete. It is logged, so a file that came that way is not silent.
func pgChainKeyFaults(ctx context.Context, duck *sql.DB, base string, dead, rows, keyColumns []string) error {
	if len(rows) == 0 || len(keyColumns) == 0 {
		return nil
	}
	lit := func(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }
	keyOf := func(q string) string {
		parts := make([]string, len(keyColumns))
		for i, c := range keyColumns {
			parts[i] = `replace(replace(` + q + "." + quoteIdent(c) + `, '\', '\\'), '|', '\|')`
		}
		// NULL when a key column is NULL.
		return "encode(" + strings.Join(parts, " || '|' || ") + ")"
	}
	files := make([]string, len(rows))
	for i, p := range rows {
		files[i] = lit(pgdelta.GlobLiteral(p))
	}
	src := "read_parquet([" + strings.Join(files, ", ") + "], union_by_name=true, hive_partitioning=false)"
	// The chain's keys and the op of each one's newest change, then the
	// table's rows of those keys, counted per key.
	chain := "SELECT encode(" + pgdelta.KeyColumn + ") AS bintrail_k, arg_max(" + pgdelta.OpColumn + ", " + pgdelta.SeqColumn + ") AS bintrail_o" +
		" FROM " + src + " GROUP BY 1"
	// Joined first, grouped after: only the rows of the chain's keys are
	// counted, never every key of the table.
	held := "SELECT bintrail_c.bintrail_k, bintrail_c.bintrail_o, count(*) AS bintrail_n FROM" +
		" (SELECT " + keyOf("bintrail_t") + " AS bintrail_k FROM (" + pgdelta.TextStateSQL(base, dead, rows) + ") AS bintrail_t) AS bintrail_s" +
		" JOIN (" + chain + ") AS bintrail_c ON bintrail_s.bintrail_k = bintrail_c.bintrail_k" +
		" GROUP BY bintrail_c.bintrail_k, bintrail_c.bintrail_o"
	wrong := "(bintrail_h.bintrail_o = '" + pgdelta.OpPut + "' AND bintrail_h.bintrail_n > 1) OR bintrail_h.bintrail_o <> '" + pgdelta.OpPut + "'"
	var suspect int64
	if err := duck.QueryRowContext(ctx, "SELECT count(*) FROM ("+held+") AS bintrail_h WHERE "+wrong).Scan(&suspect); err != nil {
		return fmt.Errorf("look for a key the table file and its delta hold wrongly: %w", err)
	}
	if suspect == 0 {
		return nil
	}
	// Some key is held wrongly: told apart from what the file already held,
	// which only that key's rows of the file say. Read only now, so a table
	// with no such key pays one read.
	fileHeld := "SELECT " + keyOf("bintrail_f") + " AS bintrail_k, count(*) AS bintrail_n" +
		" FROM (" + pgdelta.TextStateSQL(base, nil, nil) + ") AS bintrail_f" +
		" WHERE " + keyOf("bintrail_f") + " IN (SELECT bintrail_k FROM bintrail_w) GROUP BY 1"
	had := "coalesce(bintrail_g.bintrail_n, 0)"
	isPut := "bintrail_w.bintrail_o = '" + pgdelta.OpPut + "'"
	overPut := "bintrail_w.bintrail_n - greatest(" + had + ", 1)"
	overGone := "bintrail_w.bintrail_n - greatest(" + had + " - 1, 0)"
	var twice, extra, gone, goneRows, already int64
	err := duck.QueryRowContext(ctx, "WITH bintrail_w AS MATERIALIZED (SELECT * FROM ("+held+") AS bintrail_h WHERE "+wrong+"),"+
		" bintrail_g AS ("+fileHeld+")"+
		" SELECT count(*) FILTER (WHERE "+isPut+" AND "+overPut+" > 0),"+
		" coalesce(sum("+overPut+") FILTER (WHERE "+isPut+" AND "+overPut+" > 0), 0),"+
		" count(*) FILTER (WHERE NOT "+isPut+" AND "+overGone+" > 0),"+
		" coalesce(sum("+overGone+") FILTER (WHERE NOT "+isPut+" AND "+overGone+" > 0), 0),"+
		" count(*) FILTER (WHERE "+had+" > 1)"+
		" FROM bintrail_w LEFT JOIN bintrail_g ON bintrail_w.bintrail_k = bintrail_g.bintrail_k").Scan(&twice, &extra, &gone, &goneRows, &already)
	if err != nil {
		return fmt.Errorf("tell the keys the table file and its delta hold wrongly from what the file held: %w", err)
	}
	if already > 0 {
		slog.Warn("a PostgreSQL table file already holds some keys more than once; the update did not make them and does not mend them",
			"file", base, "keys", already)
	}
	if twice == 0 && gone == 0 {
		return nil
	}
	return &pgChainKeysError{twice: twice, extra: extra, gone: gone, goneRows: goneRows}
}
