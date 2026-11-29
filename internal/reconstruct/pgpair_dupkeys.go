package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"

	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// pgDuplicateKeysError is a table file and the chain beside it that,
// together, hold a key more than once where the file did not: a row of the
// file the chain replaces was not taken away by the chain's .pgdead files,
// so the old row and its replacement would both be in the table. The count
// of rows does not show it (pgPairRowCount): the row that should have gone
// and the row put in its place are each counted once. keys is how many keys
// are held too often, extra how many rows too many there are.
//
// A table read this way is never published: whoever finds it writes the
// table row by row instead (the merge), which holds one row per key.
type pgDuplicateKeysError struct {
	keys, extra int64
}

func (e *pgDuplicateKeysError) Error() string {
	return fmt.Sprintf("the table file and its delta together hold %d keys more than once (%d rows too many): "+
		"a row the delta replaces was not taken away from the file", e.keys, e.extra)
}

// pgChainDuplicateKeys is a *pgDuplicateKeysError when the table that the
// file at base and the chain beside it (dead and rows: its files, one entry
// per pair) leave holds a key more than once that base did not, nil when it
// does not. keyColumns are the table's key columns.
//
// Only the keys the chain holds a row of are looked at: a key the chain
// does not name is in the table as the file holds it, so the chain cannot
// have made it twice. That keeps the check to one read of the file's key
// columns, joined with the chain's keys, whatever the table's size, and it
// needs no key index: it runs with BINTRAIL_KEY_INDEX=0 and when the index
// was skipped for room on disk.
//
// Keys are compared as PostgreSQL's text of their columns, as the rows of
// the file and of the chain are put side by side (pgdelta.TextStateSQL). A
// row with a NULL in a key column is not a key PostgreSQL holds, and is
// left out on both sides, so two such rows are not taken for one key twice.
//
// A key the file already held more than once is not the chain's doing and
// is not an error here: rewriting the table would keep it as it is. It is
// logged, so a file that came that way is not silent.
func pgChainDuplicateKeys(ctx context.Context, duck *sql.DB, base string, dead, rows, keyColumns []string) error {
	if len(rows) == 0 || len(keyColumns) == 0 {
		return nil
	}
	cols := make([]string, len(keyColumns))
	notNull := make([]string, len(keyColumns))
	for i, c := range keyColumns {
		cols[i] = quoteIdent(c)
		notNull[i] = cols[i] + " IS NOT NULL"
	}
	on := func(l, r string) string {
		eq := make([]string, len(cols))
		for i, c := range cols {
			eq[i] = l + "." + c + " = " + r + "." + c
		}
		return strings.Join(eq, " AND ")
	}
	of := func(q string) string {
		out := make([]string, len(cols))
		for i, c := range cols {
			out[i] = q + "." + c
		}
		return strings.Join(out, ", ")
	}
	lit := func(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }
	files := make([]string, len(rows))
	for i, p := range rows {
		files[i] = lit(pgdelta.GlobLiteral(p))
	}
	// The keys the chain holds a row of, then the table's rows of those
	// keys, grouped: a key with more than one row is held too often.
	chainKeys := "SELECT DISTINCT " + strings.Join(cols, ", ") +
		" FROM read_parquet([" + strings.Join(files, ", ") + "], union_by_name=true, hive_partitioning=false)" +
		" WHERE " + strings.Join(notNull, " AND ")
	held := "SELECT " + of("bintrail_s") + ", count(*) AS bintrail_n" +
		" FROM (" + pgdelta.TextStateSQL(base, dead, rows) + ") AS bintrail_s" +
		" SEMI JOIN (" + chainKeys + ") AS bintrail_c ON " + on("bintrail_s", "bintrail_c") +
		" GROUP BY " + of("bintrail_s") + " HAVING count(*) > 1"
	var twice int64
	if err := duck.QueryRowContext(ctx, "SELECT count(*) FROM ("+held+")").Scan(&twice); err != nil {
		return fmt.Errorf("look for a key the table file and its delta hold twice: %w", err)
	}
	if twice == 0 {
		return nil
	}
	// Some key is held more than once: told apart from one the file
	// already held more than once, which only that key's rows of the file
	// say. Read only now, so a table with no such key pays one read.
	fileHeld := "SELECT " + of("bintrail_f") + ", count(*) AS bintrail_n" +
		" FROM (" + pgdelta.TextStateSQL(base, nil, nil) + ") AS bintrail_f" +
		" SEMI JOIN bintrail_h ON " + on("bintrail_f", "bintrail_h") +
		" GROUP BY " + of("bintrail_f")
	over := "bintrail_h.bintrail_n - greatest(coalesce(bintrail_g.bintrail_n, 0), 1)"
	var keys, extra, already int64
	err := duck.QueryRowContext(ctx, "WITH bintrail_h AS MATERIALIZED ("+held+"), bintrail_g AS ("+fileHeld+")"+
		" SELECT count(*) FILTER (WHERE "+over+" > 0), coalesce(sum("+over+") FILTER (WHERE "+over+" > 0), 0),"+
		" count(*) FILTER (WHERE coalesce(bintrail_g.bintrail_n, 0) > 1)"+
		" FROM bintrail_h LEFT JOIN bintrail_g ON "+on("bintrail_h", "bintrail_g")).Scan(&keys, &extra, &already)
	if err != nil {
		return fmt.Errorf("tell the keys the table file and its delta hold twice from the ones the file held twice: %w", err)
	}
	if already > 0 {
		slog.Warn("a PostgreSQL table file already holds some keys more than once; the update did not make them and does not mend them",
			"file", base, "keys", already)
	}
	if keys == 0 {
		return nil
	}
	return &pgDuplicateKeysError{keys: keys, extra: extra}
}
