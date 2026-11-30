package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// pgKeyCheck is what pgChainKeyFaults is told of a table: its key columns,
// in the order the index writes a key in (pgKeyNames), and its name, for
// the lines it logs.
type pgKeyCheck struct {
	schema, table string
	columns       []string
}

// pgChainKeysError is a table file and the chain beside it whose table
// cannot be trusted to be what the chain says, so it is never published:
// whoever finds it writes the table row by row instead (the merge), which
// holds one row per key and none for a deleted key. One or more of:
//
//   - twice: a key whose newest change in the chain is a row, held more than
//     once where the file held it once. A row of the file the chain replaces
//     was not taken away by the chain's .pgdead files, so the old row and its
//     replacement are both in the table. extra is how many rows too many.
//   - gone: a key whose newest change in the chain is a delete, still in the
//     table. The row of the file the chain deletes was not taken away.
//     goneRows is how many such rows are left.
//   - unbuiltChain: rows of the chain whose key, built from their own key
//     columns, is not the key they are filed under; unbuiltFile: rows of the
//     file the chain takes away whose key, built from the file's key
//     columns, is no key of the chain. Either way the keys of the file and
//     of the chain are not spelled alike (the order of the key's columns,
//     how a value is written, how a part is escaped), and the two counts
//     above, which are made by joining those keys, would see nothing.
//   - err: the check itself could not be made; nothing is known.
//
// The count of rows does not show any of it (pgPairRowCount): it counts the
// rows the .pgdead files take away, not the rows they should have.
type pgChainKeysError struct {
	twice, extra, gone, goneRows int64
	unbuiltChain, unbuiltFile    int64
	err                          error
}

func (e *pgChainKeysError) Error() string {
	if e.err != nil {
		return "the keys of the table file and its delta could not be checked: " + e.err.Error()
	}
	var parts []string
	if e.unbuiltChain > 0 || e.unbuiltFile > 0 {
		parts = append(parts, fmt.Sprintf("spell their keys differently (%s of the delta and %s of the file the delta takes away have no key the other side holds), so their key could not be built",
			plural(e.unbuiltChain, "row"), plural(e.unbuiltFile, "row")))
	}
	if e.twice > 0 {
		parts = append(parts, fmt.Sprintf("hold %s more than once (%s too many)", plural(e.twice, "key"), plural(e.extra, "row")))
	}
	if e.gone > 0 {
		parts = append(parts, fmt.Sprintf("still hold %s the delta deletes (%s)", plural(e.gone, "key"), plural(e.goneRows, "row")))
	}
	why := ": a row the delta replaces or deletes was not taken away from the file"
	if e.twice == 0 && e.gone == 0 {
		why = ""
	}
	return "the table file and its delta together " + strings.Join(parts, " and ") + why
}

func (e *pgChainKeysError) Unwrap() error { return e.err }

// logAttrs is the error's counts as a log line's fields.
func (e *pgChainKeysError) logAttrs() []any {
	return []any{"duplicate_keys", e.twice, "extra_rows", e.extra, "deleted_keys_kept", e.gone, "deleted_rows_kept", e.goneRows,
		"unbuilt_delta_rows", e.unbuiltChain, "unbuilt_file_rows", e.unbuiltFile, "check_failed", e.err != nil}
}

// pgFaultDetail is fault in words for a table's report.
func pgFaultDetail(fault *pgChainKeysError) string {
	if fault.err != nil {
		return "the delta could not be checked: " + fault.err.Error()
	}
	return fault.Error()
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
// pair) leave cannot be trusted (pgChainKeysError says how), nil when it
// can. A chain with no .pgnew file is nil: it puts nothing and deletes
// nothing.
//
// One read of the file's key columns, whatever the table's size: each row's
// key, whether the chain takes the row away, joined with the chain's keys
// and the op of each one's newest change. What is kept of that read is the
// rows the chain takes away and the rows of the chain's keys, so it holds
// what the chain holds. It needs no key index: it runs with
// BINTRAIL_KEY_INDEX=0 and when the index was skipped for room on disk.
//
// A key is compared as the index names it (pgdelta.KeyOf), as its bytes:
// on the file's side built from PostgreSQL's text of its key columns (as
// pgdelta.TextStateSQL reads them), on the chain's side the key each change
// is filed under, which is the only part of a delete a .pgnew file holds.
// Because a key spelled differently on the two sides would join with
// nothing and look like a chain with no fault, the check holds both sides
// to the spelling first: every row of the chain's newest changes that puts
// a row has the key its own columns make, and every row of the file a
// .pgdead takes away has a key of the chain.
//
// A row with a NULL in a key column has no key and is left out, so two
// such rows are not taken for one key twice.
//
// What the file already held is not the chain's doing and is not an error
// here, since rewriting the table row by row would keep it as it is: a key
// the file held n times may be there n times after a change, and n-1 times
// after a delete. It is logged, so a file that came that way is not silent.
func pgChainKeyFaults(ctx context.Context, duck *sql.DB, base string, dead, rows []string, key pgKeyCheck) error {
	if len(rows) == 0 {
		return nil
	}
	if len(key.columns) == 0 {
		return &pgChainKeysError{err: errors.New("no key columns to check them by")}
	}
	lit := func(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }
	keyOf := func(q string) string {
		parts := make([]string, len(key.columns))
		for i, c := range key.columns {
			parts[i] = `replace(replace(` + q + "." + quoteIdent(c) + `, '\', '\\'), '|', '\|')`
		}
		// NULL when a key column is NULL.
		return "encode(" + strings.Join(parts, " || '|' || ") + ")"
	}
	list := func(paths []string) string {
		q := make([]string, len(paths))
		for i, p := range paths {
			q[i] = lit(pgdelta.GlobLiteral(p))
		}
		return "[" + strings.Join(q, ", ") + "]"
	}
	put := "'" + pgdelta.OpPut + "'"
	src := "read_parquet(" + list(rows) + ", union_by_name=true, hive_partitioning=false)"
	// The chain's keys, each with the op of its newest change, how many rows
	// that change has (more than one is a pair that holds a key twice), and
	// how many of them, putting a row, do not make their own key.
	newest := "SELECT encode(" + pgdelta.KeyColumn + ") AS bintrail_k, max(" + pgdelta.SeqColumn + ") AS bintrail_s," +
		" arg_max(" + pgdelta.OpColumn + ", " + pgdelta.SeqColumn + ") AS bintrail_o FROM " + src + " GROUP BY 1"
	chain := "SELECT bintrail_m.bintrail_k, bintrail_m.bintrail_o, count(*) AS bintrail_nn," +
		" count(*) FILTER (WHERE bintrail_m.bintrail_o = " + put + " AND (" + keyOf("bintrail_n") + " IS NULL OR " + keyOf("bintrail_n") + " <> bintrail_m.bintrail_k)) AS bintrail_bad" +
		" FROM " + src + " AS bintrail_n JOIN (" + newest + ") AS bintrail_m" +
		" ON encode(bintrail_n." + pgdelta.KeyColumn + ") = bintrail_m.bintrail_k AND bintrail_n." + pgdelta.SeqColumn + " = bintrail_m.bintrail_s" +
		" GROUP BY bintrail_m.bintrail_k, bintrail_m.bintrail_o"
	// The file's rows: each one's key, and whether the chain takes it away.
	file := "SELECT bintrail_b.file_row_number AS bintrail_r, " + baseline.PGAllTextSQL("bintrail_b", "file_row_number") +
		" FROM read_parquet(" + lit(pgdelta.GlobLiteral(base)) + ", file_row_number=true, hive_partitioning=false) AS bintrail_b"
	gone := "false"
	deadJoin := ""
	if len(dead) > 0 {
		deadJoin = " LEFT JOIN (SELECT DISTINCT \"" + baseline.TableDeltaPosColumn + "\" AS bintrail_r FROM read_parquet(" + list(dead) + ", hive_partitioning=false)) AS bintrail_d" +
			" ON bintrail_d.bintrail_r = bintrail_f.bintrail_r"
		gone = "bintrail_d.bintrail_r IS NOT NULL"
	}
	fileRows := "SELECT " + keyOf("bintrail_f") + " AS bintrail_k, " + gone + " AS bintrail_dead FROM (" + file + ") AS bintrail_f" + deadJoin
	alive := "coalesce(bintrail_fk.bintrail_alive, 0)"
	had := "coalesce(bintrail_fk.bintrail_had, 0)"
	overPut := alive + " + bintrail_c.bintrail_nn - greatest(" + had + ", 1)"
	overGone := alive + " - greatest(" + had + " - 1, 0)"
	isPut := "bintrail_c.bintrail_o = " + put
	q := "WITH bintrail_c AS MATERIALIZED (" + chain + ")," +
		// Kept of the file: the rows the chain takes away, and the rows of
		// the chain's keys.
		" bintrail_j AS MATERIALIZED (SELECT bintrail_x.bintrail_dead, bintrail_y.bintrail_k FROM (" + fileRows + ") AS bintrail_x" +
		" LEFT JOIN bintrail_c AS bintrail_y ON bintrail_x.bintrail_k = bintrail_y.bintrail_k" +
		" WHERE bintrail_x.bintrail_dead OR bintrail_y.bintrail_k IS NOT NULL)," +
		" bintrail_fk AS (SELECT bintrail_k, count(*) FILTER (WHERE NOT bintrail_dead) AS bintrail_alive, count(*) AS bintrail_had" +
		" FROM bintrail_j WHERE bintrail_k IS NOT NULL GROUP BY 1)" +
		" SELECT" +
		" (SELECT coalesce(sum(bintrail_bad), 0) FROM bintrail_c)," +
		" (SELECT count(*) FROM bintrail_j WHERE bintrail_dead AND bintrail_k IS NULL)," +
		" count(*) FILTER (WHERE " + isPut + " AND " + overPut + " > 0)," +
		" coalesce(sum(" + overPut + ") FILTER (WHERE " + isPut + " AND " + overPut + " > 0), 0)," +
		" count(*) FILTER (WHERE NOT " + isPut + " AND " + overGone + " > 0)," +
		" coalesce(sum(" + overGone + ") FILTER (WHERE NOT " + isPut + " AND " + overGone + " > 0), 0)," +
		" count(*) FILTER (WHERE " + had + " > 1)" +
		" FROM bintrail_c LEFT JOIN bintrail_fk ON bintrail_c.bintrail_k = bintrail_fk.bintrail_k"
	var e pgChainKeysError
	var already int64
	if err := duck.QueryRowContext(ctx, q).Scan(&e.unbuiltChain, &e.unbuiltFile, &e.twice, &e.extra, &e.gone, &e.goneRows, &already); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		return &pgChainKeysError{err: err}
	}
	if already > 0 {
		slog.Warn("a PostgreSQL table file already holds some keys more than once; the update did not make them and does not mend them",
			"schema", key.schema, "table", key.table, "file", base, "keys", already)
	}
	if e.twice == 0 && e.gone == 0 && e.unbuiltChain == 0 && e.unbuiltFile == 0 {
		return nil
	}
	return &e
}
