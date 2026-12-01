package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// A fold of a PostgreSQL table writes it typed (#3315): the columns a
// snapshot of the table would store as their type (baseline.PGTypedColumns
// of its recorded shape), read from PostgreSQL's text by the engine under
// the snapshot writer's rules (baseline.PGTypedFromTextSQL), and the list of
// them in the footer. A table holding a value those rules do not take is
// written as text, as a snapshot writes it. So a table keeps what a snapshot
// gave it across every fold, whether its base was text or typed.

// pgFoldTypedColumns are the columns a fold of a table whose recorded shape
// is shape stores typed: none when BINTRAIL_PG_TYPED_COPY turns them off, or
// when there is no shape to read them from (the table is written as text).
func pgFoldTypedColumns(shape string) map[string]string {
	if !baseline.PGTypedCopyOn(os.Getenv(baseline.PGTypedDisableEnv)) {
		return nil
	}
	rel, ok, err := baseline.ParsePGRelation(shape)
	if err != nil {
		// Checked before any fold starts (checkPGFoldable): reached only by
		// a caller that did not, and text is what the table was before.
		slog.Warn("a PostgreSQL fold could not read the table's recorded shape; it writes the table as text", "error", err)
		return nil
	}
	if !ok {
		return nil
	}
	return baseline.PGTypedColumns(rel)
}

// pgTypedFoldSQL is state, a statement of PostgreSQL's text, with the
// columns of typed read as their types.
func pgTypedFoldSQL(state string, typed map[string]string) string {
	names := make([]string, 0, len(typed))
	for n := range typed {
		names = append(names, n)
	}
	sort.Strings(names)
	items := make([]string, len(names))
	for i, n := range names {
		q := quoteIdent(n)
		items[i] = baseline.PGTypedFromTextSQL(q, typed[n]) + " AS " + q
	}
	return "SELECT * REPLACE (" + strings.Join(items, ", ") + ") FROM (" + state + ")"
}

// isPGNotTyped says whether err is a statement stopped by a value a typed
// column does not hold with the same text: the engine's error() raised with
// baseline.PGNotTypedMark. Only the message error() raises: an error that
// quotes the statement (a parser's or a binder's) holds the mark too, and is
// another failure.
func isPGNotTyped(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Invalid Input Error: "+baseline.PGNotTypedMark)
}

// withPGTyped is md with the footer key that lists typed, its key columns
// (of the shape md records) listed under "key" (baseline.EncodePGTypedFor).
func withPGTyped(md map[string]string, typed map[string]string) (map[string]string, error) {
	rel, ok, err := baseline.ParsePGRelation(md[baseline.MetaKeyPGRelation])
	if err != nil {
		return nil, fmt.Errorf("the table's recorded shape: %w", err)
	}
	if !ok && len(typed) > 0 {
		// pgFoldTypedColumns gives none without a shape: no caller gets
		// here, and a list whose key columns are unknown is never written.
		return nil, fmt.Errorf("columns stored typed with no recorded shape to name the key columns among them")
	}
	enc, err := baseline.EncodePGTypedFor(rel.PrimaryKey, typed)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(md)+1)
	for k, v := range md {
		out[k] = v
	}
	out[baseline.MetaKeyPGTypedColumns] = enc
	return out, nil
}

// pgKVMetadata is the KV_METADATA option of a COPY that writes md as the
// file's footer, "" for none.
func pgKVMetadata(md map[string]string) string {
	if len(md) == 0 {
		return ""
	}
	keys := make([]string, 0, len(md))
	for k := range md {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	kv := make([]string, len(keys))
	for i, k := range keys {
		kv[i] = pgSQLLit(k) + ": " + pgSQLLit(md[k])
	}
	return ", KV_METADATA {" + strings.Join(kv, ", ") + "}"
}

// pgTypedParquetOptions are the engine's options for a file it writes with
// typed columns: the second version of the format, whose encodings write a
// column of whole numbers or times as differences from the value before
// (the snapshot's writer does the same). With the first, on a 6,000,000-row
// table, the typed file came out larger than the text one.
const pgTypedParquetOptions = ", PARQUET_VERSION V2"

func pgSQLLit(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }

// pgRetypeFile writes the PostgreSQL table file at path, which the merge
// wrote as text, again with the columns a snapshot stores typed, in the same
// row order (or its key's, with PGSortedCopyEnv on) and with the same footer
// plus their list: the merge writes a row at a time as text, and the engine
// writes the stored columns in one pass. A table holding a value a typed
// column does not hold with the same text stays text: as it is, or written
// again in its key's order. Returns whether it was written typed, and why it
// was not put in its key's order when it should have been ("" when it was).
// An error leaves the columns as text (err is only of them, or ctx's).
func pgRetypeFile(ctx context.Context, path, shape string, tuning duckdbutil.Tuning) (isTyped bool, unsorted string, err error) {
	typed, key := pgFoldTypedColumns(shape), pgSortKey(shape)
	if len(typed) == 0 && len(key) == 0 {
		return false, "", nil
	}
	sorted := false
	defer func() {
		if err == nil || len(key) == 0 || ctx.Err() != nil {
			return
		}
		if !sorted && unsorted == "" {
			unsorted = "not written in the order of its key: " + err.Error()
		}
		if len(typed) == 0 {
			err = nil
		}
	}()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		return false, "", fmt.Errorf("open duckdb: %w", err)
	}
	defer duck.Close()
	applyDuckDBTuning(ctx, duck, tuning)
	md := map[string]string{}
	// The path as a name, not a pattern: a table named or*ders must not
	// read orders.
	lit := pgSQLLit(pgdelta.GlobLiteral(path))
	rows, err := duck.QueryContext(ctx, "SELECT decode(key), decode(value) FROM parquet_kv_metadata("+lit+")")
	if err != nil {
		return false, "", fmt.Errorf("read the footer of %s: %w", path, err)
	}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			rows.Close()
			return false, "", fmt.Errorf("read the footer of %s: %w", path, err)
		}
		md[k] = v
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, "", fmt.Errorf("read the footer of %s: %w", path, err)
	}
	if md[baseline.MetaKeyPGRelation] != shape {
		return false, "", fmt.Errorf("%s records another table shape than the fold's", path)
	}
	tmp := path + ".tmp-typed"
	defer os.Remove(tmp)
	srt := newPGSort(ctx, duck, shape, pgFilesSize(path))
	defer srt.done()
	write := func(options string, md map[string]string) func(string) error {
		return func(sel string) error {
			_, err := duck.ExecContext(ctx, fmt.Sprintf("COPY (%s) TO %s (FORMAT PARQUET, COMPRESSION '%s'%s%s)",
				sel, pgSQLLit(tmp), ParquetWriterCompression, options, pgKVMetadata(md)))
			return err
		}
	}
	clean := func() { os.Remove(tmp) }
	src := "SELECT * FROM read_parquet(" + lit + ", hive_partitioning=false)"
	var typedErr error
	written := false
	if len(typed) > 0 {
		mdTyped, err := withPGTyped(md, typed)
		if err != nil {
			return false, srt.why, err
		}
		err = pgTypedWriteFault()
		if err == nil {
			err = srt.copy(ctx, pgTypedFoldSQL(src, typed), write(pgTypedParquetOptions, mdTyped), clean)
		}
		switch {
		case err == nil:
			written = true
		case isPGNotTyped(err):
			slog.Warn("a PostgreSQL table holds a value a column the snapshot stores as its type has no single spelling for; it is written with every column as text", "path", path, "error", err)
		default:
			typedErr = fmt.Errorf("write the table with its typed columns: %w", localWriteErr(err))
		}
	}
	isTyped = written
	if !written {
		// As text, which the file is already: written again only for its
		// order.
		clean()
		if written, err = srt.try(ctx, src, write("", md)); err != nil || !written {
			return false, srt.why, errors.Join(typedErr, err)
		}
	}
	if err := func() error {
		var had, got int64
		if err := duck.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM read_parquet("+lit+")), (SELECT count(*) FROM read_parquet("+pgSQLLit(pgdelta.GlobLiteral(tmp))+"))").Scan(&had, &got); err != nil {
			return fmt.Errorf("count the rows of the table written again: %w", err)
		}
		if had != got {
			return fmt.Errorf("the table written again has %d rows, and the table it was written from %d", got, had)
		}
		if err := fsyncFile(tmp); err != nil {
			return err
		}
		if err := os.Rename(tmp, path); err != nil {
			return fmt.Errorf("put the table written again in place: %w", err)
		}
		return nil
	}(); err != nil {
		return false, srt.why, errors.Join(typedErr, err)
	}
	sorted = len(srt.key) > 0
	return isTyped, srt.why, typedErr
}

// pgTypedWriteFault is a seam: a test makes the typed write of a fold or a
// merge fail for a reason that is not a value, as a full disk or a refused
// statement would.
var pgTypedWriteFault = func() error { return nil }

// pgTypedFallbackNote is where a fold of pairs, which has no table report
// of its own, says that it wrote its table with every column as text
// because writing it typed failed, or in no order because sorting it did;
// writePGPair puts both in the table's report (TableReport.PGTypedFallback,
// PGSortFallback).
type pgTypedFallbackNote struct {
	mu   sync.Mutex
	why  string
	sort string
}

type pgTypedFallbackKey struct{}

// withPGTypedFallbackNote is ctx with a note a fold run under it fills.
func withPGTypedFallbackNote(ctx context.Context) (context.Context, *pgTypedFallbackNote) {
	n := &pgTypedFallbackNote{}
	return context.WithValue(ctx, pgTypedFallbackKey{}, n), n
}

// notePGTypedFallback records why in the note ctx carries, if any.
func notePGTypedFallback(ctx context.Context, why string) {
	if n, ok := ctx.Value(pgTypedFallbackKey{}).(*pgTypedFallbackNote); ok {
		n.mu.Lock()
		n.why = why
		n.mu.Unlock()
	}
}

// notePGSortFallback records why the fold is not in its key's order in the
// note ctx carries, if any.
func notePGSortFallback(ctx context.Context, why string) {
	if n, ok := ctx.Value(pgTypedFallbackKey{}).(*pgTypedFallbackNote); ok {
		n.mu.Lock()
		n.sort = why
		n.mu.Unlock()
	}
}

// unsorted is the reason recorded by notePGSortFallback, "" for none.
func (n *pgTypedFallbackNote) unsorted() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.sort
}

// String is the reason recorded, "" for none.
func (n *pgTypedFallbackNote) String() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.why
}
