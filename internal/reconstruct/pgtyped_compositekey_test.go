package reconstruct

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// A table whose key is text then an integer: a snapshot stores id as a
// number and k as text, and every key is matched by the text of both.
var compRel = baseline.PGRelation{OID: 33152, PrimaryKey: []string{"k", "id"}, Columns: []baseline.PGColumn{
	{Name: "k", TypeOID: 25, TypeMod: -1, Type: "text", NotNull: true, Ordinal: 1},
	{Name: "id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 2},
	{Name: "v", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 3},
	{Name: "n", TypeOID: 23, TypeMod: -1, Type: "integer", Ordinal: 4},
}}

var compCols = []string{"k", "id", "v", "n"}

// compTypedList is the list a snapshot, a fold or a merge of this version
// writes for compRel, written out by hand.
const compTypedList = `{"v":3,"columns":{"id":"INTEGER","n":"INTEGER"},"key":["id"]}`

func compRows() [][]string {
	return [][]string{
		{"a|b", "1", "pipe", "10"},
		{`back\slash`, "1", "backslash", "11"},
		{"a|b", "2", "pipe two", "12"},
		{"", "0", "empty text part", foldNull},
		{`a\|b`, "1", "both", "13"},
		{"min", "-2147483648", "min", "-2147483648"},
		{"max", "2147483647", "max", "2147483647"},
	}
}

// compChanges: an update, a delete, an insert under a key of both escapes,
// and a key changed (the old deleted, the new inserted); then a second pair
// that deletes the insert and changes a key the first one wrote.
var compChanges = []map[string][]string{
	{
		pgdelta.KeyOf([]string{"a|b", "1"}):        {"a|b", "1", "changed", "20"},
		pgdelta.KeyOf([]string{`back\slash`, "1"}): nil,
		pgdelta.KeyOf([]string{`new|\`, "5"}):      {`new|\`, "5", "inserted", "21"},
		pgdelta.KeyOf([]string{"", "0"}):           nil,
		pgdelta.KeyOf([]string{"", "7"}):           {"", "7", "key changed", "22"},
	},
	{
		pgdelta.KeyOf([]string{`new|\`, "5"}): nil,
		pgdelta.KeyOf([]string{"a|b", "1"}):   {"a|b", "1", "again", "23"},
	},
}

func compFooter(t *testing.T) map[string]string {
	t.Helper()
	shape, err := compRel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	md := foldFooter(t, nil)
	md[baseline.MetaKeyPGRelation] = shape
	return md
}

// writeCompBase writes compRel's file at path, as text or as a snapshot of
// this version writes it.
func writeCompBase(t *testing.T, path string, typed bool) {
	t.Helper()
	var w interface {
		WriteRow([]string, []bool) error
		Close() error
	}
	var err error
	md := compFooter(t)
	if typed {
		cols := baseline.PGTypedColumns(compRel)
		enc, eerr := baseline.EncodePGTypedFor(compRel.PrimaryKey, cols)
		if eerr != nil || enc != compTypedList {
			t.Fatalf("the snapshot's list is %s, %v; want %s", enc, eerr, compTypedList)
		}
		md[baseline.MetaKeyPGTypedColumns] = enc
		w, err = baseline.NewPGWriter(path, compCols, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 2, Metadata: md})
	} else {
		w, err = baseline.NewWriter(path, rawTextColumns(compCols), baseline.WriterConfig{Compression: "none", RowGroupSize: 2, Metadata: md})
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range compRows() {
		v, n := foldSplit(r)
		if err := w.WriteRow(v, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// writeCompPair writes pair seq beside base, the rows it takes away looked
// up by their key's text, as a fold looks them up.
func writeCompPair(t *testing.T, duck *sql.DB, base string, seq int, changes map[string][]string) (dead, rows string) {
	t.Helper()
	keys := make([]string, 0, len(changes))
	for k := range changes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	at, err := pgdelta.BasePositionsOf(context.Background(), duck, base, compRel.PrimaryKey, keys)
	if err != nil {
		t.Fatal(err)
	}
	prev := ""
	if seq > 0 {
		prev = "run-" + string(rune('a'+seq-1))
	}
	dead, rows, _, err = pgdelta.WritePair(pgdelta.PairInput{
		BasePath: base, Seq: seq, Base: "base-1", Run: "run-" + string(rune('a'+seq)), PrevRun: prev,
		Columns: compCols, KeyColumns: compRel.PrimaryKey, Positions: at,
		Changes: func(yield func(pgdelta.Change) error) error {
			for _, k := range keys {
				c := pgdelta.Change{Key: k, Delete: changes[k] == nil}
				if !c.Delete {
					c.Values, c.Nulls = foldSplit(changes[k])
				}
				if err := yield(c); err != nil {
					return err
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("WritePair %d: %v", seq, err)
	}
	return dead, rows
}

// compWant is the rows the chain leaves, worked out here, each as
// "k|id|v|n" in PostgreSQL's text.
func compWant() []string {
	rows := map[string][]string{}
	for _, r := range compRows() {
		rows[pgdelta.KeyOf(r[:2])] = r
	}
	for _, c := range compChanges {
		for k, r := range c {
			if r == nil {
				delete(rows, k)
			} else {
				rows[k] = r
			}
		}
	}
	var out []string
	for _, r := range rows {
		out = append(out, compLine(r))
	}
	sort.Strings(out)
	return out
}

func compLine(r []string) string {
	parts := make([]string, len(r))
	for i, v := range r {
		if v == foldNull {
			v = "NULL"
		}
		parts[i] = v
	}
	return strings.Join(parts, "‖")
}

// compFile is the rows of the file at path, as compWant spells them.
func compFile(t *testing.T, duck *sql.DB, path string) []string {
	t.Helper()
	// By name: a file a fold writes holds its columns in another order.
	items := make([]string, len(compCols))
	for i, c := range compCols {
		items[i] = baseline.PGTextSQL(quoteIdent(c))
	}
	rows, err := duck.Query("SELECT " + strings.Join(items, ", ") + " FROM read_parquet(" + pgSQLLit(path) + ")")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		vals := make([]sql.NullString, len(compCols))
		ptrs := make([]any, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		r := make([]string, len(vals))
		for i, v := range vals {
			r[i] = foldNull
			if v.Valid {
				r[i] = v.String
			}
		}
		out = append(out, compLine(r))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

// A key of text and an integer, its text part holding | and \, through a
// fold of pairs: from a text base and from a typed one, with typed columns
// on and off, the folded file holds the rows the chain leaves, each key
// once, and reads again as a base.
func TestPGFoldCompositeKeyTyped(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	want := compWant()
	fold := func(typedBase bool) string {
		dir := t.TempDir()
		base := filepath.Join(dir, "public", "orders.parquet")
		writeCompBase(t, base, typedBase)
		var dead, rows []string
		for seq, c := range compChanges {
			d, r := writeCompPair(t, duck, base, seq, c)
			dead, rows = append(dead, d), append(rows, r)
		}
		key := pgKeyCheck{schema: "public", table: "orders", columns: compRel.PrimaryKey}
		folded, total, err := pgFoldPairIntoFile(ctx, duck, base, dead, rows, key, filepath.Join(dir, "next", "public", "orders.parquet"), compFooter(t))
		if err != nil {
			t.Fatalf("typed base %v: %v", typedBase, err)
		}
		if total != int64(len(want)) {
			t.Fatalf("typed base %v: %d rows, want %d", typedBase, total, len(want))
		}
		return folded
	}
	for _, typedBase := range []bool{false, true} {
		p := fold(typedBase)
		if got := compFile(t, duck, p); !reflect.DeepEqual(got, want) {
			t.Errorf("typed base %v: the fold holds\n%s\nwant\n%s", typedBase, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		requireRereadable(t, "fold", p, compTypedList)
		var k, id string
		if err := duck.QueryRow("SELECT typeof(k), typeof(id) FROM read_parquet("+pgSQLLit(p)+") LIMIT 1").Scan(&k, &id); err != nil || k != "VARCHAR" || id != "INTEGER" {
			t.Errorf("typed base %v: the fold holds k as %s and id as %s (%v)", typedBase, k, id, err)
		}
	}
	t.Setenv(baseline.PGTypedDisableEnv, "0")
	p := fold(true)
	t.Setenv(baseline.PGTypedDisableEnv, "")
	if got := compFile(t, duck, p); !reflect.DeepEqual(got, want) {
		t.Errorf("typed columns off: the fold holds\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	requireRereadable(t, "fold, typed columns off", p, "")
}

// The same key through the merge, which reads the base row by row: the
// same rows from a text base and a typed one, with typed columns on and
// off.
func TestMergeCompositeKeyTyped(t *testing.T) {
	str := func(s string) any { return s }
	pk := []metadata.ColumnMeta{{Name: "k", OrdinalPosition: 1, IsPK: true}, {Name: "id", OrdinalPosition: 2, IsPK: true}}
	// A fresh map for each merge: the merge takes each change out of it as
	// it applies it.
	newChanges := func() map[string]*query.ResultRow {
		changes := map[string]*query.ResultRow{}
		final := map[string][]string{}
		for _, c := range compChanges {
			for k, r := range c {
				final[k] = r
			}
		}
		for k, r := range final {
			if r == nil {
				changes[k] = &query.ResultRow{EventType: event.EventDelete, PKValues: k}
				continue
			}
			after := map[string]any{}
			for i, c := range compCols {
				if r[i] == foldNull {
					after[c] = nil
				} else {
					after[c] = str(r[i])
				}
			}
			et := event.EventUpdate
			if !strings.Contains(strings.Join(compLines(compRows()), "\n"), r[0]+"‖"+r[1]+"‖") {
				et = event.EventInsert
			}
			changes[k] = &query.ResultRow{EventType: et, PKValues: k, RowAfter: after}
		}
		return changes
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	run := func(typedBase bool) string {
		t.Helper()
		src := filepath.Join(t.TempDir(), "public", "orders.parquet")
		writeCompBase(t, src, typedBase)
		srcMeta, err := baseline.ReadParquetMetadata(src)
		if err != nil {
			t.Fatal(err)
		}
		snapDir := t.TempDir()
		at := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
		in := mergeInput{LocalBaselinePath: src, Schema: "public", Table: "orders", PKCols: pk, Changes: newChanges(),
			SnapshotDir: snapDir, SnapshotAt: at, PG: true, PGCutLSN: 0x1000, PGDeltaSince: at.Add(-time.Hour),
			SourceBaseline: baselineMeta{Path: src, Time: at.Add(-12 * time.Hour), Metadata: srcMeta}}
		if err := mergeBaselineIntoParquet(context.Background(), in, &TableReport{Schema: "public", Table: "orders"}); err != nil {
			t.Fatalf("typed base %v: %v", typedBase, err)
		}
		return filepath.Join(snapDir, "public", "orders.parquet")
	}
	want := compWant()
	for _, typedBase := range []bool{false, true} {
		p := run(typedBase)
		if got := compFile(t, duck, p); !reflect.DeepEqual(got, want) {
			t.Errorf("typed base %v: the merge holds\n%s\nwant\n%s", typedBase, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		requireRereadable(t, "merge", p, compTypedList)
	}
	t.Setenv(baseline.PGTypedDisableEnv, "0")
	p := run(true)
	t.Setenv(baseline.PGTypedDisableEnv, "")
	if got := compFile(t, duck, p); !reflect.DeepEqual(got, want) {
		t.Errorf("typed columns off: the merge holds\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	requireRereadable(t, "merge, typed columns off", p, "")
}

func compLines(rows [][]string) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = compLine(r)
	}
	return out
}
