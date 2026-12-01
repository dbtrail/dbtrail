package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// The order lines of these tests: the key is declared (w, d, o, n) and the
// table's columns are in another order, so a sort by the table's order, or
// by a key's text, gives another file than a sort by the key.
var lineRel = baseline.PGRelation{OID: 33920, PrimaryKey: []string{"w", "d", "o", "n"}, Columns: []baseline.PGColumn{
	{Name: "o", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 1},
	{Name: "d", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 2},
	{Name: "w", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 3},
	{Name: "n", TypeOID: 21, TypeMod: -1, Type: "smallint", NotNull: true, Ordinal: 4},
	{Name: "v", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 5},
}}

var lineCols = []string{"o", "d", "w", "n", "v"}

// lineKeyCols is the key in the table's order, which is how the index joins
// it (pgKeyNames).
var lineKeyCols = []string{"o", "d", "w", "n"}

var lineCheck = pgKeyCheck{schema: "public", table: "orders", columns: lineKeyCols}

// lineRows is count rows of lineRel mixed up, their warehouses 2, 10, 100 and
// on: in the order of their text they are in another one.
func lineRows(count int) [][]string {
	ws := []string{"2", "10", "100", "-3", "30", "4"}
	rows := make([][]string, count)
	for i := range rows {
		rows[i] = []string{fmt.Sprint(i / 60), fmt.Sprint(i / 6 % 10), ws[i%6], "1", fmt.Sprintf("row %d", i)}
	}
	rand.New(rand.NewPCG(3392, 1)).Shuffle(count, func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
	return rows
}

func relFooter(t *testing.T, rel baseline.PGRelation) map[string]string {
	t.Helper()
	shape, err := rel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	md := foldFooter(t, nil)
	md[baseline.MetaKeyPGRelation] = shape
	return md
}

func relCols(rel baseline.PGRelation) []string {
	out := make([]string, len(rel.Columns))
	for i, c := range rel.Columns {
		out[i] = c.Name
	}
	return out
}

// writeRelBase writes rel's file at path, as a snapshot of this version does
// (typed) or as text.
func writeRelBase(t *testing.T, path string, rel baseline.PGRelation, typed bool, rows [][]string) {
	t.Helper()
	md := relFooter(t, rel)
	cfg := baseline.WriterConfig{Compression: "none", RowGroupSize: 100_000, Metadata: md}
	var w interface {
		WriteRow([]string, []bool) error
		Close() error
	}
	var err error
	if typed {
		cols := baseline.PGTypedColumns(rel)
		if md[baseline.MetaKeyPGTypedColumns], err = baseline.EncodePGTypedFor(rel.PrimaryKey, cols); err != nil {
			t.Fatal(err)
		}
		w, err = baseline.NewPGWriter(path, relCols(rel), cols, cfg)
	} else {
		w, err = baseline.NewWriter(path, rawTextColumns(relCols(rel)), cfg)
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		v, n := foldSplit(r)
		if err := w.WriteRow(v, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// keyInTable is rel's key columns in the table's order.
func keyInTable(rel baseline.PGRelation) []string {
	var out []string
	for _, c := range relCols(rel) {
		for _, k := range rel.PrimaryKey {
			if k == c {
				out = append(out, c)
			}
		}
	}
	return out
}

// writeRelPair writes pair seq beside base: each row of put under its key,
// each key of gone deleted. The rows are looked up as an update does.
func writeRelPair(t *testing.T, duck *sql.DB, base string, rel baseline.PGRelation, seq int, put, gone [][]string) (dead, rows string) {
	t.Helper()
	keyCols := keyInTable(rel)
	cols := relCols(rel)
	keyOf := func(r []string) string {
		var parts []string
		for _, k := range keyCols {
			for i, c := range cols {
				if c == k {
					parts = append(parts, r[i])
				}
			}
		}
		return pgdelta.KeyOf(parts)
	}
	changes := map[string][]string{}
	for _, r := range put {
		changes[keyOf(r)] = r
	}
	for _, r := range gone {
		changes[keyOf(r)] = nil
	}
	keys := make([]string, 0, len(changes))
	for k := range changes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	at, err := pgdelta.BasePositionsOf(context.Background(), duck, base, keyCols, keys)
	if err != nil {
		t.Fatal(err)
	}
	prev := ""
	if seq > 0 {
		prev = fmt.Sprintf("run-%d", seq-1)
	}
	dead, rows, _, err = pgdelta.WritePair(pgdelta.PairInput{
		BasePath: base, Seq: seq, Base: "base-1", Run: fmt.Sprintf("run-%d", seq), PrevRun: prev,
		Columns: cols, KeyColumns: keyCols, Positions: at,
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

// outOfOrder is how many rows of the file are not after the one before them
// in the order of key, which is written as SQL.
func outOfOrder(t *testing.T, duck *sql.DB, path, key string) int {
	t.Helper()
	var n int
	q := "SELECT count(*) FROM (SELECT (" + key + ") AS k, lag((" + key + ")) OVER (ORDER BY file_row_number) AS p FROM read_parquet(" + pgSQLLit(path) + ", file_row_number=true)) WHERE p IS NOT NULL AND NOT (k > p)"
	if err := duck.QueryRow(q).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

const lineOrder = "row(w::INTEGER, d::INTEGER, o::INTEGER, n::INTEGER)"

// groupsHolding is how many of the file's row groups may hold value in col,
// by the smallest and largest value the footer gives, and how many it has.
func groupsHolding(t *testing.T, duck *sql.DB, path, col string, value int) (may, all int) {
	t.Helper()
	q := fmt.Sprintf("SELECT count(*) FILTER (WHERE stats_min_value::INTEGER <= %d AND stats_max_value::INTEGER >= %d), count(*) FROM parquet_metadata(%s) WHERE path_in_schema = '%s'",
		value, value, pgSQLLit(path), col)
	if err := duck.QueryRow(q).Scan(&may, &all); err != nil {
		t.Fatal(err)
	}
	return may, all
}

func openDuck(t *testing.T) *sql.DB {
	t.Helper()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { duck.Close() })
	return duck
}

// foldRelPairs writes the table base and the pairs leave to a file beside it,
// with the note its report would carry.
func foldRelPairs(t *testing.T, duck *sql.DB, base string, rel baseline.PGRelation, dead, rows []string) (string, *pgTypedFallbackNote) {
	t.Helper()
	ctx, note := withPGTypedFallbackNote(context.Background())
	dst := filepath.Join(t.TempDir(), "next", "public", "orders.parquet")
	folded, _, err := pgFoldPairIntoFile(ctx, duck, base, dead, rows, pgKeyCheck{"public", "orders", keyInTable(rel)}, dst, relFooter(t, rel))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(folded, dst); err != nil {
		t.Fatal(err)
	}
	return dst, note
}

// differ is how many rows, as PostgreSQL's text, one of two sources of rel's
// columns has and the other does not.
func differ(t *testing.T, duck *sql.DB, rel baseline.PGRelation, a, b string) int {
	t.Helper()
	items := make([]string, len(rel.Columns))
	for i, c := range relCols(rel) {
		items[i] = baseline.PGTextSQL("bintrail_x." + quoteIdent(c))
	}
	of := func(src string) string {
		return "SELECT " + strings.Join(items, ", ") + " FROM " + src + " AS bintrail_x"
	}
	var n int
	if err := duck.QueryRow("SELECT (SELECT count(*) FROM (" + of(a) + " EXCEPT ALL " + of(b) + ")) + (SELECT count(*) FROM (" + of(b) + " EXCEPT ALL " + of(a) + "))").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// fileSrc and stateSrc are what differ reads a file, and what a base and its
// pairs leave, from.
func fileSrc(path string) string { return "read_parquet(" + pgSQLLit(path) + ")" }

func stateSrc(base string, dead, rows []string) string {
	return "(" + pgdelta.TextStateSQL(base, dead, rows) + ")"
}

// column is the one column of q, in its order.
func column(t *testing.T, duck *sql.DB, q string) []string {
	t.Helper()
	rows, err := duck.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	return out
}

func TestPGSortedCopyOn(t *testing.T) {
	for raw, want := range map[string]bool{"": false, " ": false, "0": false, "false": false, "no": false, "OFF": false,
		"1": true, "true": true, " Yes ": true, "ON": true, "2": false, "sorted": false} {
		if got := pgSortedCopyOn(raw); got != want {
			t.Errorf("%q: %v, want %v", raw, got, want)
		}
	}
}

func TestPGSortKey(t *testing.T) {
	shape := func(r baseline.PGRelation) string {
		s, err := r.Encode()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	noKey, gen, dup := lineRel, lineRel, lineRel
	noKey.PrimaryKey = nil
	gen.PrimaryKey = []string{"w", "generated"}
	dup.Columns = append(append([]baseline.PGColumn{}, lineRel.Columns...), baseline.PGColumn{Name: "W", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 6})
	cases := map[string]struct {
		shape string
		want  []string
	}{
		"the key's own order":            {shape(lineRel), []string{"w", "d", "o", "n"}},
		"no key":                         {shape(noKey), nil},
		"a key column not in the file":   {shape(gen), nil},
		"names that differ only in case": {shape(dup), nil},
		"no shape":                       {"", nil},
		"a shape that does not read":     {"{", nil},
	}
	t.Setenv(PGSortedCopyEnv, "1")
	for name, c := range cases {
		if got := pgSortKey(c.shape); !reflect.DeepEqual(got, c.want) && len(got)+len(c.want) > 0 {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
	t.Setenv(PGSortedCopyEnv, "")
	if got := pgSortKey(shape(lineRel)); got != nil {
		t.Errorf("off: %v", got)
	}
}

// The heart of #3392: a fold of pairs with the switch on leaves the same
// table as with it off, its rows in the order of the key, so a filter on the
// key's first column is ruled out by most row groups and, off, by none. From
// a text base and from a typed one, with typed columns on and off. The file
// is then a base like any other: its rows are found by key with the index
// and without, and a second fold of a pair on it is in order again.
func TestPGFoldInKeyOrder(t *testing.T) {
	duck := openDuck(t)
	t.Setenv(PGSortedCopyEnv, "")
	const n = 400_000
	rows := lineRows(n)
	put := [][]string{{"5", "5", "2", "1", "changed"}, {"-7", "3", "10", "2", "new"}, {"999999", "0", "-3", "1", "last of its warehouse"}}
	for _, c := range []struct {
		name             string
		typedBase, typed bool
	}{{"typed base", true, true}, {"text base", false, true}, {"typed columns off", true, false}} {
		t.Run(c.name, func(t *testing.T) {
			if !c.typed {
				t.Setenv(baseline.PGTypedDisableEnv, "0")
			}
			base := filepath.Join(t.TempDir(), "public", "orders.parquet")
			writeRelBase(t, base, lineRel, c.typedBase, rows)
			d0, r0 := writeRelPair(t, duck, base, lineRel, 0, put, rows[:50])
			d1, r1 := writeRelPair(t, duck, base, lineRel, 1, [][]string{{"-7", "3", "10", "2", "new, again"}}, rows[50:60])
			dead, news := []string{d0, d1}, []string{r0, r1}
			state := stateSrc(base, dead, news)

			off, note := foldRelPairs(t, duck, base, lineRel, dead, news)
			if note.unsorted() != "" {
				t.Fatalf("off: the note says %q", note.unsorted())
			}
			t.Setenv(PGSortedCopyEnv, "1")
			on, note := foldRelPairs(t, duck, base, lineRel, dead, news)
			if note.unsorted() != "" || note.String() != "" {
				t.Fatalf("on: the note says %q, %q", note.unsorted(), note.String())
			}
			for name, p := range map[string]string{"off": off, "on": on} {
				if d := differ(t, duck, lineRel, fileSrc(p), state); d != 0 {
					t.Fatalf("%s: the file and what the chain leaves differ in %d rows", name, d)
				}
			}
			order := lineOrder
			if !c.typed {
				// Text columns: in the order of their bytes, the order
				// the footer's smallest and largest are of.
				order = "row(encode(w), encode(d), encode(o), encode(n))"
			}
			if bad := outOfOrder(t, duck, on, order); bad != 0 {
				t.Fatalf("on: %d rows out of the key's order", bad)
			}
			if bad := outOfOrder(t, duck, off, order); bad < n/4 {
				t.Fatalf("off: only %d rows out of order: the test says nothing", bad)
			}
			if c.typed {
				for _, g := range []struct {
					path string
					on   bool
				}{{on, true}, {off, false}} {
					may, all := groupsHolding(t, duck, g.path, "w", 100)
					t.Logf("sorted %v: %d of %d row groups may hold w = 100", g.on, may, all)
					// The last row group of the file in no order is the few
					// rows the pairs put.
					if all < 4 || (g.on && may > 2) || (!g.on && may < 4) {
						t.Fatalf("sorted %v: %d of %d row groups may hold w = 100", g.on, may, all)
					}
				}
			}
			// The same footer, keys and values.
			if a, b := kvOf(t, duck, off), kvOf(t, duck, on); !reflect.DeepEqual(a, b) {
				t.Fatalf("the footers differ:\noff %v\non  %v", a, b)
			}
			// Its rows by key, by the join and by the index.
			var keys []string
			for _, r := range rows[100:140] {
				keys = append(keys, pgdelta.KeyOf(r[:4]))
			}
			byJoin, err := pgdelta.BasePositionsOf(context.Background(), duck, on, lineKeyCols, keys)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := pgdelta.BuildKeyIndex(context.Background(), on, lineKeyCols, duckdbutil.Tuning{}); err != nil {
				t.Fatal(err)
			}
			used := pgdelta.KeyIndexLookups()
			byIndex, err := pgdelta.BasePositionsOf(context.Background(), duck, on, lineKeyCols, keys)
			if err != nil {
				t.Fatal(err)
			}
			if pgdelta.KeyIndexLookups() == used || len(byJoin) != 40 || !reflect.DeepEqual(byJoin, byIndex) {
				t.Fatalf("by the join %d, by the index %d (used %v)", len(byJoin), len(byIndex), pgdelta.KeyIndexLookups() != used)
			}
			for k, pos := range byIndex {
				var got string
				if err := duck.QueryRow(fmt.Sprintf("SELECT concat_ws('|', o, d, w, n) FROM read_parquet(%s, file_row_number=true) WHERE file_row_number = %d", pgSQLLit(on), pos)).Scan(&got); err != nil || got != k {
					t.Fatalf("row %d is %q (%v), want %q", pos, got, err, k)
				}
			}
			// A second fold, of a pair on the file in order; the switch off
			// leaves what its state gives, on puts it in order again.
			d2, r2 := writeRelPair(t, duck, on, lineRel, 0, [][]string{{"-8", "9", "-3", "1", "second"}, {"7", "0", "100", "9", "second"}}, rows[200:220])
			state2 := stateSrc(on, []string{d2}, []string{r2})
			again, _ := foldRelPairs(t, duck, on, lineRel, []string{d2}, []string{r2})
			if differ(t, duck, lineRel, fileSrc(again), state2) != 0 {
				t.Fatal("the second fold holds other rows than its chain leaves")
			}
			if bad := outOfOrder(t, duck, again, order); bad != 0 {
				t.Fatalf("the second fold: %d rows out of order", bad)
			}
			t.Setenv(PGSortedCopyEnv, "0")
			back, _ := foldRelPairs(t, duck, on, lineRel, []string{d2}, []string{r2})
			if differ(t, duck, lineRel, fileSrc(back), state2) != 0 {
				t.Fatal("turned off again: the fold holds other rows than its chain leaves")
			}
		})
	}
}

// kvOf is a file's footer, key by key.
func kvOf(t *testing.T, duck *sql.DB, path string) map[string]string {
	t.Helper()
	rows, err := duck.Query("SELECT decode(key), decode(value) FROM parquet_kv_metadata(" + pgSQLLit(path) + ")")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			t.Fatal(err)
		}
		out[k] = v
	}
	return out
}

// Keys of text, of text and a bigint, tables of one row and of none: the
// rows are in the order of the text's bytes, whatever PostgreSQL's collation
// says, and the whole numbers of a mixed key in the order of their value.
func TestPGFoldInKeyOrderOtherKeys(t *testing.T) {
	t.Setenv(PGSortedCopyEnv, "1")
	duck := openDuck(t)
	text := baseline.PGRelation{OID: 33921, PrimaryKey: []string{"k"}, Columns: []baseline.PGColumn{
		{Name: "k", TypeOID: 25, TypeMod: -1, Type: "text", NotNull: true, Ordinal: 1},
		{Name: "v", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 2}}}
	mixed := baseline.PGRelation{OID: 33922, PrimaryKey: []string{"k", "ID"}, Columns: []baseline.PGColumn{
		{Name: "v", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 1},
		{Name: "ID", TypeOID: 20, TypeMod: -1, Type: "bigint", NotNull: true, Ordinal: 2},
		{Name: "k", TypeOID: 25, TypeMod: -1, Type: "text", NotNull: true, Ordinal: 3}}}
	odd := baseline.PGRelation{OID: 33923, PrimaryKey: []string{`a"b`, "all"}, Columns: []baseline.PGColumn{
		{Name: `a"b`, TypeOID: 25, TypeMod: -1, Type: "text", NotNull: true, Ordinal: 1},
		{Name: "all", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 2}}}
	noKey := text
	noKey.PrimaryKey = nil
	for _, c := range []struct {
		name string
		rel  baseline.PGRelation
		rows [][]string
		want []string // the first column of the key, or the row, in file order
		sel  string
	}{
		{"text", text, [][]string{{"z", "1"}, {"é", "2"}, {"a", "3"}, {"B", "4"}, {"", "5"}, {"10", "6"}, {"2", "7"}, {" a", "8"}},
			[]string{"", " a", "10", "2", "B", "a", "z", "é"}, "k"},
		{"text and bigint", mixed, [][]string{{"1", "10", "a"}, {"2", "-9223372036854775808", "b"}, {"3", "2", "a"}, {"4", "9223372036854775807", "B"}, {"5", "100", "a"}},
			[]string{"B 9223372036854775807", "a 2", "a 10", "a 100", "b -9223372036854775808"}, `k || ' ' || "ID"`},
		{"names that need quoting", odd, [][]string{{"b", "10"}, {"b", "9"}, {"a", "1"}}, []string{"a1", "b9", "b10"}, `"a""b" || "all"`},
		// PostgreSQL gives no NULL in a key; a file that held one keeps its
		// row, last.
		{"a NULL in the key", text, [][]string{{foldNull, "1"}, {"b", "2"}, {"a", "3"}}, []string{"a", "b", "NULL"}, "coalesce(k, 'NULL')"},
		{"one row", text, [][]string{{"x", "1"}}, []string{"x"}, "k"},
		{"no rows", text, nil, nil, "k"},
		{"no key", noKey, [][]string{{"z", "1"}, {"a", "2"}, {"m", "3"}}, []string{"z", "a", "m"}, "k"},
	} {
		t.Run(c.name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "public", "orders.parquet")
			writeRelBase(t, base, c.rel, false, c.rows)
			p, note := foldRelPairs(t, duck, base, c.rel, nil, nil)
			if note.unsorted() != "" || note.String() != "" {
				t.Fatalf("the note says %q, %q", note.unsorted(), note.String())
			}
			got := column(t, duck, "SELECT "+c.sel+" FROM read_parquet("+pgSQLLit(p)+", file_row_number=true) ORDER BY file_row_number")
			if !reflect.DeepEqual(got, append([]string{}, c.want...)) {
				t.Fatalf("in file order %q, want %q", got, c.want)
			}
		})
	}
}

// A table with a value no typed column holds is text, and in order too.
func TestPGFoldInKeyOrderOfAValueNotTyped(t *testing.T) {
	t.Setenv(PGSortedCopyEnv, "1")
	duck := openDuck(t)
	rel := baseline.PGRelation{OID: 33924, PrimaryKey: []string{"id"}, Columns: []baseline.PGColumn{
		{Name: "id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 1},
		{Name: "tm", TypeOID: 1083, TypeMod: -1, Type: "time without time zone", Ordinal: 2}}}
	base := filepath.Join(t.TempDir(), "public", "orders.parquet")
	writeRelBase(t, base, rel, false, [][]string{{"2", "24:00:00"}, {"10", "01:00:00"}, {"1", "02:00:00"}})
	p, note := foldRelPairs(t, duck, base, rel, nil, nil)
	if note.unsorted() != "" || note.String() != "" {
		t.Fatalf("the note says %q, %q", note.unsorted(), note.String())
	}
	if _, ok := footerKey(t, duck, p, baseline.MetaKeyPGTypedColumns); ok {
		t.Fatal("the table is stored typed")
	}
	if got := column(t, duck, "SELECT id FROM read_parquet("+pgSQLLit(p)+", file_row_number=true) ORDER BY file_row_number"); !reflect.DeepEqual(got, []string{"1", "10", "2"}) {
		t.Fatalf("in file order %q", got)
	}
}

// mergeRel runs the full merge over rel's file at src with no change but
// one, and returns the file written and its report.
func mergeRel(t *testing.T, src string, rel baseline.PGRelation, change *query.ResultRow) (string, *TableReport) {
	t.Helper()
	srcMeta, err := baseline.ReadParquetMetadata(src)
	if err != nil {
		t.Fatal(err)
	}
	var pk []metadata.ColumnMeta
	for i, k := range keyInTable(rel) {
		pk = append(pk, metadata.ColumnMeta{Name: k, OrdinalPosition: i + 1, IsPK: true})
	}
	snapDir := t.TempDir()
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	in := mergeInput{LocalBaselinePath: src, Schema: "public", Table: "orders", PKCols: pk,
		Changes:     map[string]*query.ResultRow{change.PKValues: change},
		SnapshotDir: snapDir, SnapshotAt: at, PG: true, PGCutLSN: 0x1000, PGDeltaSince: at.Add(-time.Hour),
		SourceBaseline: baselineMeta{Path: src, Time: at.Add(-12 * time.Hour), Metadata: srcMeta}}
	rep := &TableReport{Schema: "public", Table: "orders"}
	if err := mergeBaselineIntoParquet(context.Background(), in, rep); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(snapDir, "public", "orders.parquet"), rep
}

// The full merge, whose file the engine writes again: in order with the
// switch on, typed and as text (typed columns off, and a typed write that
// fails), with the same rows as off, and its key index names the rows of
// the file published.
func TestPGMergeInKeyOrder(t *testing.T) {
	duck := openDuck(t)
	t.Setenv(PGSortedCopyEnv, "")
	rows := lineRows(5000)
	src := filepath.Join(t.TempDir(), "public", "orders.parquet")
	writeRelBase(t, src, lineRel, true, rows)
	change := func() *query.ResultRow {
		return &query.ResultRow{EventType: event.EventInsert, PKValues: "7|3|-9|1",
			RowAfter: map[string]any{"o": "7", "d": "3", "w": "-9", "n": "1", "v": "new"}}
	}
	off, _ := mergeRel(t, src, lineRel, change())
	if bad := outOfOrder(t, duck, off, lineOrder); bad < 1000 {
		t.Fatalf("off: only %d rows out of order", bad)
	}
	t.Setenv(PGSortedCopyEnv, "1")
	check := func(name, order string, wantTyped bool) *TableReport {
		t.Helper()
		p, rep := mergeRel(t, src, lineRel, change())
		if d := differ(t, duck, lineRel, fileSrc(p), fileSrc(off)); d != 0 {
			t.Fatalf("%s: %d rows differ from the merge without the switch", name, d)
		}
		if order != "" {
			if bad := outOfOrder(t, duck, p, order); bad != 0 {
				t.Fatalf("%s: %d rows out of order", name, bad)
			}
		} else if bad := outOfOrder(t, duck, p, lineOrder); bad < 1000 {
			t.Fatalf("%s: only %d rows out of order", name, bad)
		}
		if _, typed := footerKey(t, duck, p, baseline.MetaKeyPGTypedColumns); typed != wantTyped {
			t.Fatalf("%s: typed %v", name, typed)
		}
		used := pgdelta.KeyIndexLookups()
		at, err := pgdelta.BasePositionsOf(context.Background(), duck, p, lineKeyCols, []string{"7|3|-9|1"})
		if err != nil || pgdelta.KeyIndexLookups() == used {
			t.Fatalf("%s: the key index beside the file was not used (%v)", name, err)
		}
		if pos, ok := at["7|3|-9|1"]; !ok || (order == lineOrder && pos != 0) {
			t.Fatalf("%s: the new row is at %v", name, at)
		}
		if left := filesIn(t, filepath.Dir(p)); len(left) != 2 {
			t.Fatalf("%s: left in the folder: %v", name, left)
		}
		return rep
	}
	// The footer says the same on and off: what a fold reads of the file.
	sameFooters := func(t *testing.T) {
		t.Helper()
		on, _ := mergeRel(t, src, lineRel, change())
		t.Setenv(PGSortedCopyEnv, "")
		off, _ := mergeRel(t, src, lineRel, change())
		t.Setenv(PGSortedCopyEnv, "1")
		if a, b := kvOf(t, duck, off), kvOf(t, duck, on); len(a) == 0 || !reflect.DeepEqual(a, b) {
			t.Fatalf("the footers differ:\noff %v\non  %v", a, b)
		}
	}
	sameFooters(t)
	textOrder := "row(encode(w), encode(d), encode(o), encode(n))"
	if rep := check("typed", lineOrder, true); rep.PGSortFallback != "" || rep.PGTypedFallback != "" {
		t.Fatalf("the report says %q, %q", rep.PGSortFallback, rep.PGTypedFallback)
	}
	t.Run("a sort that fails", func(t *testing.T) {
		failPGSorts(t, errors.New("Out of Memory Error: the sort is turned off for this test"))
		rep := check("a sort that fails", "", true)
		if !strings.Contains(rep.PGSortFallback, "not written in the order of its key: the write in that order failed: ") || !strings.Contains(rep.PGSortFallback, "turned off for this test") || rep.PGTypedFallback != "" {
			t.Fatalf("the report says %q, %q", rep.PGSortFallback, rep.PGTypedFallback)
		}
		t.Setenv(baseline.PGTypedDisableEnv, "0")
		rep = check("a sort that fails, typed columns off", "", false)
		if !strings.Contains(rep.PGSortFallback, "turned off for this test") || rep.PGTypedFallback != "" {
			t.Fatalf("typed columns off: the report says %q, %q", rep.PGSortFallback, rep.PGTypedFallback)
		}
	})
	t.Run("typed columns off", func(t *testing.T) {
		t.Setenv(baseline.PGTypedDisableEnv, "0")
		if rep := check("typed columns off", textOrder, false); rep.PGSortFallback != "" || rep.PGTypedFallback != "" {
			t.Fatalf("the report says %q, %q", rep.PGSortFallback, rep.PGTypedFallback)
		}
		sameFooters(t)
	})
	t.Run("a typed write that fails", func(t *testing.T) {
		FailPGTypedWrites(t)
		rep := check("a typed write that fails", textOrder, false)
		if rep.PGSortFallback != "" || !strings.Contains(rep.PGTypedFallback, "turned off for this test") {
			t.Fatalf("the report says %q, %q", rep.PGSortFallback, rep.PGTypedFallback)
		}
	})
}

func failPGSorts(t *testing.T, err error) {
	t.Helper()
	prev := pgSortWriteFault
	pgSortWriteFault = func() error { return err }
	t.Cleanup(func() { pgSortWriteFault = prev })
}

// A sort that cannot be made never fails the table: a write that fails as a
// full disk does, no room for its spill before it starts, and a cancelled
// update, which is the one that stops.
func TestPGFoldWhenItCannotSort(t *testing.T) {
	duck := openDuck(t)
	base := filepath.Join(t.TempDir(), "public", "orders.parquet")
	rows := lineRows(3000)
	writeRelBase(t, base, lineRel, true, rows)
	d, r := writeRelPair(t, duck, base, lineRel, 0, [][]string{{"1", "1", "-50", "1", "new"}}, rows[:5])
	dead, news := []string{d}, []string{r}
	t.Setenv(PGSortedCopyEnv, "1")
	check := func(name string, says ...string) {
		t.Helper()
		p, note := foldRelPairs(t, duck, base, lineRel, dead, news)
		if d := differ(t, duck, lineRel, fileSrc(p), stateSrc(base, dead, news)); d != 0 {
			t.Fatalf("%s: %d rows differ", name, d)
		}
		if _, typed := footerKey(t, duck, p, baseline.MetaKeyPGTypedColumns); !typed || note.String() != "" {
			t.Fatalf("%s: the table lost its typed columns (%q)", name, note.String())
		}
		if bad := outOfOrder(t, duck, p, lineOrder); bad < 500 {
			t.Fatalf("%s: only %d rows out of order", name, bad)
		}
		for _, s := range says {
			if !strings.Contains(note.unsorted(), s) {
				t.Fatalf("%s: the note says %q, want %q", name, note.unsorted(), s)
			}
		}
		if len(pgSortSlot) != 0 {
			t.Fatalf("%s: the sort's turn was not given back", name)
		}
	}
	t.Run("the disk fills", func(t *testing.T) {
		failPGSorts(t, errors.New("IO Error: Could not write file: No space left on device"))
		check("the disk fills", "not written in the order of its key: the write in that order failed: IO Error", "No space left on device")
	})
	disk := func(free, total uint64, err error) {
		prev := pgSortDiskSpace
		pgSortDiskSpace = func(string) (uint64, uint64, error) { return free, total, err }
		t.Cleanup(func() { pgSortDiskSpace = prev })
	}
	t.Run("no room", func(t *testing.T) {
		prev := pgSortDiskSpace
		defer func() { pgSortDiskSpace = prev }()
		size := pgFilesSize(base, r)
		room := uint64(size) / 10 * 13
		disk(pgSortMargin+2*room-1, 1<<40, nil)
		check("no room", "has 1.0 GiB free", "kept free")
		// The gigabyte and twice the room is enough.
		disk(pgSortMargin+2*room, 1<<40, nil)
		p, note := foldRelPairs(t, duck, base, lineRel, dead, news)
		if bad := outOfOrder(t, duck, p, lineOrder); bad != 0 || note.unsorted() != "" {
			t.Fatalf("at the line: %d rows out of order, %q", bad, note.unsorted())
		}
		// A disk that cannot be measured, or says it has no size, lets it through.
		for _, e := range []error{nil, errors.New("not measured")} {
			disk(0, 0, e)
			if p, note := foldRelPairs(t, duck, base, lineRel, dead, news); outOfOrder(t, duck, p, lineOrder) != 0 || note.unsorted() != "" {
				t.Fatalf("not measured (%v): %q", e, note.unsorted())
			}
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		failPGSorts(t, errors.New("stopped"))
		prev := pgSortWriteFault
		pgSortWriteFault = func() error { cancel(); return prev() }
		dst := filepath.Join(t.TempDir(), "public", "orders.parquet")
		_, _, err := pgFoldPairIntoFile(ctx, duck, base, dead, news, lineCheck, dst, relFooter(t, lineRel))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("a cancelled fold: %v", err)
		}
		if left := filesIn(t, filepath.Dir(dst)); len(left) != 0 || len(pgSortSlot) != 0 {
			t.Fatalf("left %v, turn held %d", left, len(pgSortSlot))
		}
	})
	t.Run("cancelled while it waits for its turn", func(t *testing.T) {
		pgSortSlot <- struct{}{}
		defer func() { <-pgSortSlot }()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		s := newPGSort(ctx, duck, relFooter(t, lineRel)[baseline.MetaKeyPGRelation], 0)
		defer s.done()
		if len(s.key) != 0 || s.why == "" {
			t.Fatalf("a sort that never had its turn: %+v", s)
		}
	})
	// A sort given up, before it starts or in its write, has given back the
	// turn and the limit by the time the table is written in no order; done,
	// called again, does not take another table's turn.
	t.Run("given up", func(t *testing.T) {
		shape := relFooter(t, lineRel)[baseline.MetaKeyPGRelation]
		limited := func() bool {
			var limit string
			if err := duck.QueryRow("SELECT current_setting('max_temp_directory_size')").Scan(&limit); err != nil {
				t.Fatal(err)
			}
			return !strings.Contains(limit, "90%")
		}
		spent := func(when string, s *pgSort) {
			t.Helper()
			if len(pgSortSlot) != 0 || limited() {
				t.Fatalf("%s: turn held %d, limited %v", when, len(pgSortSlot), limited())
			}
			pgSortSlot <- struct{}{}
			s.done()
			s.done()
			if len(pgSortSlot) != 1 {
				t.Fatalf("%s: done took the turn of another table", when)
			}
			<-pgSortSlot
		}
		prev := pgSortDiskSpace
		defer func() { pgSortDiskSpace = prev }()
		pgSortDiskSpace = func(string) (uint64, uint64, error) { return 1 << 40, 1 << 41, nil }
		s := newPGSort(context.Background(), duck, shape, 1000)
		var wrote []string
		err := s.copy(context.Background(), "SELECT 1", func(sel string) error {
			wrote = append(wrote, sel)
			if len(wrote) == 1 {
				if len(pgSortSlot) != 1 || !limited() {
					t.Errorf("the sorted write: turn held %d, limited %v", len(pgSortSlot), limited())
				}
				return errors.New("the write failed")
			}
			if len(pgSortSlot) != 0 || limited() {
				t.Errorf("the write in no order: turn held %d, limited %v", len(pgSortSlot), limited())
			}
			return nil
		}, func() {})
		if err != nil || len(wrote) != 2 || wrote[1] != "SELECT 1" {
			t.Fatalf("%v, wrote %q", err, wrote)
		}
		spent("a write that failed", s)
		pgSortDiskSpace = func(string) (uint64, uint64, error) { return 1, 1 << 41, nil }
		s = newPGSort(context.Background(), duck, shape, 1000)
		if s.why == "" {
			t.Fatal("no room, and the sort goes on")
		}
		spent("no room", s)
		pgSortDiskSpace = func(string) (uint64, uint64, error) { return 1 << 40, 1 << 41, nil }
		s = newPGSort(context.Background(), duck, shape, 1000)
		s.done()
		spent("a sort that was made", s)
	})
	// The session is left as it was: the limit on its spill is the engine's.
	var limit string
	if err := duck.QueryRow("SELECT current_setting('max_temp_directory_size')").Scan(&limit); err != nil || !strings.Contains(limit, "90%") {
		t.Fatalf("the session's spill limit is left at %q (%v)", limit, err)
	}
}

// A table that does not fit in the session's memory is sorted through the
// disk; held to less disk than that takes, it is written in no order, with
// the same rows, and the session goes on working.
func TestPGFoldSortSpills(t *testing.T) {
	ctx := context.Background()
	// 1,200,000 rows of about 120 bytes: more than the session's memory
	// below, in row groups that are a small part of it.
	base := filepath.Join(t.TempDir(), "orders.parquet")
	typed := baseline.PGTypedColumns(lineRel)
	md, err := withPGTyped(relFooter(t, lineRel), typed)
	if err != nil {
		t.Fatal(err)
	}
	state := "SELECT (i // 60)::VARCHAR o, (i // 6 % 10)::VARCHAR d, (i % 6 * 7 - 3)::VARCHAR w, '1' n, md5(i::VARCHAR) || md5((i+1)::VARCHAR) || md5((i+2)::VARCHAR) v FROM range(1200000) r(i) ORDER BY hash(i)"
	if _, err := openDuck(t).Exec("COPY (SELECT * FROM (" + pgTypedFoldSQL(state, typed) + ")) TO " + pgSQLLit(base) + " (FORMAT PARQUET, COMPRESSION 'zstd'" + pgTypedParquetOptions + pgKVMetadata(md) + ")"); err != nil {
		t.Fatal(err)
	}
	t.Setenv(PGSortedCopyEnv, "1")
	for _, c := range []struct {
		name string
		disk uint64 // what the spill may take; 0 is as much as there is
	}{{"disk enough", 0}, {"disk short", 8 << 20}} {
		t.Run(c.name, func(t *testing.T) {
			duck := openDuck(t)
			applyDuckDBTuning(ctx, duck, duckdbutil.Tuning{Threads: 1, MemoryLimit: "180MB"})
			if c.disk > 0 {
				prev := pgSortDiskSpace
				// The size the room is worked out from is the file's; the
				// limit left for the spill is c.disk over it.
				room := uint64(pgFilesSize(base)) / 10 * 13
				pgSortDiskSpace = func(string) (uint64, uint64, error) { return pgSortMargin + 2*room, 1 << 40, nil }
				prevSize := pgSortSpillLimit
				pgSortSpillLimit = func(given uint64) uint64 {
					// What is free, less the gigabyte and the room.
					if given != room {
						t.Errorf("the spill is given %d bytes, want %d", given, room)
					}
					return c.disk
				}
				t.Cleanup(func() { pgSortDiskSpace, pgSortSpillLimit = prev, prevSize })
			}
			p, note := foldRelPairs(t, duck, base, lineRel, nil, nil)
			bad := outOfOrder(t, openDuck(t), p, lineOrder)
			t.Logf("%s: %d rows out of order; %s", c.name, bad, note.unsorted())
			if d := differ(t, openDuck(t), lineRel, fileSrc(p), fileSrc(base)); d != 0 {
				t.Fatalf("%d rows differ", d)
			}
			if c.disk == 0 && (bad != 0 || note.unsorted() != "") {
				t.Fatalf("with disk enough: %d rows out of order, %q", bad, note.unsorted())
			}
			if c.disk > 0 && (bad == 0 || !strings.Contains(note.unsorted(), "Out of Memory")) {
				t.Fatalf("with the disk short: %d rows out of order, %q: the sort did not need the disk, and the test says nothing", bad, note.unsorted())
			}
			if note.String() != "" {
				t.Fatalf("the table lost its typed columns: %q", note.String())
			}
		})
	}
}

// What the update's outcome says of a table not in order, beside the rest.
func TestRefreshOutcomesSayAnUnsortedTable(t *testing.T) {
	const why = "not written in the order of its key: the disk is full"
	out := RefreshOutcomes([]string{"public.a", "public.b"}, []*TableReport{
		{Schema: "public", Table: "a", PG: true, DeltaCompacted: "it is old", PGTypedFallback: "as text", PGSortFallback: why},
		{Schema: "public", Table: "b", PG: true},
	}, nil)
	if out[0].Verdict != RefreshVerdictRefreshed || out[0].Detail != "written again in full: it is old; as text; "+why {
		t.Fatalf("%+v", out[0])
	}
	if out[1].Detail != "" {
		t.Fatalf("%+v", out[1])
	}
}

// A file the merge could not write again at all, with typed columns off,
// was only not put in order: the report does not say it lost columns it
// never had. With them on, both are said.
func TestPGRetypeFileThatOnlySorts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "public", "orders.parquet")
	writeRelBase(t, path, lineRel, false, lineRows(10))
	other := lineRel
	other.OID++
	shape, err := other.Encode()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(PGSortedCopyEnv, "1")
	ok, unsorted, err := pgRetypeFile(context.Background(), path, shape, duckdbutil.Tuning{})
	if ok || err == nil || !strings.Contains(unsorted, "another table shape") {
		t.Fatalf("typed columns on: %v, %q, %v", ok, unsorted, err)
	}
	t.Setenv(baseline.PGTypedDisableEnv, "0")
	ok, unsorted, err = pgRetypeFile(context.Background(), path, shape, duckdbutil.Tuning{})
	if ok || err != nil || !strings.Contains(unsorted, "another table shape") {
		t.Fatalf("typed columns off: %v, %q, %v", ok, unsorted, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := pgRetypeFile(ctx, path, shape, duckdbutil.Tuning{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	// Cancelled in the sort: the update stops, it does not publish the file
	// as one whose sort failed.
	ctx, cancel = context.WithCancel(context.Background())
	failPGSorts(t, errors.New("stopped"))
	prev := pgSortWriteFault
	pgSortWriteFault = func() error { cancel(); return prev() }
	own := relFooter(t, lineRel)[baseline.MetaKeyPGRelation]
	if _, _, err := pgRetypeFile(ctx, path, own, duckdbutil.Tuning{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled in the sort: %v", err)
	}
}
