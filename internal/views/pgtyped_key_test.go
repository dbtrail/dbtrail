package views

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// A file may store a table's integer key columns as their type. A pinned
// view then reads the key as it is from the file, and as its type from the
// rows beside the file (the .pgnew files and a tail), which are text: each
// key must still name one row, the newest. These tests write the same rows
// with the key as text and typed (its footer a list of version 3 that names
// the key, which no writer writes yet), and ask both views for the same rows.

// keyCase is one table of these tests.
type keyCase struct {
	name string
	rel  baseline.PGRelation
	// keyTyped is what the typed file stores each integer key column as.
	keyTyped map[string]string
	rows     [][]string
	// pair is the pair's changes by key parts: a row, or nil to delete.
	pairUp  [][]string
	pairDel [][]string
	// tail is the tail's rows: upserts, and the keys it deletes.
	tailUp  [][]string
	tailDel [][]string
}

func (c keyCase) cols() []string {
	out := make([]string, len(c.rel.Columns))
	for i, col := range c.rel.Columns {
		out[i] = col.Name
	}
	return out
}

func (c keyCase) keyOf(row []string) string {
	return pgdelta.KeyOf(row[:len(c.rel.PrimaryKey)])
}

func keyCases() []keyCase {
	newOrder := baseline.PGRelation{OID: 33600, PrimaryKey: []string{"no_w_id", "no_d_id", "no_o_id"}, Collations: true, Columns: []baseline.PGColumn{
		{Name: "no_w_id", TypeOID: 23, TypeMod: -1, Type: "integer", NotNull: true, Ordinal: 1},
		{Name: "no_d_id", TypeOID: 21, TypeMod: -1, Type: "smallint", NotNull: true, Ordinal: 2},
		{Name: "no_o_id", TypeOID: 20, TypeMod: -1, Type: "bigint", NotNull: true, Ordinal: 3},
	}}
	intText := baseline.PGRelation{OID: 33601, PrimaryKey: []string{"id"}, Collations: true, Columns: []baseline.PGColumn{
		{Name: "id", TypeOID: 20, TypeMod: -1, Type: "bigint", NotNull: true, Ordinal: 1},
		{Name: "t", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 2},
	}}
	return []keyCase{
		{
			name: "every column an integer key", rel: newOrder,
			keyTyped: map[string]string{"no_w_id": "INTEGER", "no_d_id": "SMALLINT", "no_o_id": "BIGINT"},
			rows: [][]string{{"1", "1", "1"}, {"1", "1", "2"}, {"1", "2", "1"}, {"2", "1", "1"},
				{"-2147483648", "-32768", "-9223372036854775808"}, {"2147483647", "32767", "9223372036854775807"}, {"0", "0", "0"}},
			pairUp:  [][]string{{"5", "5", "5"}, {"1", "2", "1"}},
			pairDel: [][]string{{"1", "1", "2"}, {"-2147483648", "-32768", "-9223372036854775808"}},
			// The tail writes again a key the pair inserted, and deletes one
			// the pair wrote: the pair's rows are read through another cast
			// than the file's.
			tailUp:  [][]string{{"2", "1", "1"}, {"9", "9", "9"}, {"-9", "-9", "-9"}, {"5", "5", "5"}},
			tailDel: [][]string{{"0", "0", "0"}, {"1", "2", "1"}},
		},
		{
			name: "an integer key and text", rel: intText,
			keyTyped: map[string]string{"id": "BIGINT"},
			rows: [][]string{{"1", "a|b"}, {"2", `back\slash`}, {"0", ""}, {"-1", N}, {"10", "01"},
				{"-9223372036854775808", "min"}, {"9223372036854775807", "max"}},
			pairUp:  [][]string{{"1", "changed"}, {"3", "new"}},
			pairDel: [][]string{{"2"}, {"0"}},
			tailUp:  [][]string{{"10", "tail"}, {"11", N}, {"12", "x|y"}, {"3", "tail"}},
			tailDel: [][]string{{"-1"}, {"1"}},
		},
		{
			name: "a key of an integer and text", rel: typedRel,
			keyTyped: map[string]string{"id": "BIGINT"},
			rows:     typedRows(),
			pairUp: [][]string{
				{"1", "a|b", "5", "6", "7", "8", "2000-01-01", "12345678-9abc-def0-1234-56789abcdef0", "-0.05", "8", "8.0000", "0.20", "9", "changed", "f", "2000-01-01 00:00:00", "2000-01-01 00:00:00+00", "11:11:11", "2.5", "2 days", "chg  "},
				{"99", "new", N, "1", N, "1", "infinity", N, "12.34", N, "0.0000", N, N, "inserted", N, "infinity", N, "00:00:00", N, N, N},
			},
			pairDel: [][]string{{"2", `back\slash`}},
			tailUp: [][]string{
				{"3", "", "1", "1", "1", "1", "2024-02-29", N, "0.01", "1", "1.0000", "0.01", "1", "tail", "t", "2024-02-29 00:00:00", "2024-02-29 00:00:00+00", "23:00:00", "3", "1 day", "tl   "},
				{"100", "t", "2", "2", "2", "2", "10000-01-01", N, N, N, N, N, N, "tail new", "f", N, "-infinity", N, N, N, N},
				// The key of a row the file holds, with another text part.
				{"1", "A|B", N, N, N, N, N, N, N, N, N, N, N, "same id", N, N, N, N, N, N, N},
				// The key the pair inserted, written again.
				{"99", "new", N, "2", N, "2", "infinity", N, "1.00", N, "0.0000", N, N, "tail 99", N, "infinity", N, "00:00:00", N, N, "t99  "},
			},
			tailDel: [][]string{{"5", "inf"}, {"1", "a|b"}},
		},
	}
}

// writeKeyBase writes the case's file under root as a snapshot writes it.
// Typed, it stores the columns a snapshot stores typed and the key columns
// of c.keyTyped, its footer listing them all and the key under "key".
func writeKeyBase(t *testing.T, root string, c keyCase, typed bool) string {
	t.Helper()
	path := filepath.Join(root, "2026-04-30T03-00-00Z", "public", "orders.parquet")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	shape, err := c.rel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	md := map[string]string{baseline.MetaKeyPGRelation: shape}
	stored := map[string]string{}
	if typed {
		for k, as := range baseline.PGTypedColumns(c.rel) {
			stored[k] = as
		}
		key := make([]string, 0, len(c.keyTyped))
		for k, as := range c.keyTyped {
			stored[k] = as
			key = append(key, k)
		}
		enc, err := baseline.EncodePGTypedList(stored, key)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(enc, `{"v":3,`) {
			t.Fatalf("the list is written as %s", enc)
		}
		md[baseline.MetaKeyPGTypedColumns] = enc
	}
	w, err := baseline.NewPGWriter(path, c.cols(), stored, baseline.WriterConfig{Compression: "none", RowGroupSize: 3, Metadata: md})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range c.rows {
		v, n := splitNulls(r)
		if err := w.WriteRow(v, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// writeKeyPair writes the case's pair beside base, the changed keys looked
// up in the base as a fold looks them up.
func writeKeyPair(t *testing.T, base string, c keyCase) {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	changes := map[string][]string{}
	for _, r := range c.pairUp {
		changes[c.keyOf(r)] = r
	}
	for _, k := range c.pairDel {
		changes[c.keyOf(k)] = nil
	}
	keys := make([]string, 0, len(changes))
	for k := range changes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	at, err := pgdelta.BasePositions(context.Background(), db, base, c.rel.PrimaryKey, func(k string) bool { _, ok := changes[k]; return ok })
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, err = pgdelta.WritePair(pgdelta.PairInput{
		BasePath: base, Seq: 0, Base: "base-1", Run: "run-0",
		Columns: c.cols(), KeyColumns: c.rel.PrimaryKey, Positions: at,
		Changes: func(yield func(pgdelta.Change) error) error {
			for _, k := range keys {
				ch := pgdelta.Change{Key: k, Delete: changes[k] == nil}
				if !ch.Delete {
					ch.Values, ch.Nulls = splitNulls(changes[k])
				}
				if err := yield(ch); err != nil {
					return err
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("WritePair: %v", err)
	}
}

// writeKeyTail writes the case's tail: one segment of text rows.
func writeKeyTail(t *testing.T, c keyCase) string {
	t.Helper()
	return writeKeySegment(t, c, c.tailUp, c.tailDel)
}

// secondSegment is a newer tail segment over writeKeyTail's: it deletes the
// first key that one inserts and writes the second again, changed.
func (c keyCase) secondSegment() (ups, dels [][]string) {
	again := append([]string(nil), c.tailUp[1]...)
	if last := len(again) - 1; last >= len(c.rel.PrimaryKey) {
		again[last] = "again"
	}
	return [][]string{again}, [][]string{c.tailUp[0][:len(c.rel.PrimaryKey)]}
}

// writeKeySegment writes one tail segment of text rows: ups, then the keys
// of dels deleted.
func writeKeySegment(t *testing.T, c keyCase, ups, dels [][]string) string {
	t.Helper()
	cols := make([]baseline.Column, len(c.rel.Columns))
	for i, col := range c.rel.Columns {
		cols[i] = baseline.Column{Name: col.Name, RawText: true}
	}
	tcols, err := baseline.TableDeltaColumns(cols)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "1-public.orders.parquet")
	w, err := baseline.NewWriter(path, tcols, baseline.WriterConfig{Compression: "none", RowGroupSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	write := func(r []string, op string) {
		vals, nulls := splitNulls(r)
		if err := w.WriteRow(append(vals, c.keyOf(r), op), append(nulls, false, false)); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range ups {
		write(r, baseline.TableDeltaOpUpsert)
	}
	for _, k := range dels {
		r := make([]string, len(c.rel.Columns))
		copy(r, k)
		for i := len(k); i < len(r); i++ {
			r[i] = N
		}
		write(r, baseline.TableDeltaOpDelete)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// wantKeys is the keys the view must hold, worked out here from the case:
// the file's, then the pair's, then the tail's.
func (c keyCase) wantKeys(pair, tail, second bool) []string {
	keys := map[string]bool{}
	for _, r := range c.rows {
		keys[c.keyOf(r)] = true
	}
	if pair {
		for _, k := range c.pairDel {
			delete(keys, c.keyOf(k))
		}
		for _, r := range c.pairUp {
			keys[c.keyOf(r)] = true
		}
	}
	if tail {
		for _, k := range c.tailDel {
			delete(keys, c.keyOf(k))
		}
		for _, r := range c.tailUp {
			keys[c.keyOf(r)] = true
		}
	}
	if second {
		ups, dels := c.secondSegment()
		for _, k := range dels {
			delete(keys, c.keyOf(k))
		}
		for _, r := range ups {
			keys[c.keyOf(r)] = true
		}
	}
	out := make([]string, 0, len(keys))
	for k := range keys {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// wantLast is, for each key the view must hold, the text of the table's
// last column in that key's row (N for a NULL), worked out here from the
// file, the pair, the tail and its second segment, in that order.
func (c keyCase) wantLast(pair, tail, second bool) map[string]string {
	rows := map[string][]string{}
	up := func(rs [][]string) {
		for _, r := range rs {
			rows[c.keyOf(r)] = r
		}
	}
	del := func(ks [][]string) {
		for _, k := range ks {
			delete(rows, c.keyOf(k))
		}
	}
	up(c.rows)
	if pair {
		del(c.pairDel)
		up(c.pairUp)
	}
	if tail {
		del(c.tailDel)
		up(c.tailUp)
	}
	if second {
		ups, dels := c.secondSegment()
		del(dels)
		up(ups)
	}
	out := map[string]string{}
	for k, r := range rows {
		out[k] = r[len(r)-1]
	}
	return out
}

// viewLast is, for each key of the view, the text of the table's last
// column in every row that key has: more than one is a row the view shows
// twice.
func viewLast(t *testing.T, db *sql.DB, c keyCase) map[string][]string {
	t.Helper()
	pk := c.rel.PrimaryKey
	cols := make([]string, 0, len(pk)+1)
	for _, k := range pk {
		cols = append(cols, "CAST("+quoteIdent(k)+" AS VARCHAR)")
	}
	last := c.rel.Columns[len(c.rel.Columns)-1].Name
	cols = append(cols, "CAST("+quoteIdent(last)+" AS VARCHAR)")
	rows, err := db.Query("SELECT " + strings.Join(cols, ", ") + " FROM public.orders")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		parts := make([]string, len(pk))
		var v sql.NullString
		ptrs := make([]any, 0, len(pk)+1)
		for i := range parts {
			ptrs = append(ptrs, &parts[i])
		}
		ptrs = append(ptrs, &v)
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		val := N
		if v.Valid {
			val = v.String
		}
		k := pgdelta.KeyOf(parts)
		out[k] = append(out[k], val)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// viewKeys is the key of every row of the view, built from the text of its
// key columns.
func viewKeys(t *testing.T, db *sql.DB, pk []string) []string {
	t.Helper()
	cols := make([]string, len(pk))
	for i, c := range pk {
		cols[i] = "CAST(" + quoteIdent(c) + " AS VARCHAR)"
	}
	rows, err := db.Query("SELECT " + strings.Join(cols, ", ") + " FROM public.orders")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		parts := make([]string, len(pk))
		ptrs := make([]any, len(pk))
		for i := range parts {
			ptrs[i] = &parts[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		out = append(out, pgdelta.KeyOf(parts))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

// The view over a file that stores its integer key typed holds the same
// rows, of the same types, as the view over the text file: alone, with a
// pair, with a tail, and with both. A key the tail changes is one row, never
// the file's and the tail's (one too many), and never none.
func TestPGTypedKeyViewSameAsText(t *testing.T) {
	for _, c := range keyCases() {
		t.Run(c.name, func(t *testing.T) {
			tail := writeKeyTail(t, c)
			ups, dels := c.secondSegment()
			second := writeKeySegment(t, c, ups, dels)
			for _, tc := range []struct {
				name               string
				pair, tail, second bool
			}{{"alone", false, false, false}, {"pair", true, false, false}, {"tail", false, true, false}, {"pair and tail", true, true, false},
				{"two tail segments", false, true, true}, {"pair and two tail segments", true, true, true}} {
				t.Run(tc.name, func(t *testing.T) {
					var shapes, rows, keys [2][]string
					var lasts [2]map[string][]string
					var sqls [2]string
					for i, typed := range []bool{false, true} {
						root := t.TempDir()
						base := writeKeyBase(t, root, c, typed)
						if tc.pair {
							writeKeyPair(t, base, c)
						}
						tbl := typedTable(t, base)
						if tbl.PGTypedUnusable != "" || len(tbl.PGCasts) == 0 {
							t.Fatalf("the file's footer is not read: %+v", tbl)
						}
						if typed {
							// The footer's list, read by the footer scan, holds the key.
							for k, as := range c.keyTyped {
								if tbl.PGStored[k] != as {
									t.Fatalf("the footer scan reads key column %s as stored %q, want %q (%v)", k, tbl.PGStored[k], as, tbl.PGStored)
								}
							}
						} else if tbl.PGStored != nil {
							t.Fatalf("the text file stores %v", tbl.PGStored)
						}
						for _, pc := range tbl.PGCasts {
							if want, ok := c.keyTyped[pc.Name]; ok && pc.As != want {
								t.Fatalf("the view casts key column %s to %s, the file stores it as %s", pc.Name, pc.As, want)
							}
						}
						if tc.tail {
							tbl.Tail = &TableTail{Paths: []string{tail}, PK: c.rel.PrimaryKey}
							if tc.second {
								tbl.Tail.Paths = append(tbl.Tail.Paths, second)
							}
						}
						sqls[i] = pgPairGenerate(root, FollowNone, tbl)
						db := execViews(t, sqls[i])
						shapes[i] = viewShape(t, db)
						var err error
						if rows[i], err = viewRows(db); err != nil {
							t.Fatalf("typed %v: %v\n%s", typed, err, sqls[i])
						}
						keys[i] = viewKeys(t, db, c.rel.PrimaryKey)
						lasts[i] = viewLast(t, db, c)
					}
					if !reflect.DeepEqual(shapes[0], shapes[1]) {
						t.Fatalf("the view's columns differ:\ntext  %v\ntyped %v", shapes[0], shapes[1])
					}
					for _, s := range shapes[1] {
						name, ty, _ := strings.Cut(s, " ")
						if want, ok := c.keyTyped[name]; ok && ty != want {
							t.Fatalf("key column %s reads as %s, want %s", name, ty, want)
						}
					}
					want := c.wantKeys(tc.pair, tc.tail, tc.second)
					for i := range keys {
						if !reflect.DeepEqual(keys[i], want) {
							t.Fatalf("typed %v: the view's keys\n%q\nwant\n%q\n--- sql ---\n%s", i == 1, keys[i], want, sqls[i])
						}
					}
					wantLast := c.wantLast(tc.pair, tc.tail, tc.second)
					for i := range lasts {
						for k, vals := range lasts[i] {
							if len(vals) != 1 || vals[0] != wantLast[k] {
								t.Errorf("typed %v: key %q has rows ending in %q, want one ending in %q", i == 1, k, vals, wantLast[k])
							}
						}
						if len(lasts[i]) != len(wantLast) {
							t.Errorf("typed %v: %d keys, want %d", i == 1, len(lasts[i]), len(wantLast))
						}
					}
					if t.Failed() {
						t.FailNow()
					}
					if !reflect.DeepEqual(rows[0], rows[1]) {
						t.Fatalf("the view's rows differ:\ntext\n%s\ntyped\n%s\n--- typed sql ---\n%s", strings.Join(rows[0], "\n"), strings.Join(rows[1], "\n"), sqls[1])
					}
				})
			}
		})
	}
}

// pgTailKeys reads through a cast only the key columns the file stores as
// their type, under their own names, and is "" when it stores none of them:
// the anti join then matches the tail's keys as they are.
func TestPGTailKeys(t *testing.T) {
	casts := []baseline.PGCast{{Name: "Mixed Case", As: "SMALLINT"}, {Name: "k", As: baseline.PGAsText}, {Name: "n", As: "BIGINT"}, {Name: "v", As: baseline.PGAsText}}
	for _, tc := range []struct {
		name   string
		stored map[string]string
		pk     []string
		want   string
	}{
		{"no key column stored typed", map[string]string{"n": "BIGINT"}, []string{"Mixed Case", "k"}, ""},
		{"nothing stored typed", nil, []string{"Mixed Case", "k"}, ""},
		{"a key of an integer and text", map[string]string{"Mixed Case": "SMALLINT", "n": "BIGINT"}, []string{"Mixed Case", "k"},
			`CAST("Mixed Case" AS SMALLINT) AS "Mixed Case", "k"`},
		{"the text part first", map[string]string{"Mixed Case": "SMALLINT"}, []string{"k", "Mixed Case"},
			`"k", CAST("Mixed Case" AS SMALLINT) AS "Mixed Case"`},
		{"every key column an integer", map[string]string{"Mixed Case": "SMALLINT", "n": "BIGINT"}, []string{"Mixed Case", "n"},
			`CAST("Mixed Case" AS SMALLINT) AS "Mixed Case", CAST("n" AS BIGINT) AS "n"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := BaselineTable{Schema: "public", Table: "orders", PGCasts: casts, PGStored: tc.stored}
			if got := pgTailKeys(tbl, tc.pk); got != tc.want {
				t.Fatalf("pgTailKeys = %s, want %s", got, tc.want)
			}
		})
	}
	// With none stored typed the outer anti join matches the tail's keys as
	// they are, the same SQL as before.
	tbl := BaselineTable{Schema: "public", Table: "orders", PGCasts: casts, PGStored: map[string]string{"n": "BIGINT"}}
	segs := []string{"'a.parquet'"}
	pk := []string{"Mixed Case", "k"}
	plain := pgTailChainStateSQL("SELECT 1", segs, pk, "", pgNewReplace(tbl), "")
	if got := pgTailChainStateSQL("SELECT 1", segs, pk, "", pgNewReplace(tbl), pgTailKeys(tbl, pk)); got != plain {
		t.Fatalf("with no key stored typed the SQL changed:\n%s\n%s", got, plain)
	}
	if !strings.Contains(plain, `ANTI JOIN (SELECT "Mixed Case", "k" FROM read_parquet(['a.parquet'])) bintrail_tail`) {
		t.Fatalf("the tail's keys are not matched as they are:\n%s", plain)
	}
}

// Under a pair (an anti join by file row number) and a tail (an anti join
// by key), the pinned view's filter on a key column the file stores as a
// number reaches the reader of the file, so the reader can skip row groups
// by it; and the rows read are the ones the view holds, none skipped
// wrongly. With the key as text, nothing reaches the reader.
func TestPGTypedKeyFilterReachesTheReader(t *testing.T) {
	c := keyCases()[0] // every key column an integer
	tail := writeKeyTail(t, c)
	for _, tc := range []struct {
		name       string
		pair, tail bool
	}{{"alone", false, false}, {"pair", true, false}, {"tail", false, true}, {"pair and tail", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			for _, typed := range []bool{false, true} {
				root := t.TempDir()
				base := writeKeyBase(t, root, c, typed)
				if tc.pair {
					writeKeyPair(t, base, c)
				}
				tbl := typedTable(t, base)
				if tc.tail {
					tbl.Tail = &TableTail{Paths: []string{tail}, PK: c.rel.PrimaryKey}
				}
				db := execViews(t, pgPairGenerate(root, FollowNone, tbl))
				var plan strings.Builder
				rows, err := db.Query("EXPLAIN SELECT * FROM public.orders WHERE no_o_id = 2")
				if err != nil {
					t.Fatal(err)
				}
				for rows.Next() {
					var k, v string
					if err := rows.Scan(&k, &v); err != nil {
						t.Fatal(err)
					}
					plan.WriteString(v)
				}
				rows.Close()
				reaches := strings.Contains(plan.String(), "no_o_id=2")
				if reaches != typed {
					t.Fatalf("typed %v: the filter reaches the file's reader %v:\n%s", typed, reaches, plan.String())
				}
				// The rows the filter keeps, and the whole view, as the
				// case works them out.
				var n int
				if err := db.QueryRow("SELECT count(*) FROM public.orders WHERE no_o_id = 2").Scan(&n); err != nil {
					t.Fatal(err)
				}
				want := 0
				for _, k := range c.wantKeys(tc.pair, tc.tail, false) {
					if strings.HasSuffix(k, "|2") {
						want++
					}
				}
				if n != want {
					t.Fatalf("typed %v: %d rows with no_o_id = 2, want %d", typed, n, want)
				}
			}
		})
	}
}
