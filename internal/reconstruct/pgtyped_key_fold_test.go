package reconstruct

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// foldTypedList is the list a fold or a merge of this version writes for
// foldRel, written out by hand: every column a snapshot stores typed, the
// integer key id among them and listed under "key" (version 3).
const foldTypedList = `{"v":3,"columns":{"b":"BOOLEAN","d":"DATE","id":"INTEGER","n":"DECIMAL(12,2)","tm":"TIME","ts":"TIMESTAMP","tz":"TIMESTAMPTZ"},"key":["id"]}`

// requireRereadable fails t unless the file a fold or a merge wrote at path
// can be read again by this version as a base: its footer lists want (""
// for none), a fold starts from it, and the footer scan the views read it
// through takes its list.
func requireRereadable(t *testing.T, name, path, want string) {
	t.Helper()
	dm, err := baseline.ReadParquetMetadata(path)
	if err != nil {
		t.Fatalf("%s: read the footer of %s: %v", name, path, err)
	}
	if dm.PGTypedColumns != want {
		t.Errorf("%s: the footer lists %q, want %q", name, dm.PGTypedColumns, want)
	}
	if _, err := checkPGFoldable("public", "orders", dm); err != nil {
		t.Errorf("%s: a fold does not start from the file written: %v", name, err)
	}
	footers, err := baseline.TableFootersFor(context.Background(), []string{path})
	if err != nil {
		t.Fatalf("%s: footer scan: %v", name, err)
	}
	if len(footers) != 1 {
		t.Fatalf("%s: the footer scan read %d files: %v", name, len(footers), footers)
	}
	for _, f := range footers {
		if f.PGTypedUnusable != "" || f.PGRelation == nil {
			t.Errorf("%s: the footer scan cannot use the file: unusable %q, shape %v", name, f.PGTypedUnusable, f.PGRelation != nil)
		}
		if (want == "") != (len(f.PGStored) == 0) {
			t.Errorf("%s: the footer scan stores %v, the list is %q", name, f.PGStored, want)
		}
	}
}

// writeFoldBaseKeyTyped writes the table's file at path as a snapshot of a
// version that stores the integer key typed would: the columns a snapshot
// stores typed and the key id, its footer a list of version 3 naming id
// under "key". No writer writes such a file yet; a fold of this version
// must still take it.
func writeFoldBaseKeyTyped(t *testing.T, path string, rows [][]string) {
	t.Helper()
	cols := baseline.PGTypedColumns(foldRel)
	cols["id"] = "INTEGER"
	enc, err := baseline.EncodePGTypedList(cols, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(enc, `{"v":3,`) {
		t.Fatalf("the list is written as %s", enc)
	}
	w, err := baseline.NewPGWriter(path, foldCols, cols, baseline.WriterConfig{Compression: "none", RowGroupSize: 2,
		Metadata: foldFooter(t, map[string]string{baseline.MetaKeyPGTypedColumns: enc})})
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

// A fold whose base stores its integer key typed (a footer of version 3)
// starts (checkPGFoldable), finds the rows its pairs change by their key's
// text, with the key index and without, and leaves the same rows as the
// fold of the same base written as text: none twice, none lost. Both
// folds write the key typed, as a snapshot of this version does, under a
// list of version 3.
func TestPGFoldOfABaseWithItsKeyTyped(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	duck.SetMaxOpenConns(1)
	// The footer a fold writes: the snapshot's own, as a fold is given it.
	md := foldFooter(t, nil)

	keyedDir := t.TempDir()
	keyed := filepath.Join(keyedDir, "public", "orders.parquet")
	writeFoldBaseKeyTyped(t, keyed, foldRows())
	var typ string
	if err := duck.QueryRow("SELECT typeof(id) FROM read_parquet('" + keyed + "') LIMIT 1").Scan(&typ); err != nil || typ != "INTEGER" {
		t.Fatalf("the base holds id as %s (%v)", typ, err)
	}
	dm, err := baseline.ReadParquetMetadata(keyed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := checkPGFoldable("public", "orders", dm); err != nil {
		t.Fatalf("a fold does not start from a base with its key typed: %v", err)
	}

	// The keys of the base, found by their text: by the join, then by the
	// key index, at the rows the file holds them at.
	keys := []string{"1", "2", "3", "4", "5"}
	byJoin, err := pgdelta.BasePositionsOf(ctx, duck, keyed, []string{"id"}, keys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pgdelta.BuildKeyIndex(ctx, keyed, []string{"id"}, duckdbutil.Tuning{}); err != nil {
		t.Fatalf("key index over a base with its key typed: %v", err)
	}
	before := pgdelta.KeyIndexLookups()
	byIndex, err := pgdelta.BasePositionsOf(ctx, duck, keyed, []string{"id"}, keys)
	if err != nil {
		t.Fatal(err)
	}
	if pgdelta.KeyIndexLookups() == before {
		t.Fatal("the key index over the base was not used")
	}
	if len(byJoin) != len(keys) || !reflect.DeepEqual(byJoin, byIndex) {
		t.Fatalf("positions: by the join %v, by the index %v", byJoin, byIndex)
	}

	fold := func(base string) (string, []string) {
		var dead, rows []string
		for seq, c := range foldChanges {
			d, r := writeFoldPair(t, duck, base, seq, c)
			dead, rows = append(dead, d), append(rows, r)
		}
		expect := stateSet(t, duck, pgdelta.TextStateSQL(base, dead, rows))
		folded, total, err := pgFoldPairIntoFile(ctx, duck, base, dead, rows, ordersKey, filepath.Join(filepath.Dir(filepath.Dir(base)), "next", "public", "orders.parquet"), md)
		if err != nil {
			t.Fatalf("fold of %s: %v", base, err)
		}
		if total != int64(len(expect)) {
			t.Fatalf("fold of %s: %d rows, want %d", base, total, len(expect))
		}
		return folded, expect
	}
	textBase := filepath.Join(t.TempDir(), "public", "orders.parquet")
	writeFoldBase(t, textBase, false, foldRows())
	fromText, expect := fold(textBase)
	fromKeyed, expectKeyed := fold(keyed)
	if !reflect.DeepEqual(expect, expectKeyed) {
		t.Fatalf("the chains leave other rows:\ntext\n%s\nkey typed\n%s", strings.Join(expect, "\n"), strings.Join(expectKeyed, "\n"))
	}
	for name, p := range map[string]string{"text base": fromText, "key typed base": fromKeyed} {
		if got := fileSet(t, duck, p); !reflect.DeepEqual(got, expect) {
			t.Errorf("%s: the folded file reads otherwise than the chain left it:\n%s\nwant\n%s", name, strings.Join(got, "\n"), strings.Join(expect, "\n"))
		}
		requireRereadable(t, name, p, foldTypedList)
		if err := duck.QueryRow("SELECT typeof(id) FROM read_parquet('" + p + "') LIMIT 1").Scan(&typ); err != nil || typ != "INTEGER" {
			t.Errorf("%s: the fold holds id as %s (%v)", name, typ, err)
		}
	}
	// Five rows, one deleted (2), two inserted (9, 10), one of them deleted
	// again (9): five keys, each once.
	if len(expect) != 5 {
		t.Fatalf("the chain leaves %d rows, want 5:\n%s", len(expect), strings.Join(expect, "\n"))
	}
}

// The row a single-row reconstruct starts from is the same from a file that
// stores its bigint key as a number (a list of version 3) as from the text
// file of the same rows, the extremes of a bigint too; and a key spelled
// otherwise than PostgreSQL writes it (01, +1, " 1", -0) is no row of
// either: the key is matched as text, never as a number.
func TestReadBaselineRowsKeyTypedPG(t *testing.T) {
	cols := []string{"id", "n", "t"}
	rows := [][]string{
		{"1", "10", "one"},
		{"0", "0", "zero"},
		{"-9223372036854775808", "-2147483648", "min"},
		{"9223372036854775807", "2147483647", "max"},
	}
	dir := t.TempDir()
	textPath := filepath.Join(dir, "text.parquet")
	bc := make([]baseline.Column, len(cols))
	for i, c := range cols {
		bc[i] = baseline.Column{Name: c, RawText: true}
	}
	tw, err := baseline.NewWriter(textPath, bc, baseline.WriterConfig{Compression: "none", RowGroupSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	typed := map[string]string{"id": "BIGINT", "n": "INTEGER"}
	enc, err := baseline.EncodePGTypedList(typed, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	if enc != `{"v":3,"columns":{"id":"BIGINT","n":"INTEGER"},"key":["id"]}` {
		t.Fatalf("the list is written as %s", enc)
	}
	keyPath := filepath.Join(dir, "key.parquet")
	kw, err := baseline.NewPGWriter(keyPath, cols, typed, baseline.WriterConfig{Compression: "none", RowGroupSize: 2,
		Metadata: map[string]string{baseline.MetaKeyPGTypedColumns: enc}})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		for _, w := range []interface{ WriteRow([]string, []bool) error }{tw, kw} {
			if err := w.WriteRow(r, make([]bool, len(r))); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := kw.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, r := range rows {
		a, err := ReadBaselineRows(ctx, textPath, map[string]string{"id": r[0]}, 1)
		if err != nil {
			t.Fatal(err)
		}
		b, err := ReadBaselineRows(ctx, keyPath, map[string]string{"id": r[0]}, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(a) != 1 || !reflect.DeepEqual(a, b) {
			t.Fatalf("id %s: text file %#v, key typed file %#v", r[0], a, b)
		}
	}
	for _, id := range []string{"01", "+1", " 1", "1 ", "-0", "00", "1.0"} {
		for name, p := range map[string]string{"text file": textPath, "key typed file": keyPath} {
			got, err := ReadBaselineRows(ctx, p, map[string]string{"id": id}, 1)
			if err != nil {
				t.Fatalf("%s, id %q: %v", name, id, err)
			}
			if len(got) != 0 {
				t.Errorf("%s: id %q finds %#v", name, id, got)
			}
		}
	}
}
