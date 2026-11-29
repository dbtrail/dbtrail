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
// fold of the same base written as text: none twice, none lost. This
// version writes the folded file with the key as text again, under the list
// it writes for any table.
func TestPGFoldOfABaseWithItsKeyTyped(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	duck.SetMaxOpenConns(1)
	md := map[string]string{baseline.MetaKeyPGRelation: foldFooter(t, nil)[baseline.MetaKeyPGRelation]}
	wantKey, err := baseline.EncodePGTypedColumns(baseline.PGTypedColumns(foldRel))
	if err != nil {
		t.Fatal(err)
	}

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
		folded, total, err := pgFoldPairIntoFile(ctx, duck, base, dead, rows, filepath.Join(filepath.Dir(filepath.Dir(base)), "next", "public", "orders.parquet"), md)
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
		if got, _ := footerKey(t, duck, p, baseline.MetaKeyPGTypedColumns); got != wantKey {
			t.Errorf("%s: the fold's list is %q, want %q", name, got, wantKey)
		}
		if err := duck.QueryRow("SELECT typeof(id) FROM read_parquet('" + p + "') LIMIT 1").Scan(&typ); err != nil || typ != "VARCHAR" {
			t.Errorf("%s: the fold holds id as %s (%v)", name, typ, err)
		}
	}
	// Five rows, one deleted (2), two inserted (9, 10), one of them deleted
	// again (9): five keys, each once.
	if len(expect) != 5 {
		t.Fatalf("the chain leaves %d rows, want 5:\n%s", len(expect), strings.Join(expect, "\n"))
	}
}
