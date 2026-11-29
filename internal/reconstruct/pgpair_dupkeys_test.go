package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// dupRow is a row of a test table: nil is a NULL.
type dupRow []*string

func sp(v string) *string { return &v }

// writeDupBase writes a table file of text columns.
func writeDupBase(t *testing.T, path string, cols []string, rows ...dupRow) {
	t.Helper()
	bc := make([]baseline.Column, len(cols))
	for i, c := range cols {
		bc[i] = baseline.Column{Name: c, RawText: true}
	}
	w, err := baseline.NewWriter(path, bc, baseline.WriterConfig{Compression: "none", RowGroupSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		vals, nulls := make([]string, len(r)), make([]bool, len(r))
		for i, v := range r {
			if v == nil {
				nulls[i] = true
			} else {
				vals[i] = *v
			}
		}
		if err := w.WriteRow(vals, nulls); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// dupChange is a change of a pair: the row after it, or nil for a delete of
// the key parts gone. at is the row of the file the pair takes away, -1 for
// none: a test that leaves out a row the change replaces gives -1.
type dupChange struct {
	row  dupRow
	gone []string
	at   int64
}

// writeDupPair writes pair seq beside base with the given changes, taking
// away exactly the rows the changes name (no lookup of their own: the
// fault under test is a lookup that misses a row).
func writeDupPair(t *testing.T, base string, seq int, cols, keyCols []string, changes ...dupChange) (dead, rows string) {
	t.Helper()
	keyAt := make([]int, len(keyCols))
	for i, k := range keyCols {
		keyAt[i] = -1
		for j, c := range cols {
			if c == k {
				keyAt[i] = j
			}
		}
	}
	type kc struct {
		key string
		c   pgdelta.Change
	}
	var list []kc
	positions := map[string]int64{}
	for _, ch := range changes {
		var c pgdelta.Change
		if ch.row == nil {
			c = pgdelta.Change{Key: pgdelta.KeyOf(ch.gone), Delete: true}
		} else {
			parts := make([]string, len(keyAt))
			for i, j := range keyAt {
				parts[i] = *ch.row[j]
			}
			c.Key = pgdelta.KeyOf(parts)
			c.Values, c.Nulls = make([]string, len(cols)), make([]bool, len(cols))
			for i, v := range ch.row {
				if v == nil {
					c.Nulls[i] = true
				} else {
					c.Values[i] = *v
				}
			}
		}
		if ch.at >= 0 {
			positions[c.Key] = ch.at
		}
		list = append(list, kc{c.Key, c})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].key < list[j].key })
	prevRun := ""
	if seq > 0 {
		prevRun = "run-" + string(rune('a'+seq-1))
	}
	dead, rows, _, err := pgdelta.WritePair(pgdelta.PairInput{
		BasePath: base, Seq: seq, Base: "base-1", Run: "run-" + string(rune('a'+seq)), PrevRun: prevRun,
		Columns: cols, KeyColumns: keyCols, Positions: positions,
		Changes: func(yield func(pgdelta.Change) error) error {
			for _, x := range list {
				if err := yield(x.c); err != nil {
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

// A fault caught before a fold is published: a chain whose
// .pgdead misses a row the chain replaces leaves the old row and its
// replacement both in the table, with the row count adding up. Each edge
// alone: a key repeated by this pair or by one before, none repeated, a
// key the file itself already held twice, a key of two columns, a NULL in a
// key column, column names that need quoting, and keys told apart by a
// space.
func TestPGChainDuplicateKeys(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	two := []string{"id", "status"}
	idOnly := []string{"id"}
	type pair struct{ changes []dupChange }
	cases := []struct {
		name    string
		cols    []string
		keyCols []string
		base    []dupRow
		pairs   []pair
		// keys, extra: what is held too often; 0 is no error.
		keys, extra int64
	}{
		{"no key repeated", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}, {sp("3"), sp("c")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: 0}, {row: dupRow{sp("9"), sp("nine")}, at: -1}, {gone: []string{"2"}, at: 1}}}},
			0, 0},
		{"the pair misses the row it replaces", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}}},
			1, 1},
		{"a pair before missed it, a later pair changes another key", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{
				{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}},
				{[]dupChange{{row: dupRow{sp("2"), sp("b1")}, at: 1}}},
			},
			1, 1},
		{"a later pair changes the same key again", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}},
			[]pair{
				{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}},
				{[]dupChange{{row: dupRow{sp("1"), sp("a2")}, at: -1}}},
			},
			1, 1},
		{"two keys missed", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}, {sp("3"), sp("c")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}, {row: dupRow{sp("3"), sp("c1")}, at: -1}}}},
			2, 2},
		{"the file held the key twice already, the pair took one away", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("1"), sp("a again")}, {sp("2"), sp("b")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: 0}}}},
			0, 0},
		{"the file held the key twice already, the pair took none away", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("1"), sp("a again")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}}},
			1, 1},
		{"a key the file held twice that no pair names", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("1"), sp("a again")}, {sp("2"), sp("b")}},
			[]pair{{[]dupChange{{row: dupRow{sp("2"), sp("b1")}, at: 2}}}},
			0, 0},
		{"two-column key, the pair misses its row", []string{"a", "b", "v"}, []string{"a", "b"},
			[]dupRow{{sp("1"), sp("x"), sp("v")}, {sp("1"), sp("y"), sp("v")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("x"), sp("v1")}, at: -1}}}},
			1, 1},
		{"two-column key, one column alike is another key", []string{"a", "b", "v"}, []string{"a", "b"},
			[]dupRow{{sp("2"), sp("y"), sp("v")}, {sp("3"), sp("x"), sp("v")}},
			[]pair{{[]dupChange{{row: dupRow{sp("2"), sp("x"), sp("new")}, at: -1}}}},
			0, 0},
		{"rows with a NULL key are not one key twice", two, idOnly,
			[]dupRow{{nil, sp("a")}, {nil, sp("b")}, {sp("1"), sp("c")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("c1")}, at: 2}, {gone: []string{"7"}, at: -1}}}},
			0, 0},
		{"a deleted key's NULL columns are not a key", two, idOnly,
			[]dupRow{{nil, sp("a")}, {sp("1"), sp("c")}},
			[]pair{{[]dupChange{{gone: []string{"1"}, at: 1}}}},
			0, 0},
		{"column names that need quoting", []string{`Id`, `we"ird key`, "status"}, []string{`Id`, `we"ird key`},
			[]dupRow{{sp("1"), sp("k"), sp("a")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("k"), sp("a1")}, at: -1}}}},
			1, 1},
		{"keys told apart by a space", two, idOnly,
			[]dupRow{{sp(" 1"), sp("a")}, {sp("1 "), sp("b")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("new")}, at: -1}}}},
			0, 0},
		{"keys told apart by case", two, idOnly,
			[]dupRow{{sp("ABC"), sp("a")}},
			[]pair{{[]dupChange{{row: dupRow{sp("abc"), sp("new")}, at: -1}}}},
			0, 0},
		{"a key with a pipe and a newline", two, idOnly,
			[]dupRow{{sp("a|b\nc"), sp("a")}},
			[]pair{{[]dupChange{{row: dupRow{sp("a|b\nc"), sp("new")}, at: -1}}}},
			1, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			base := filepath.Join(dir, "public", "orders.parquet")
			writeDupBase(t, base, c.cols, c.base...)
			var dead, rows []string
			for seq, p := range c.pairs {
				d, r := writeDupPair(t, base, seq, c.cols, c.keyCols, p.changes...)
				dead, rows = append(dead, d), append(rows, r)
			}
			err := pgChainDuplicateKeys(ctx, duck, base, dead, rows, c.keyCols)
			var dup *pgDuplicateKeysError
			switch {
			case c.keys == 0 && err != nil:
				t.Fatalf("%v; want no error", err)
			case c.keys > 0 && !errors.As(err, &dup):
				t.Fatalf("%v; want %d keys held too often", err, c.keys)
			case c.keys > 0 && (dup.keys != c.keys || dup.extra != c.extra):
				t.Fatalf("%d keys, %d rows too many; want %d and %d", dup.keys, dup.extra, c.keys, c.extra)
			}
			// The fold refuses exactly the chains the check refuses, and
			// writes no file for them.
			dst := filepath.Join(dir, "next", "public", "orders.parquet")
			folded, _, ferr := pgFoldPairIntoFile(ctx, duck, base, dead, rows, c.keyCols, dst, nil)
			if c.keys > 0 {
				if !errors.As(ferr, &dup) || folded != "" {
					t.Fatalf("the fold of a chain holding a key twice: %q, %v; want no file and the error", folded, ferr)
				}
				if !strings.Contains(ferr.Error(), "more than once") {
					t.Fatalf("the error says %q", ferr)
				}
				return
			}
			if ferr != nil || folded == "" {
				t.Fatalf("the fold of a chain holding no key twice: %q, %v", folded, ferr)
			}
		})
	}
}

// The check runs with the key index turned off: it reads the file and the
// chain, never an index.
func TestPGChainDuplicateKeysWithoutKeyIndex(t *testing.T) {
	t.Setenv(KeyIndexEnv, "0")
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	base := filepath.Join(t.TempDir(), "public", "orders.parquet")
	cols := []string{"id", "status"}
	writeDupBase(t, base, cols, dupRow{sp("1"), sp("a")}, dupRow{sp("2"), sp("b")})
	d, r := writeDupPair(t, base, 0, cols, []string{"id"}, dupChange{row: dupRow{sp("2"), sp("b1")}, at: -1})
	var dup *pgDuplicateKeysError
	if err := pgChainDuplicateKeys(ctx, duck, base, []string{d}, []string{r}, []string{"id"}); !errors.As(err, &dup) || dup.keys != 1 {
		t.Fatalf("%v; want one key held twice", err)
	}
}

// The chain before an update is checked as well when the table is written
// from it row by row (materializePGBaseWithPair): a chain that holds a key
// twice is not used at all.
func TestMaterializePGBaseWithPairRefusesADuplicateKey(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	dir := t.TempDir()
	cols := []string{"id", "status"}
	for _, lose := range []bool{false, true} {
		at := int64(0)
		if lose {
			at = -1
		}
		sub := filepath.Join(dir, map[bool]string{false: "whole", true: "lost"}[lose], "public", "orders.parquet")
		writeDupBase(t, sub, cols, dupRow{sp("1"), sp("a")}, dupRow{sp("2"), sp("b")})
		d, r := writeDupPair(t, sub, 0, cols, []string{"id"}, dupChange{row: dupRow{sp("1"), sp("a1")}, at: at})
		prev := &pgPrevPair{dead: []string{d}, rows: []string{r}}
		path, done, err := materializePGBaseWithPair(ctx, sub, prev, []string{"id"}, duckdbutil.Tuning{}, t.TempDir(), nil)
		var dup *pgDuplicateKeysError
		if lose {
			if !errors.As(err, &dup) || path != "" {
				t.Fatalf("a chain holding a key twice: %q, %v; want the error and no file", path, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var n int64
		if err := duck.QueryRow("SELECT count(*) FROM read_parquet('" + path + "')").Scan(&n); err != nil || n != 2 {
			t.Fatalf("%d rows, %v; want 2", n, err)
		}
		done()
	}
}
