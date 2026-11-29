package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// ordersKey is the key check of the test table public.orders (id, status).
var ordersKey = pgKeyCheck{schema: "public", table: "orders", columns: []string{"id"}}

// filesIn is the names in dir; none when it is not there.
func filesIn(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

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
func TestPGChainKeyFaults(t *testing.T) {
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
		// keys, extra: what is held too often; gone, goneRows: the keys
		// deleted that are still there. All 0 is no error.
		keys, extra    int64
		gone, goneRows int64
	}{
		{"no key repeated", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}, {sp("3"), sp("c")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: 0}, {row: dupRow{sp("9"), sp("nine")}, at: -1}, {gone: []string{"2"}, at: 1}}}},
			0, 0, 0, 0},
		{"the pair misses the row it replaces", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}}},
			1, 1, 0, 0},
		{"a pair before missed it, a later pair changes another key", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{
				{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}},
				{[]dupChange{{row: dupRow{sp("2"), sp("b1")}, at: 1}}},
			},
			1, 1, 0, 0},
		{"a later pair changes the same key again", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}},
			[]pair{
				{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}},
				{[]dupChange{{row: dupRow{sp("1"), sp("a2")}, at: -1}}},
			},
			1, 1, 0, 0},
		{"two keys missed", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}, {sp("3"), sp("c")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}, {row: dupRow{sp("3"), sp("c1")}, at: -1}}}},
			2, 2, 0, 0},
		{"the file held the key twice already, the pair took one away", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("1"), sp("a again")}, {sp("2"), sp("b")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: 0}}}},
			0, 0, 0, 0},
		{"the file held the key twice already, the pair took none away", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("1"), sp("a again")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}}},
			1, 1, 0, 0},
		{"a key the file held twice that no pair names", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("1"), sp("a again")}, {sp("2"), sp("b")}},
			[]pair{{[]dupChange{{row: dupRow{sp("2"), sp("b1")}, at: 2}}}},
			0, 0, 0, 0},
		{"two-column key, the pair misses its row", []string{"a", "b", "v"}, []string{"a", "b"},
			[]dupRow{{sp("1"), sp("x"), sp("v")}, {sp("1"), sp("y"), sp("v")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("x"), sp("v1")}, at: -1}}}},
			1, 1, 0, 0},
		{"two-column key, one column alike is another key", []string{"a", "b", "v"}, []string{"a", "b"},
			[]dupRow{{sp("2"), sp("y"), sp("v")}, {sp("3"), sp("x"), sp("v")}},
			[]pair{{[]dupChange{{row: dupRow{sp("2"), sp("x"), sp("new")}, at: -1}}}},
			0, 0, 0, 0},
		{"rows with a NULL key are not one key twice", two, idOnly,
			[]dupRow{{nil, sp("a")}, {nil, sp("b")}, {sp("1"), sp("c")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("c1")}, at: 2}, {gone: []string{"7"}, at: -1}}}},
			0, 0, 0, 0},
		{"a deleted key's NULL columns are not a key", two, idOnly,
			[]dupRow{{nil, sp("a")}, {sp("1"), sp("c")}},
			[]pair{{[]dupChange{{gone: []string{"1"}, at: 1}}}},
			0, 0, 0, 0},
		{"column names that need quoting", []string{`Id`, `we"ird key`, "status"}, []string{`Id`, `we"ird key`},
			[]dupRow{{sp("1"), sp("k"), sp("a")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("k"), sp("a1")}, at: -1}}}},
			1, 1, 0, 0},
		{"keys told apart by a space", two, idOnly,
			[]dupRow{{sp(" 1"), sp("a")}, {sp("1 "), sp("b")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("new")}, at: -1}}}},
			0, 0, 0, 0},
		{"keys told apart by case", two, idOnly,
			[]dupRow{{sp("ABC"), sp("a")}},
			[]pair{{[]dupChange{{row: dupRow{sp("abc"), sp("new")}, at: -1}}}},
			0, 0, 0, 0},
		{"a key with a pipe and a newline", two, idOnly,
			[]dupRow{{sp("a|b\nc"), sp("a")}},
			[]pair{{[]dupChange{{row: dupRow{sp("a|b\nc"), sp("new")}, at: -1}}}},
			1, 1, 0, 0},
		{"the pair misses the row of a key it deletes", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{{[]dupChange{{gone: []string{"1"}, at: -1}}}},
			0, 0, 1, 1},
		{"a pair before missed a delete, a later pair changes another key", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{
				{[]dupChange{{gone: []string{"1"}, at: -1}}},
				{[]dupChange{{row: dupRow{sp("2"), sp("b1")}, at: 1}}},
			},
			0, 0, 1, 1},
		{"deleted, then put back by a later pair", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{
				{[]dupChange{{gone: []string{"1"}, at: 0}}},
				{[]dupChange{{row: dupRow{sp("1"), sp("back")}, at: 0}}},
			},
			0, 0, 0, 0},
		{"a missed delete, put back by a later pair that takes the row away", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{
				{[]dupChange{{gone: []string{"1"}, at: -1}}},
				{[]dupChange{{row: dupRow{sp("1"), sp("back")}, at: 0}}},
			},
			0, 0, 0, 0},
		{"put, then deleted by a later pair that misses the row", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}},
			[]pair{
				{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: 0}}},
				{[]dupChange{{gone: []string{"1"}, at: -1}}},
			},
			0, 0, 0, 0},
		{"a key inserted and deleted by the chain, never in the file", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}},
			[]pair{
				{[]dupChange{{row: dupRow{sp("9"), sp("nine")}, at: -1}}},
				{[]dupChange{{gone: []string{"9"}, at: -1}}},
			},
			0, 0, 0, 0},
		{"two-column key, the pair misses the row it deletes", []string{"a", "b", "v"}, []string{"a", "b"},
			[]dupRow{{sp("1"), sp("x"), sp("v")}, {sp("1"), sp("y"), sp("v")}},
			[]pair{{[]dupChange{{gone: []string{"1", "x"}, at: -1}}}},
			0, 0, 1, 1},
		{"two-column key, deleted as it should be", []string{"a", "b", "v"}, []string{"a", "b"},
			[]dupRow{{sp("1"), sp("x"), sp("v")}, {sp("1"), sp("y"), sp("v")}},
			[]pair{{[]dupChange{{gone: []string{"1", "x"}, at: 0}}}},
			0, 0, 0, 0},
		{"the file held the key twice already, the delete took one away", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("1"), sp("a again")}, {sp("2"), sp("b")}},
			[]pair{{[]dupChange{{gone: []string{"1"}, at: 0}}}},
			0, 0, 0, 0},
		{"the file held the key twice already, the delete took none away", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("1"), sp("a again")}},
			[]pair{{[]dupChange{{gone: []string{"1"}, at: -1}}}},
			0, 0, 1, 1},
		{"a key held twice and a key deleted, both missed", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}, {sp("3"), sp("c")}},
			[]pair{{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}, {gone: []string{"2"}, at: -1}, {gone: []string{"3"}, at: -1}}}},
			1, 1, 2, 2},
		{"keys that are not ASCII", two, idOnly,
			[]dupRow{{sp("ñandú"), sp("a")}, {sp("日本"), sp("b")}, {sp("Ñ"), sp("c")}},
			[]pair{{[]dupChange{{row: dupRow{sp("ñandú"), sp("a1")}, at: -1}, {gone: []string{"日本"}, at: -1}, {row: dupRow{sp("ñ"), sp("new")}, at: -1}}}},
			1, 1, 1, 1},
		{"a change that missed the row, then a delete that missed it too", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{
				{[]dupChange{{row: dupRow{sp("1"), sp("a1")}, at: -1}}},
				{[]dupChange{{gone: []string{"1"}, at: -1}}},
			},
			0, 0, 1, 1},
		{"a delete that missed the row, then a change that missed it too", two, idOnly,
			[]dupRow{{sp("1"), sp("a")}, {sp("2"), sp("b")}},
			[]pair{
				{[]dupChange{{gone: []string{"1"}, at: -1}}},
				{[]dupChange{{row: dupRow{sp("1"), sp("back")}, at: -1}}},
			},
			1, 1, 0, 0},
		{"a deleted key with a pipe, missed", two, idOnly,
			[]dupRow{{sp(`a|b\c`), sp("a")}},
			[]pair{{[]dupChange{{gone: []string{`a|b\c`}, at: -1}}}},
			0, 0, 1, 1},
	}
	// Each case runs on a file of text and, when every key value of its
	// file is a whole number, again on a file that stores the key columns
	// as numbers, as a snapshot stores an integer key: the check reads the
	// key as text either way.
	type run struct {
		i        int
		keyTyped bool
	}
	var runs []run
	for i, c := range cases {
		runs = append(runs, run{i, false})
		if dupIntKeys(c.cols, c.keyCols, c.base) {
			runs = append(runs, run{i, true})
		}
	}
	if len(runs) < len(cases)+10 {
		t.Fatalf("only %d of %d cases run with the key stored as a number", len(runs)-len(cases), len(cases))
	}
	for _, r := range runs {
		c := cases[r.i]
		name := c.name
		if r.keyTyped {
			name += ", the key stored as a number"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			base := filepath.Join(dir, "public", "orders.parquet")
			if r.keyTyped {
				writeDupBaseKeyTyped(t, base, c.cols, c.keyCols, c.base...)
			} else {
				writeDupBase(t, base, c.cols, c.base...)
			}
			var dead, rows []string
			for seq, p := range c.pairs {
				d, r := writeDupPair(t, base, seq, c.cols, c.keyCols, p.changes...)
				dead, rows = append(dead, d), append(rows, r)
			}
			err := pgChainKeyFaults(ctx, duck, base, dead, rows, pgKeyCheck{columns: c.keyCols})
			var dup *pgChainKeysError
			wrong := c.keys > 0 || c.gone > 0
			switch {
			case !wrong && err != nil:
				t.Fatalf("%v; want no error", err)
			case wrong && !errors.As(err, &dup):
				t.Fatalf("%v; want %d keys held too often and %d deleted keys kept", err, c.keys, c.gone)
			case wrong && (dup.twice != c.keys || dup.extra != c.extra || dup.gone != c.gone || dup.goneRows != c.goneRows):
				t.Fatalf("%d keys twice (%d rows too many), %d deleted keys kept (%d rows); want %d (%d), %d (%d)",
					dup.twice, dup.extra, dup.gone, dup.goneRows, c.keys, c.extra, c.gone, c.goneRows)
			}
			// The fold refuses exactly the chains the check refuses, and
			// writes no file for them.
			dst := filepath.Join(dir, "next", "public", "orders.parquet")
			folded, _, ferr := pgFoldPairIntoFile(ctx, duck, base, dead, rows, pgKeyCheck{columns: c.keyCols}, dst, nil)
			if wrong {
				if !errors.As(ferr, &dup) || folded != "" {
					t.Fatalf("the fold of a chain holding a key wrongly: %q, %v; want no file and the error", folded, ferr)
				}
				if left := filesIn(t, filepath.Dir(dst)); len(left) > 0 {
					t.Fatalf("a refused fold left %v", left)
				}
				if !strings.Contains(ferr.Error(), "was not taken away") {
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
func TestPGChainKeyFaultsWithoutKeyIndex(t *testing.T) {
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
	var dup *pgChainKeysError
	if err := pgChainKeyFaults(ctx, duck, base, []string{d}, []string{r}, ordersKey); !errors.As(err, &dup) || dup.twice != 1 {
		t.Fatalf("%v; want one key held twice", err)
	}
	d, r = writeDupPair(t, base, 1, cols, []string{"id"}, dupChange{gone: []string{"1"}, at: -1})
	if err := pgChainKeyFaults(ctx, duck, base, []string{d}, []string{r}, ordersKey); !errors.As(err, &dup) || dup.gone != 1 {
		t.Fatalf("%v; want one deleted key kept", err)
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
		path, done, err := materializePGBaseWithPair(ctx, sub, prev, ordersKey, duckdbutil.Tuning{}, t.TempDir(), nil)
		var dup *pgChainKeysError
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

// The error counts in words that agree with the number.
func TestPGChainKeysErrorText(t *testing.T) {
	for _, c := range []struct {
		e    pgChainKeysError
		want string
	}{
		{pgChainKeysError{twice: 1, extra: 1}, "the table file and its delta together hold 1 key more than once (1 row too many): a row the delta replaces or deletes was not taken away from the file"},
		{pgChainKeysError{twice: 2, extra: 3}, "the table file and its delta together hold 2 keys more than once (3 rows too many): a row the delta replaces or deletes was not taken away from the file"},
		{pgChainKeysError{gone: 1, goneRows: 1}, "the table file and its delta together still hold 1 key the delta deletes (1 row): a row the delta replaces or deletes was not taken away from the file"},
		{pgChainKeysError{twice: 1, extra: 1, gone: 2, goneRows: 2}, "the table file and its delta together hold 1 key more than once (1 row too many) and still hold 2 keys the delta deletes (2 rows): a row the delta replaces or deletes was not taken away from the file"},
		{pgChainKeysError{unbuiltChain: 2, unbuiltFile: 1}, "the table file and its delta together spell their keys differently (2 rows of the delta and 1 row of the file the delta takes away have no key the other side holds), so their key could not be built"},
		{pgChainKeysError{err: errors.New("boom")}, "the keys of the table file and its delta could not be checked: boom"},
	} {
		if got := c.e.Error(); got != c.want {
			t.Errorf("got  %q\nwant %q", got, c.want)
		}
	}
}

// The check is not blind to its own cause: when the keys of the file and of
// the chain are not spelled alike, the join that finds a key held twice or
// a deleted row kept finds nothing, and that is no sign of a clean chain.
// The rows of the chain that put a row must make the key they are filed
// under, and the rows of the file a .pgdead takes away must have a key of
// the chain; either one missing is an error, which sends the table the slow
// way.
func TestPGChainKeyFaultsSpelling(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	abv := []string{"a", "b", "v"}
	cases := []struct {
		name        string
		cols, check []string
		base        []dupRow
		changes     []dupChange
		// chain, file: the rows not spelled alike on each side.
		chain, file int64
	}{
		{"the key's columns in the order the key is declared, not the table's", abv, []string{"b", "a"},
			[]dupRow{{sp("1"), sp("x"), sp("v")}, {sp("2"), sp("y"), sp("v")}},
			[]dupChange{{row: dupRow{sp("1"), sp("x"), sp("new")}, at: 0}, {gone: []string{"2", "y"}, at: 1}},
			1, 2},
		{"a value the file writes otherwise (1.50, and the change 1.5)", []string{"id", "status"}, []string{"id"},
			[]dupRow{{sp("1.50"), sp("a")}},
			[]dupChange{{row: dupRow{sp("1.5"), sp("new")}, at: 0}},
			0, 1},
		{"a delete of a value the file writes otherwise", []string{"id", "status"}, []string{"id"},
			[]dupRow{{sp("1.50"), sp("a")}},
			[]dupChange{{gone: []string{"1.5"}, at: 0}},
			0, 1},
		{"spelled alike, every side", abv, []string{"a", "b"},
			[]dupRow{{sp("1"), sp("x"), sp("v")}, {sp("2"), sp("y"), sp("v")}},
			[]dupChange{{row: dupRow{sp("1"), sp("x"), sp("new")}, at: 0}, {gone: []string{"2", "y"}, at: 1}},
			0, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			base := filepath.Join(dir, "public", "t.parquet")
			writeDupBase(t, base, c.cols, c.base...)
			keyCols := c.check
			if len(c.cols) == 3 {
				keyCols = []string{"a", "b"}
			}
			d, r := writeDupPair(t, base, 0, c.cols, keyCols, c.changes...)
			err := pgChainKeyFaults(ctx, duck, base, []string{d}, []string{r}, pgKeyCheck{columns: c.check})
			var bad *pgChainKeysError
			if c.chain == 0 && c.file == 0 {
				if err != nil {
					t.Fatalf("%v; want no error", err)
				}
				return
			}
			if !errors.As(err, &bad) || bad.unbuiltChain != c.chain || bad.unbuiltFile != c.file {
				t.Fatalf("%v (%+v); want %d rows of the chain and %d of the file not spelled alike", err, bad, c.chain, c.file)
			}
			if !strings.Contains(err.Error(), "could not be built") {
				t.Fatalf("the error says %q", err)
			}
		})
	}
}

// A check that cannot be made stops the fold and the slow path's starting
// file alike, with nothing left behind, and is a *pgChainKeysError, so the
// table is written row by row from its file; no key columns is such a check.
func TestPGChainKeyFaultsCheckThatFails(t *testing.T) {
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	cols := []string{"id", "status"}
	for _, key := range []pgKeyCheck{{columns: []string{"no_existe"}}, {columns: nil}} {
		dir := t.TempDir()
		base := filepath.Join(dir, "public", "orders.parquet")
		writeDupBase(t, base, cols, dupRow{sp("1"), sp("a")})
		d, r := writeDupPair(t, base, 0, cols, []string{"id"}, dupChange{row: dupRow{sp("1"), sp("a1")}, at: 0})
		var bad *pgChainKeysError
		if err := pgChainKeyFaults(ctx, duck, base, []string{d}, []string{r}, key); !errors.As(err, &bad) || bad.err == nil {
			t.Fatalf("key %v: %v; want a check that could not be made", key.columns, err)
		}
		dst := filepath.Join(dir, "next", "public", "orders.parquet")
		folded, _, err := pgFoldPairIntoFile(ctx, duck, base, []string{d}, []string{r}, key, dst, nil)
		if !errors.As(err, &bad) || folded != "" || len(filesIn(t, filepath.Dir(dst))) > 0 {
			t.Fatalf("key %v: the fold gave %q, %v, and left %v; want the error and no file", key.columns, folded, err, filesIn(t, filepath.Dir(dst)))
		}
		work := t.TempDir()
		path, done, err := materializePGBaseWithPair(ctx, base, &pgPrevPair{dead: []string{d}, rows: []string{r}}, key, duckdbutil.Tuning{}, work, nil)
		if !errors.As(err, &bad) || path != "" || done != nil || len(filesIn(t, work)) > 0 {
			t.Fatalf("key %v: the starting file gave %q, %v, and left %v; want the error and nothing", key.columns, path, err, filesIn(t, work))
		}
	}
}

// A key the file already held twice is logged with the table it is in.
func TestPGChainKeyFaultsNamesTheTableOfAKeyTheFileHeldTwice(t *testing.T) {
	logs := captureLogs(t)
	ctx := context.Background()
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	cols := []string{"id", "status"}
	base := filepath.Join(t.TempDir(), "shop", "orders.parquet")
	writeDupBase(t, base, cols, dupRow{sp("1"), sp("a")}, dupRow{sp("1"), sp("b")})
	d, r := writeDupPair(t, base, 0, cols, []string{"id"}, dupChange{row: dupRow{sp("1"), sp("c")}, at: 0})
	if err := pgChainKeyFaults(ctx, duck, base, []string{d}, []string{r}, pgKeyCheck{schema: "shop", table: "orders", columns: []string{"id"}}); err != nil {
		t.Fatal(err)
	}
	line := logs.String()
	for _, want := range []string{"already holds some keys more than once", "schema=shop", "table=orders", "keys=1"} {
		if !strings.Contains(line, want) {
			t.Fatalf("the log does not say %q:\n%s", want, line)
		}
	}
}
