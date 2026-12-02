package pgdelta

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// A table file may hold its integer key columns as their type, not as
// text. Every reader that finds a row by its key still compares the key's
// text, the text pgoutput sends, so each of them must spell the stored
// integer back as that text: these tests write the same rows twice, once
// every column text and once with the integer key columns typed, and ask
// both files the same questions.

// typedKeyTable is one table of these tests: its columns in the table's
// order, its key columns in the key's order, which of them the typed file
// stores as their type (and as what), and its rows.
type typedKeyTable struct {
	name    string
	cols    []string
	keyCols []string
	typed   map[string]string
	rows    [][]cell
	// rowGroup is the file's row group size; 0 is 2, so a few rows span
	// several.
	rowGroup int
}

func typedKeyTables() []typedKeyTable {
	return []typedKeyTable{
		{
			// Every column a key column, all integers, as a new_order table:
			// the extremes of each type, zero, negatives.
			name:    "every column an integer key",
			cols:    []string{"no_w_id", "no_d_id", "no_o_id"},
			keyCols: []string{"no_w_id", "no_d_id", "no_o_id"},
			typed:   map[string]string{"no_w_id": "INTEGER", "no_d_id": "SMALLINT", "no_o_id": "BIGINT"},
			rows: [][]cell{
				{v("-2147483648"), v("-32768"), v("-9223372036854775808")},
				{v("2147483647"), v("32767"), v("9223372036854775807")},
				{v("0"), v("0"), v("0")},
				{v("1"), v("2"), v("3")},
				{v("-5"), v("7"), v("10")},
				{v("1"), v("2"), v("4")},
				{v("10"), v("1"), v("1")},
			},
		},
		{
			// An integer key and only text beside it, the text holding what
			// the key's escaping is about.
			name:    "an integer key and text",
			cols:    []string{"id", "t"},
			keyCols: []string{"id"},
			typed:   map[string]string{"id": "BIGINT"},
			rows: [][]cell{
				{v("1"), v("a|b")},
				{v("2"), v(`back\slash`)},
				{v("0"), v("")},
				{v("-1"), null},
				{v("10"), v("01")},
				{v("-9223372036854775808"), v("min")},
				{v("9223372036854775807"), v("max")},
			},
		},
		{
			// A key of an integer and text, the integer's column named with
			// a capital and a blank; the text holds what looks like another
			// type, padding, accents, a pipe and a backslash.
			name:    "a key of an integer and text",
			cols:    []string{"Mixed Case", "k", "val"},
			keyCols: []string{"Mixed Case", "k"},
			typed:   map[string]string{"Mixed Case": "SMALLINT"},
			rows: [][]cell{
				{v("1"), v("a|b"), v("v1")},
				{v("1"), v(`back\slash`), v("v2")},
				{v("1"), v("01"), v("v3")},
				{v("1"), v("1"), v("v4")},
				{v("2"), v("t"), v("v5")},
				{v("2"), v("infinity"), v("v6")},
				{v("2"), v(""), null},
				{v("-32768"), v("ab   "), v("v8")},
				{v("32767"), v("é"), v("v9")},
				{v("32767"), v("é"), v("v10")},
				{v("0"), v("|"), v("v11")},
				{v("0"), v(`\`), v("v12")},
				{v("0"), v(`\|`), v("v13")},
			},
		},
	}
}

// keysOf is each row's key as the index names it, from its text.
func (tt typedKeyTable) keysOf() []string {
	at := make([]int, len(tt.keyCols))
	for i, k := range tt.keyCols {
		at[i] = indexOf(tt.cols, k)
	}
	out := make([]string, len(tt.rows))
	for r, row := range tt.rows {
		parts := make([]string, len(at))
		for i, c := range at {
			parts[i] = row[c].s
		}
		out[r] = KeyOf(parts)
	}
	return out
}

// absentKeys are keys no row holds, some of them the text of a key some
// row holds spelled another way an integer may be read from.
func (tt typedKeyTable) absentKeys() []string {
	switch len(tt.keyCols) {
	case 1:
		// Past an int8's range too: a key text no integer of the column
		// can spell.
		return []string{"01", "+1", "-0", " 1", "1 ", "1.0", "99", "", "abc", "99999999999999999999"}
	case 2:
		// 40000 is past a smallint's range.
		return []string{KeyOf([]string{"01", "a|b"}), KeyOf([]string{"+1", "a|b"}), KeyOf([]string{"1", "A|B"}), KeyOf([]string{"-0", "|"}), KeyOf([]string{"3", "t"}),
			KeyOf([]string{"", ""}), KeyOf([]string{"abc", "t"}), KeyOf([]string{"40000", "t"}), KeyOf([]string{"99999999999999999999", "a|b"}), ""}
	}
	return []string{KeyOf([]string{"01", "2", "3"}), KeyOf([]string{"1", "02", "3"}), KeyOf([]string{"1", "2", "+3"}), KeyOf([]string{"-0", "0", "0"}), KeyOf([]string{"9", "9", "9"}),
		"", KeyOf([]string{"abc", "2", "3"}), KeyOf([]string{"1", "40000", "3"}), KeyOf([]string{"1", "2", "99999999999999999999"})}
}

func indexOf(s []string, x string) int {
	for i, y := range s {
		if y == x {
			return i
		}
	}
	panic("no column " + x)
}

// writeTypedKeyBase writes tt's rows at path, through the snapshot's own
// writer: with the key columns of tt.typed stored as their type, or (typed
// false) every column text.
func writeTypedKeyBase(t *testing.T, path string, tt typedKeyTable, typed bool, rows [][]cell) {
	t.Helper()
	var as map[string]string
	if typed {
		as = tt.typed
	}
	group := tt.rowGroup
	if group == 0 {
		group = 2
	}
	w, err := baseline.NewPGWriter(path, tt.cols, as, baseline.WriterConfig{Compression: "none", RowGroupSize: group})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		vals, nulls := make([]string, len(r)), make([]bool, len(r))
		for i, c := range r {
			vals[i], nulls[i] = c.s, c.null
		}
		if err := w.WriteRow(vals, nulls); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// fileTypes is the type the engine reads each named column of path as.
func fileTypes(t *testing.T, db *sql.DB, path string, cols []string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, c := range cols {
		var ty string
		if err := db.QueryRow(`SELECT typeof(` + quoteIdent(c) + `) FROM read_parquet(` + file(path) + `) LIMIT 1`).Scan(&ty); err != nil {
			t.Fatal(err)
		}
		out[c] = ty
	}
	return out
}

// The heart of it: a file that stores its integer key columns typed is
// found by its keys' text exactly as the text file of the same rows is, by
// every reader that looks a key up. A key spelled another way an integer
// could be read from ("01", "+1", "-0") is not found in either.
func TestTypedKeyFoundByItsText(t *testing.T) {
	freshNoNullMemo(t)
	smallKeyIndexBlocks(t, 2)
	ctx := context.Background()
	for _, tt := range typedKeyTables() {
		t.Run(tt.name, func(t *testing.T) {
			keys := tt.keysOf()
			want := map[string]int64{}
			for i, k := range keys {
				want[k] = int64(i)
			}
			asked := append(append([]string(nil), keys...), tt.absentKeys()...)
			valueCols := tt.cols
			var values [2]map[string]map[string]*string
			for i, typed := range []bool{false, true} {
				db := duck(t)
				base := filepath.Join(t.TempDir(), "t.parquet")
				writeTypedKeyBase(t, base, tt, typed, tt.rows)
				// The file holds the key as the test says it does, or the
				// test compares text with text.
				got := fileTypes(t, db, base, tt.keyCols)
				for _, c := range tt.keyCols {
					wantType := "VARCHAR"
					if typed && tt.typed[c] != "" {
						wantType = tt.typed[c]
					}
					if got[c] != wantType {
						t.Fatalf("typed %v: column %s is %s in the file, want %s", typed, c, got[c], wantType)
					}
				}
				byRow, err := BasePositions(ctx, db, base, tt.keyCols, func(string) bool { return true })
				if err != nil || !reflect.DeepEqual(byRow, want) {
					t.Fatalf("typed %v: BasePositions = %v, %v; want %v", typed, byRow, err, want)
				}
				joined, err := basePositionsByJoin(ctx, db, base, tt.keyCols, asked)
				if err != nil || !reflect.DeepEqual(joined, want) {
					t.Fatalf("typed %v: the join = %v, %v; want %v", typed, joined, err, want)
				}
				joinVals, err := BaseValuesOf(ctx, db, base, tt.keyCols, asked, valueCols, 0)
				if err != nil {
					t.Fatalf("typed %v: BaseValuesOf by the join: %v", typed, err)
				}
				buildIndex(t, base, tt.keyCols)
				var indexed map[string]int64
				if n := lookupsOf(func() { indexed, err = BasePositionsOf(ctx, db, base, tt.keyCols, asked) }); n != 1 {
					t.Fatalf("typed %v: answered from the index %d times", typed, n)
				}
				if err != nil || !reflect.DeepEqual(indexed, want) {
					t.Fatalf("typed %v: through the index = %v, %v; want %v", typed, indexed, err, want)
				}
				var indexVals map[string]map[string]*string
				if n := lookupsOf(func() { indexVals, err = BaseValuesOf(ctx, db, base, tt.keyCols, asked, valueCols, 0) }); n != 1 || err != nil {
					t.Fatalf("typed %v: BaseValuesOf through the index: %d lookups, %v", typed, n, err)
				}
				if !reflect.DeepEqual(cutRows(joinVals, valueCols...), cutRows(indexVals, valueCols...)) {
					t.Fatalf("typed %v: the values differ by the join and through the index:\n%v\n%v", typed, cutRows(joinVals, valueCols...), cutRows(indexVals, valueCols...))
				}
				values[i] = indexVals
			}
			// The values are the rows' own text, the key columns too.
			wantVals := map[string]string{}
			for r, k := range keys {
				parts := make([]string, len(tt.cols))
				for c, name := range tt.cols {
					if tt.rows[r][c].null {
						parts[c] = name + "=∅"
					} else {
						parts[c] = name + "=[" + tt.rows[r][c].s + "]"
					}
				}
				wantVals[k] = strings.Join(parts, " ")
			}
			for i := range values {
				if got := cutRows(values[i], valueCols...); !reflect.DeepEqual(got, wantVals) {
					t.Fatalf("typed %v: values %q, want %q", i == 1, got, wantVals)
				}
			}
		})
	}
}

// A cut over a typed key's file reads as over the text file, and as worked
// out here: the pair's rows for the keys it names, the base's for the rest,
// nothing for a key it deleted. Where every column is a key column a row the
// pair changes is a row with another key: the old one deleted, the new one
// inserted.
func TestTypedKeyCutValues(t *testing.T) {
	freshNoNullMemo(t)
	ctx := context.Background()
	for _, tt := range typedKeyTables() {
		t.Run(tt.name, func(t *testing.T) {
			keys := tt.keysOf()
			keyOf := func(row []cell) string {
				return (typedKeyTable{cols: tt.cols, keyCols: tt.keyCols, rows: [][]cell{row}}).keysOf()[0]
			}
			first := indexOf(tt.cols, tt.keyCols[0])
			// A row whose key no row holds: the first key column moved to a
			// value none holds.
			inserted := append([]cell(nil), tt.rows[0]...)
			inserted[first] = v("12345")
			insertedKey := keyOf(inserted)
			want := map[string][]cell{}
			for r, k := range keys {
				want[k] = tt.rows[r]
			}
			changes := []change{{key: keys[2], del: true}, {key: insertedKey, row: inserted}}
			delete(want, keys[2])
			want[insertedKey] = inserted
			asked := append(append([]string(nil), keys...), insertedKey, "nowhere")
			var movedKey string
			if last := len(tt.cols) - 1; contains(tt.keyCols, tt.cols[last]) {
				moved := append([]cell(nil), tt.rows[1]...)
				moved[first] = v("23456")
				movedKey = keyOf(moved)
				changes = append(changes, change{key: keys[1], del: true}, change{key: movedKey, row: moved})
				delete(want, keys[1])
				want[movedKey] = moved
				asked = append(asked, movedKey)
			} else {
				changed := append([]cell(nil), tt.rows[1]...)
				changed[last] = v("changed")
				changes = append(changes, change{key: keys[1], row: changed})
				want[keys[1]] = changed
			}
			wantRows := map[string]string{}
			for k, row := range want {
				wantRows[k] = rowText(tt.cols, row)
			}
			for _, typed := range []bool{false, true} {
				db := duck(t)
				base := filepath.Join(t.TempDir(), "t.parquet")
				writeTypedKeyBase(t, base, tt, typed, tt.rows)
				dead, rows := pair(t, db, base, 0, tt.cols, tt.keyCols, changes...)
				vals, err := CutValuesOf(ctx, db, base, []string{dead}, []string{rows}, tt.keyCols, asked, tt.cols, 0)
				if err != nil {
					t.Fatalf("typed %v: %v", typed, err)
				}
				got := cutRows(vals, tt.cols...)
				if !reflect.DeepEqual(got, wantRows) {
					t.Fatalf("typed %v: the cut\n%q\nwant\n%q", typed, got, wantRows)
				}
				if movedKey == "" && !strings.Contains(got[keys[1]], "=[changed]") {
					t.Fatalf("typed %v: the changed key's row is %q", typed, got[keys[1]])
				}
				if got[insertedKey] != rowText(tt.cols, inserted) {
					t.Fatalf("typed %v: the inserted key's row is %q", typed, got[insertedKey])
				}
			}
		})
	}
}

// rowText is a row as cutRows prints it.
func rowText(cols []string, row []cell) string {
	parts := make([]string, len(cols))
	for c, name := range cols {
		if row[c].null {
			parts[c] = name + "=∅"
		} else {
			parts[c] = name + "=[" + row[c].s + "]"
		}
	}
	return strings.Join(parts, " ")
}

func contains(s []string, x string) bool {
	for _, y := range s {
		if y == x {
			return true
		}
	}
	return false
}

// A typed key held twice, or NULL, is the same error as in a text file: by
// the join, and when the key index is built.
func TestTypedKeyTwiceOrNull(t *testing.T) {
	freshNoNullMemo(t)
	ctx := context.Background()
	tables := typedKeyTables()
	intText, mixed := tables[1], tables[2]
	for _, tc := range []struct {
		name  string
		tt    typedKeyTable
		rows  [][]cell
		asked []string
		want  string
	}{
		// The words looked for are not in the test's own name, which
		// the file's folder carries.
		{"repeated", intText, [][]cell{{v("1"), v("a")}, {v("7"), v("b")}, {v("7"), v("c")}}, []string{"7", "1"}, `holds key "7" twice`},
		{"missing", intText, [][]cell{{v("1"), v("a")}, {null, v("b")}}, []string{"7", "1"}, "has no value in a key column"},
		{"repeated of two parts", mixed, [][]cell{{v("1"), v("a|b"), v("x")}, {v("7"), v("x"), v("y")}, {v("7"), v("x"), v("z")}},
			[]string{KeyOf([]string{"7", "x"}), KeyOf([]string{"1", "a|b"})}, `holds key "7|x" twice`},
		{"missing integer part", mixed, [][]cell{{v("1"), v("a"), v("x")}, {null, v("b"), v("y")}}, []string{KeyOf([]string{"1", "a"})}, "has no value in a key column"},
		{"missing text part", mixed, [][]cell{{v("1"), v("a"), v("x")}, {v("2"), null, v("y")}}, []string{KeyOf([]string{"1", "a"})}, "has no value in a key column"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := duck(t)
			base := filepath.Join(t.TempDir(), "t.parquet")
			writeTypedKeyBase(t, base, tc.tt, true, tc.rows)
			for c, as := range tc.tt.typed {
				if ty := fileTypes(t, db, base, []string{c})[c]; ty != as {
					t.Fatalf("key column %s is %s in the file", c, ty)
				}
			}
			if _, err := basePositionsByJoin(ctx, db, base, tc.tt.keyCols, tc.asked); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("the join: %v, want an error saying %q", err, tc.want)
			}
			_, err := BuildKeyIndex(ctx, base, tc.tt.keyCols, duckdbutil.Tuning{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("the index's build: %v, want an error saying %q", err, tc.want)
			}
		})
	}
}

// The room a key index needs is the TEXT of its keys, which is what it
// holds and what its sort spills: not the bytes the file stores the key
// columns in. An integer stored as its type takes fewer bytes than its
// text, and a text column stored with a dictionary takes the dictionary
// and an index per row. A folder with room for the stored bytes and not
// for the text skips the build. (A key of integers only is held as its
// numbers, and needs their room: TestKeyIndexRoomOfIntegers.)
func TestKeyIndexRoomIsTheKeysText(t *testing.T) {
	freshNoKeyIndexMemo(t)
	const n = 20000
	for _, tc := range []struct {
		name string
		tt   typedKeyTable
		dict string // a text key column that must be stored with a dictionary
	}{
		{
			name: "an integer key column stored typed, beside a text one",
			tt: func() typedKeyTable {
				tt := typedKeyTable{cols: []string{"id", "val"}, keyCols: []string{"id", "val"}, typed: map[string]string{"id": "BIGINT"}, rowGroup: n}
				for i := range n {
					tt.rows = append(tt.rows, []cell{v(strconv.FormatInt(1_000_000_000_000_000_000+int64(i), 10)), v("x")})
				}
				return tt
			}(),
		},
		{
			name: "a text key column with a dictionary",
			tt: func() typedKeyTable {
				// The writer gives a text column a dictionary only in a
				// file that stores some column typed: n here.
				tt := typedKeyTable{cols: []string{"w", "o", "n"}, keyCols: []string{"w", "o"}, typed: map[string]string{"n": "INTEGER"}, rowGroup: n}
				wide := []string{strings.Repeat("a", 60), strings.Repeat("b", 60), strings.Repeat("c", 60)}
				for i := range n {
					tt.rows = append(tt.rows, []cell{v(wide[i%3]), v(strconv.Itoa(i)), v("1")})
				}
				return tt
			}(),
			dict: "w",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := duck(t)
			base := filepath.Join(t.TempDir(), "t.parquet")
			writeTypedKeyBase(t, base, tc.tt, true, tc.tt.rows)
			if tc.dict != "" {
				var enc string
				if err := db.QueryRow(`SELECT string_agg(encodings, ',') FROM parquet_metadata(` + file(base) + `) WHERE path_in_schema = ` + quote(tc.dict)).Scan(&enc); err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(enc, "DICTIONARY") {
					t.Fatalf("column %s is stored %s, not with a dictionary", tc.dict, enc)
				}
			} else if ty := fileTypes(t, db, base, tc.tt.keyCols)["id"]; ty != "BIGINT" {
				t.Fatalf("the key is %s in the file", ty)
			}
			// What the file stores the key columns in, and their text.
			in := make([]string, len(tc.tt.keyCols))
			for i, c := range tc.tt.keyCols {
				in[i] = quote(c)
			}
			var stored, text int64
			if err := db.QueryRow(`SELECT sum(total_uncompressed_size) FROM parquet_metadata(` + file(base) + `) WHERE path_in_schema IN (` + strings.Join(in, ", ") + `)`).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			for _, k := range tc.tt.keysOf() {
				text += int64(len(k))
			}
			mult := int64(1)
			if spill := duckdbutil.ScratchDir(); spill == "" || sameFileSystem(filepath.Dir(base), spill) {
				mult = 2
			}
			byStored, byText := mult*(stored+n*12), mult*(text+n*12)
			free := (byStored + byText) / 2
			if !(byStored < free && free < byText) {
				t.Fatalf("no room between the stored bytes (%d) and the text (%d): the test proves nothing", byStored, byText)
			}
			was := keyIndexDiskSpace
			keyIndexDiskSpace = func(string) (uint64, uint64, error) { return uint64(free) + uint64(1<<30), 1 << 40, nil }
			t.Cleanup(func() { keyIndexDiskSpace = was })
			res, err := BuildKeyIndex(context.Background(), base, tc.tt.keyCols, duckdbutil.Tuning{})
			if err != nil || res.Skipped == "" || !res.Warn || exists(res.Path) {
				t.Fatalf("room for %d bytes, keys of %d bytes of text: %+v, %v", free, byText, res, err)
			}
			// With room for the text, it is built.
			keyIndexDiskSpace = func(string) (uint64, uint64, error) { return uint64(byText) + uint64(1<<30), 1 << 40, nil }
			freshNoKeyIndexMemo(t)
			if res, err := BuildKeyIndex(context.Background(), base, tc.tt.keyCols, duckdbutil.Tuning{}); err != nil || res.Skipped != "" || !exists(res.Path) {
				t.Fatalf("room for the text: %+v, %v", res, err)
			}
		})
	}
}

// A text whose size cannot be read lets the build through with a warning,
// and a cancelled one says nothing; a key column NULL in every row counts
// for nothing and the build then refuses the file; a file of no rows needs
// no room.
func TestKeyIndexRoomUnmeasured(t *testing.T) {
	freshNoKeyIndexMemo(t)
	ctx := context.Background()
	db := duck(t)
	quoted := []string{quoteIdent("id")}
	warns := captureLog(t)
	const msg = "the size of its keys' text cannot be read"
	if r := keyIndexSpaceShort(ctx, db, filepath.Join(t.TempDir(), "gone.parquet"), quoted, 10); r != "" || warns(msg) != 1 {
		t.Fatalf("a file that cannot be read: %q, %d warnings", r, warns(msg))
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if r := keyIndexSpaceShort(cancelled, db, filepath.Join(t.TempDir(), "gone.parquet"), quoted, 10); r != "" || warns(msg) != 1 {
		t.Fatalf("a cancelled read: %q, %d warnings in all", r, warns(msg))
	}

	tt := typedKeyTables()[1]
	// Room for a number per row, twice, and nothing for the keys.
	was := keyIndexDiskSpace
	t.Cleanup(func() { keyIndexDiskSpace = was })
	keyIndexDiskSpace = func(string) (uint64, uint64, error) { return uint64(2*2*12) + uint64(1<<30), 1 << 40, nil }
	nulls := filepath.Join(t.TempDir(), "t.parquet")
	writeTypedKeyBase(t, nulls, tt, true, [][]cell{{null, v("a")}, {null, v("b")}})
	if r := keyIndexSpaceShort(ctx, db, nulls, quoted, 2); r != "" {
		t.Fatalf("keys that are all NULL: %q", r)
	}
	// The build of an integer key's index asks a fixed room per row, NULL or
	// not (TestKeyIndexRoomOfIntegers): given it, it reads the NULL.
	keyIndexDiskSpace = func(string) (uint64, uint64, error) { return uint64(2*2*(8+12)) + uint64(1<<30), 1 << 40, nil }
	if _, err := BuildKeyIndex(ctx, nulls, tt.keyCols, duckdbutil.Tuning{}); err == nil || !strings.Contains(err.Error(), "has no value in a key column") {
		t.Fatalf("the build over keys that are all NULL: %v", err)
	}
	keyIndexDiskSpace = func(string) (uint64, uint64, error) { return uint64(1 << 30), 1 << 40, nil }
	empty := filepath.Join(t.TempDir(), "t.parquet")
	writeTypedKeyBase(t, empty, tt, true, nil)
	if r := keyIndexSpaceShort(ctx, db, empty, quoted, 0); r != "" {
		t.Fatalf("a file of no rows: %q", r)
	}
	res, err := BuildKeyIndex(ctx, empty, tt.keyCols, duckdbutil.Tuning{})
	if err != nil || res.Skipped != "" || res.Records != 0 {
		t.Fatalf("the build over a file of no rows: %+v, %v", res, err)
	}
	if n := warns(msg); n != 1 {
		t.Fatalf("%d warnings in all", n)
	}
}
