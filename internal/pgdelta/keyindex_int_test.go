package pgdelta

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// The key index of a file whose key columns are all stored as integers holds
// the numbers themselves (version 2), and answers every question as the
// index of the same rows stored as text (version 1) and as the join over the
// file: these tests ask both.

// keyIndexVersionOf is the version of the index beside base.
func keyIndexVersionOf(t *testing.T, base string) uint16 {
	t.Helper()
	ix, err := openKeyIndex(base)
	if err != nil {
		t.Fatalf("open the key index of %s: %v", base, err)
	}
	defer ix.Close()
	return ix.version
}

// Which version a build writes: integers only when every key column is
// stored as SMALLINT, INTEGER or BIGINT; text for a text file (the typed
// copy off), and for a key that mixes an integer with text.
func TestKeyIndexVersionFollowsTheKeyColumns(t *testing.T) {
	freshNoNullMemo(t)
	freshNoKeyIndexMemo(t)
	tables := typedKeyTables()
	for _, tc := range []struct {
		tt    typedKeyTable
		typed bool
		want  uint16
	}{
		{tables[0], true, keyIndexVersionInt},
		{tables[0], false, keyIndexVersionText},
		{tables[1], true, keyIndexVersionInt},
		{tables[1], false, keyIndexVersionText},
		{tables[2], true, keyIndexVersionText},
		{tables[2], false, keyIndexVersionText},
	} {
		base := filepath.Join(t.TempDir(), "t.parquet")
		writeTypedKeyBase(t, base, tc.tt, tc.typed, tc.tt.rows)
		buildIndex(t, base, tc.tt.keyCols)
		if got := keyIndexVersionOf(t, base); got != tc.want {
			t.Errorf("%s, typed %v: version %d, want %d", tc.tt.name, tc.typed, got, tc.want)
		}
	}
}

// intKeyRows is n rows of an integer key whose order as numbers, as text and
// as the file holds them all differ: the extremes of each type, zero,
// negatives, 9 before 10, in a shuffled order (sorted false) or in the
// key's order, as BINTRAIL_PG_SORTED_COPY writes a file (sorted true).
func intKeyRows(n int, sorted bool) (keys []int64, rows [][]cell) {
	seen := map[int64]bool{}
	add := func(k int64) {
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	for _, k := range []int64{-9223372036854775808, 9223372036854775807, -2147483648, 2147483647, -32768, 32767, 0, 1, -1, 9, 10, 99, 100, -9, -10} {
		add(k)
	}
	r := rand.New(rand.NewSource(1))
	for len(keys) < n {
		add(r.Int63n(2_000_001) - 1_000_000)
	}
	if sorted {
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	} else {
		r.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	}
	for i, k := range keys {
		rows = append(rows, []cell{v(strconv.FormatInt(k, 10)), v("v" + strconv.Itoa(i))})
	}
	return keys, rows
}

// Keys found through an integer index across many blocks: every key at its
// row, whatever order the file holds them in, asked in any order; and the
// spellings of an integer the file's text never has are absent.
func TestKeyIndexOfIntegersFindsEveryKey(t *testing.T) {
	freshNoNullMemo(t)
	freshNoKeyIndexMemo(t)
	smallKeyIndexBlocks(t, 3)
	ctx := context.Background()
	absent := []string{"01", "+1", "-0", " 1", "1 ", "1.0", "", "abc", "99999999999999999999", "-9223372036854775809",
		`1\`, "1|2", KeyOf([]string{"1|"}), "1e3", "0x10", "١"}
	for _, sorted := range []bool{false, true} {
		keys, rows := intKeyRows(200, sorted)
		tt := typedKeyTable{name: "an integer key", cols: []string{"id", "val"}, keyCols: []string{"id"}, typed: map[string]string{"id": "BIGINT"}, rows: rows, rowGroup: 16}
		want := map[string]int64{}
		var asked []string
		for i, k := range keys {
			want[strconv.FormatInt(k, 10)] = int64(i)
			asked = append(asked, strconv.FormatInt(k, 10))
		}
		// Asked in their order as text, as the lookup used to sort them.
		sort.Strings(asked)
		asked = append(asked, absent...)
		var answers [2]map[string]int64
		for i, typed := range []bool{false, true} {
			db := duck(t)
			base := filepath.Join(t.TempDir(), "t.parquet")
			writeTypedKeyBase(t, base, tt, typed, tt.rows)
			joined, err := basePositionsByJoin(ctx, db, base, tt.keyCols, asked)
			if err != nil || !reflect.DeepEqual(joined, want) {
				t.Fatalf("sorted %v typed %v: the join = %v, %v", sorted, typed, joined, err)
			}
			buildIndex(t, base, tt.keyCols)
			wantVersion := keyIndexVersionText
			if typed {
				wantVersion = keyIndexVersionInt
			}
			if got := keyIndexVersionOf(t, base); got != wantVersion {
				t.Fatalf("sorted %v typed %v: version %d, want %d", sorted, typed, got, wantVersion)
			}
			var got map[string]int64
			if n := lookupsOf(func() { got, err = BasePositionsOf(ctx, db, base, tt.keyCols, asked) }); n != 1 || err != nil {
				t.Fatalf("sorted %v typed %v: answered from the index %d times: %v", sorted, typed, n, err)
			}
			if !reflect.DeepEqual(got, want) {
				for k, at := range want {
					if g, ok := got[k]; !ok || g != at {
						t.Errorf("key %s: row %d, %v; want %d", k, g, ok, at)
					}
				}
				for k := range got {
					if _, ok := want[k]; !ok {
						t.Errorf("key %q found, and no row holds it", k)
					}
				}
				t.Fatalf("sorted %v typed %v: the index answers otherwise than the join", sorted, typed)
			}
			// One key at a time too: a lookup of one key reads one block.
			for _, k := range []string{"-9223372036854775808", "9223372036854775807", "9", "10", "-1", "0"} {
				one, err := BasePositionsOf(ctx, db, base, tt.keyCols, []string{k})
				if err != nil || len(one) != 1 || one[k] != want[k] {
					t.Fatalf("sorted %v typed %v: key %s alone: %v, %v", sorted, typed, k, one, err)
				}
			}
			answers[i] = got
		}
		if !reflect.DeepEqual(answers[0], answers[1]) {
			t.Fatalf("sorted %v: the text index and the integer index answer otherwise", sorted)
		}
	}
}

// A key of several integer columns, of every width, holds its parts in the
// key's order, each a number: (1, 10) and (10, 1) are two keys, and so are
// (1, -1) and (-1, 1).
func TestKeyIndexOfSeveralIntegerColumns(t *testing.T) {
	freshNoNullMemo(t)
	freshNoKeyIndexMemo(t)
	smallKeyIndexBlocks(t, 2)
	ctx := context.Background()
	tt := typedKeyTable{
		name: "several", cols: []string{"a", "Mixed Case", "c", "val"}, keyCols: []string{"c", "a", "Mixed Case"},
		typed: map[string]string{"a": "SMALLINT", "Mixed Case": "INTEGER", "c": "BIGINT"},
	}
	parts := [][3]string{{"1", "10", "0"}, {"10", "1", "0"}, {"1", "-1", "0"}, {"-1", "1", "0"}, {"-32768", "-2147483648", "-9223372036854775808"},
		{"32767", "2147483647", "9223372036854775807"}, {"0", "0", "0"}, {"9", "9", "9"}, {"9", "10", "9"}}
	for i, p := range parts {
		tt.rows = append(tt.rows, []cell{v(p[0]), v(p[1]), v(p[2]), v("v" + strconv.Itoa(i))})
	}
	keys := tt.keysOf()
	want := map[string]int64{}
	for i, k := range keys {
		want[k] = int64(i)
	}
	asked := append(append([]string(nil), keys...), KeyOf([]string{"0", "1", "10"}), KeyOf([]string{"0", "01", "10"}), KeyOf([]string{"0", "1"}),
		KeyOf([]string{"0", "1", "10", "4"}), KeyOf([]string{"0", "40000", "0"}), "0|1|10|", "0||1")
	db := duck(t)
	base := filepath.Join(t.TempDir(), "t.parquet")
	writeTypedKeyBase(t, base, tt, true, tt.rows)
	buildIndex(t, base, tt.keyCols)
	if got := keyIndexVersionOf(t, base); got != keyIndexVersionInt {
		t.Fatalf("version %d", got)
	}
	joined, err := basePositionsByJoin(ctx, db, base, tt.keyCols, asked)
	if err != nil || !reflect.DeepEqual(joined, want) {
		t.Fatalf("the join = %v, %v; want %v", joined, err, want)
	}
	var got map[string]int64
	if n := lookupsOf(func() { got, err = BasePositionsOf(ctx, db, base, tt.keyCols, asked) }); n != 1 || err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("through the index (%d lookups) = %v, %v; want %v", n, got, err, want)
	}
	vals, err := BaseValuesOf(ctx, db, base, tt.keyCols, asked, tt.cols, 0)
	if err != nil {
		t.Fatal(err)
	}
	for r, k := range keys {
		if got := cutRows(vals, tt.cols...)[k]; got != rowText(tt.cols, tt.rows[r]) {
			t.Fatalf("key %s: %q, want %q", k, got, rowText(tt.cols, tt.rows[r]))
		}
	}
}

// An index written by a build before the integer index (version 1, the
// keys' text) beside a file that stores its key as integers is still that
// file's: it is read as text, answers as the join does, and is not built
// again.
func TestKeyIndexOfTextBesideAnIntegerFileIsKept(t *testing.T) {
	freshNoNullMemo(t)
	freshNoKeyIndexMemo(t)
	smallKeyIndexBlocks(t, 2)
	ctx := context.Background()
	keys, rows := intKeyRows(40, false)
	tt := typedKeyTable{cols: []string{"id", "val"}, keyCols: []string{"id"}, typed: map[string]string{"id": "BIGINT"}, rows: rows, rowGroup: 8}
	db := duck(t)
	base := filepath.Join(t.TempDir(), "t.parquet")
	writeTypedKeyBase(t, base, tt, true, tt.rows)
	// The old build's records: each key's text, in the order of its bytes.
	type rec struct {
		key string
		row int
	}
	var recs []rec
	want := map[string]int64{}
	for i, k := range keys {
		recs = append(recs, rec{strconv.FormatInt(k, 10), i})
		want[strconv.FormatInt(k, 10)] = int64(i)
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].key < recs[j].key })
	var kv []any
	for _, r := range recs {
		kv = append(kv, []byte(r.key), r.row)
	}
	bind, err := bindingOf(base)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeKeyIndexFile(ctx, KeyIndexPath(base), bind, keyIndexVersionText, tt.keyCols, recordsOf(kv...)); err != nil {
		t.Fatal(err)
	}
	builds := countBuilds(t)
	if d := EnsureKeyIndex(ctx, "s", "t", base, tt.keyCols, duckdbutil.Tuning{}); d != 0 || *builds != 0 {
		t.Fatalf("the old index was built again: %d builds", *builds)
	}
	if got := keyIndexVersionOf(t, base); got != keyIndexVersionText {
		t.Fatalf("version %d beside the file", got)
	}
	asked := append(func() []string {
		var s []string
		for k := range want {
			s = append(s, k)
		}
		return s
	}(), "01", "-0", "nowhere")
	var got map[string]int64
	if n := lookupsOf(func() { got, err = BasePositionsOf(ctx, db, base, tt.keyCols, asked) }); n != 1 || err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("through the old index (%d lookups) = %v, %v", n, got, err)
	}
}

// An integer index whose record is not a number per key column is damaged:
// the lookup reads the file and removes it.
func TestKeyIndexOfIntegersWithARecordOfTheWrongLength(t *testing.T) {
	freshNoNullMemo(t)
	freshNoKeyIndexMemo(t)
	ctx := context.Background()
	tt := typedKeyTable{cols: []string{"id", "val"}, keyCols: []string{"id"}, typed: map[string]string{"id": "BIGINT"},
		rows: [][]cell{{v("1"), v("a")}, {v("300"), v("b")}}}
	db := duck(t)
	base := filepath.Join(t.TempDir(), "t.parquet")
	writeTypedKeyBase(t, base, tt, true, tt.rows)
	bind, err := bindingOf(base)
	if err != nil {
		t.Fatal(err)
	}
	one := appendIntKeyPart(nil, 1)
	short := appendIntKeyPart(nil, 300)[:7]
	if err := writeKeyIndexFile(ctx, KeyIndexPath(base), bind, keyIndexVersionInt, tt.keyCols, recordsOf(one, 0, append(short[:0:0], short...), 1)); err != nil {
		t.Fatal(err)
	}
	got, err := BasePositionsOf(ctx, db, base, tt.keyCols, []string{"300", "1"})
	if err != nil || !reflect.DeepEqual(got, map[string]int64{"1": 0, "300": 1}) {
		t.Fatalf("%v, %v", got, err)
	}
	if exists(KeyIndexPath(base)) {
		t.Fatal("the damaged index is still beside the file")
	}
}

// The key texts a number per key column is read from: only the one way
// PostgreSQL and the file's text spell each integer.
func TestIntKeyOf(t *testing.T) {
	for _, tc := range []struct {
		key  string
		n    int
		want []int64
	}{
		{"1", 1, []int64{1}},
		{"-9223372036854775808", 1, []int64{-9223372036854775808}},
		{"9223372036854775807|0|-5", 3, []int64{9223372036854775807, 0, -5}},
		{"01", 1, nil},
		{"+1", 1, nil},
		{"-0", 1, nil},
		{" 1", 1, nil},
		{"", 1, nil},
		{"1|2", 1, nil},
		{"1", 2, nil},
		{`1\|2`, 2, nil},
		{"9223372036854775808", 1, nil},
		{"1||2", 3, nil},
	} {
		b, ok := intKeyOf(tc.key, tc.n)
		if tc.want == nil {
			if ok {
				t.Errorf("%q over %d columns: read as %x", tc.key, tc.n, b)
			}
			continue
		}
		var w []byte
		for _, x := range tc.want {
			w = appendIntKeyPart(w, x)
		}
		if !ok || string(b) != string(w) {
			t.Errorf("%q over %d columns: %x, %v; want %x", tc.key, tc.n, b, ok, w)
		}
		if text := intKeyText(b); text != tc.key {
			t.Errorf("%q: read back as %q", tc.key, text)
		}
	}
	// The bytes sort as the numbers do.
	nums := []int64{-9223372036854775808, -10, -9, -1, 0, 1, 9, 10, 9223372036854775807}
	for i := 1; i < len(nums); i++ {
		if a, b := appendIntKeyPart(nil, nums[i-1]), appendIntKeyPart(nil, nums[i]); strings.Compare(string(a), string(b)) >= 0 {
			t.Errorf("%d does not sort before %d", nums[i-1], nums[i])
		}
	}
}

// The room an integer index needs is a number per key column and a row
// number per row, not the keys' text: the build reads no text to measure it.
func TestKeyIndexRoomOfIntegers(t *testing.T) {
	freshNoKeyIndexMemo(t)
	const n = 20000
	tt := typedKeyTable{cols: []string{"id", "val"}, keyCols: []string{"id"}, typed: map[string]string{"id": "BIGINT"}, rowGroup: n}
	for i := range n {
		tt.rows = append(tt.rows, []cell{v(strconv.FormatInt(1_000_000_000_000_000_000+int64(i), 10)), v("x")})
	}
	base := filepath.Join(t.TempDir(), "t.parquet")
	writeTypedKeyBase(t, base, tt, true, tt.rows)
	mult := int64(1)
	if spill := duckdbutil.ScratchDir(); spill == "" || sameFileSystem(filepath.Dir(base), spill) {
		mult = 2
	}
	need := mult * n * (8 + 12)
	was := keyIndexDiskSpace
	t.Cleanup(func() { keyIndexDiskSpace = was })
	keyIndexDiskSpace = func(string) (uint64, uint64, error) { return uint64(need) - 1 + uint64(1<<30), 1 << 40, nil }
	if res, err := BuildKeyIndex(context.Background(), base, tt.keyCols, duckdbutil.Tuning{}); err != nil || res.Skipped == "" || !res.Warn || exists(res.Path) {
		t.Fatalf("one byte short: %+v, %v", res, err)
	}
	// The keys' text (19 digits each) would need more than this.
	keyIndexDiskSpace = func(string) (uint64, uint64, error) { return uint64(need) + uint64(1<<30), 1 << 40, nil }
	if res, err := BuildKeyIndex(context.Background(), base, tt.keyCols, duckdbutil.Tuning{}); err != nil || res.Skipped != "" || !exists(res.Path) {
		t.Fatalf("room for the numbers: %+v, %v", res, err)
	}
	if fi, err := os.Stat(KeyIndexPath(base)); err != nil || fi.Size() > n*(8+12) {
		t.Fatalf("the index takes %v bytes, more than the room asked for", fi)
	}
}
