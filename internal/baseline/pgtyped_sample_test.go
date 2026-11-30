package baseline

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
)

// pgSampleCut writes rows to a typed PGWriter until it opens its file (the
// sample is over) and is the number of rows written then, or fails the test
// past limit rows, before a sample that is not bounded runs the process out
// of memory. The file is closed and its text columns' encodings returned,
// dictionary or not, by name.
func pgSampleCut(t *testing.T, names []string, typed map[string]string, limit int, row func(i int) ([]string, []bool)) (int, map[string]bool) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.parquet")
	w, err := NewPGWriter(path, names, typed, WriterConfig{Compression: "none", RowGroupSize: 200_000})
	if err != nil {
		t.Fatal(err)
	}
	cut := 0
	for i := 0; i < limit; i++ {
		values, nulls := row(i)
		if err := w.WriteRow(values, nulls); err != nil {
			t.Fatal(err)
		}
		if w.pw != nil {
			cut = i + 1
			break
		}
	}
	if cut == 0 {
		w.Abort()
		t.Fatalf("still sampling after %d rows: %d bytes held", limit, w.heldBytes)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	st, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(file, st.Size())
	if err != nil {
		t.Fatal(err)
	}
	dict := map[string]bool{}
	for _, c := range f.Metadata().RowGroups[0].Columns {
		name := strings.Join(c.MetaData.PathInSchema, ".")
		if typed[name] != "" {
			continue
		}
		dict[name] = slices.Contains(c.MetaData.Encoding, format.RLEDictionary)
	}
	return cut, dict
}

// The sample counts a text column's bytes whether or not the column can
// still get a dictionary: a wide value per row stops it long before
// pgDictionarySampleRows, both while its values are counted for a
// dictionary (each new one counted twice, the row's and the count's, a
// repeated one once) and after there are too many of them (once). A column whose values repeat still
// gets its dictionary and one of a value per row none.
func TestPGSampleBoundedByWideText(t *testing.T) {
	const wide = 64 << 10
	names := []string{"id", "k", "j"}
	typed := map[string]string{"id": "INTEGER"}
	big := func(i int) string { return fmt.Sprintf("%08d", i) + strings.Repeat("x", wide-8) }

	t.Run("counted for a dictionary", func(t *testing.T) {
		cut, dict := pgSampleCut(t, names, typed, 5_000, func(i int) ([]string, []bool) {
			return []string{strconv.Itoa(i), "k" + strconv.Itoa(i%3), big(i)}, []bool{false, false, false}
		})
		// Each row holds j twice: its value and the count's copy.
		if want := pgDictionarySampleBytes / (2 * wide); cut < want*9/10 || cut > want+1 {
			t.Fatalf("sample cut at row %d, want about %d", cut, want)
		}
		if !dict["k"] || dict["j"] {
			t.Fatalf("dictionaries %v", dict)
		}
	})

	t.Run("repeating", func(t *testing.T) {
		// j's three wide values repeat: each row holds its own, the count
		// one copy of each.
		cut, dict := pgSampleCut(t, names, typed, 5_000, func(i int) ([]string, []bool) {
			return []string{strconv.Itoa(i), "k" + strconv.Itoa(i%3), big(i % 3)}, []bool{false, false, false}
		})
		if want := pgDictionarySampleBytes / wide; cut < want*9/10 || cut > want+1 {
			t.Fatalf("sample cut at row %d, want about %d", cut, want)
		}
		if !dict["k"] || !dict["j"] {
			t.Fatalf("dictionaries %v", dict)
		}
	})

	t.Run("too many to count", func(t *testing.T) {
		// j has a value per row: past half the sample's rows it gets no
		// dictionary and its values are no longer counted for one, but the
		// rows still hold them. Small values until then, wide ones after.
		over := int(pgDictionaryMaxDistinct*pgDictionarySampleRows) + 1
		cut, dict := pgSampleCut(t, names, typed, over+5_000, func(i int) ([]string, []bool) {
			j := "s" + strconv.Itoa(i)
			if i >= over {
				j = big(i)
			}
			return []string{strconv.Itoa(i), "k" + strconv.Itoa(i%3), j}, []bool{false, false, false}
		})
		if cut <= over {
			t.Fatalf("sample cut at row %d, before j's wide values from row %d", cut, over)
		}
		// The small rows held at most a few MiB; each wide row holds j once.
		if wideRows, most := cut-over, pgDictionarySampleBytes/wide+1; wideRows > most || wideRows < most*8/10 {
			t.Fatalf("sample cut %d wide rows in, want at most %d and not far fewer", wideRows, most)
		}
		if !dict["k"] || dict["j"] {
			t.Fatalf("dictionaries %v", dict)
		}
	})
}

// A column stored typed counts toward the sample too: every value's cell,
// and the bytes a UUID's or a wide DECIMAL's value holds besides it. A whole
// number, a narrow DECIMAL, a boolean or a time holds none.
func TestPGSampleCountsTypedColumns(t *testing.T) {
	var names []string
	typed := map[string]string{}
	add := func(prefix, as string, n int) {
		for i := range n {
			name := fmt.Sprintf("%s%03d", prefix, i)
			names = append(names, name)
			typed[name] = as
		}
	}
	add("u", "UUID", 100)
	add("d", "DECIMAL(38,2)", 50)
	add("n", "INTEGER", 50)
	add("m", "DECIMAL(10,2)", 50)
	add("b", "BOOLEAN", 10)
	names = append(names, "t")
	values := make([]string, len(names))
	for i, n := range names {
		switch typed[n] {
		case "UUID":
			values[i] = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
		case "DECIMAL(38,2)":
			values[i] = "123456789012345678901234.56"
		case "INTEGER":
			values[i] = "42"
		case "DECIMAL(10,2)":
			values[i] = "12345678.90"
		case "BOOLEAN":
			values[i] = "t"
		default:
			values[i] = "a"
		}
	}
	nulls := make([]bool, len(names))
	cut, dict := pgSampleCut(t, names, typed, pgDictionarySampleRows, func(int) ([]string, []bool) { return values, nulls })
	// Per row: the row, a cell for each column, 16 bytes for each UUID and wide
	// DECIMAL, and t's byte. t's one value is a key of its count, with its
	// copy, once.
	perRow := pgHeldRowBytes + len(names)*pgHeldCellBytes + 150*16 + 1
	if want := (pgDictionarySampleBytes - pgDistinctKeyBytes - 1 + perRow - 1) / perRow; cut != want {
		t.Fatalf("sample cut at row %d, want %d (%d bytes a row)", cut, want, perRow)
	}
	if !dict["t"] {
		t.Fatalf("dictionaries %v", dict)
	}
}

// A NULL holds its cell and nothing else, whatever the column: a table of
// NULLs is cut by its rows and cells alone.
func TestPGSampleNulls(t *testing.T) {
	var names []string
	typed := map[string]string{}
	for i := range 150 {
		name := fmt.Sprintf("u%03d", i)
		names = append(names, name)
		typed[name] = "UUID"
	}
	for i := range 150 {
		names = append(names, fmt.Sprintf("t%03d", i))
	}
	values := make([]string, len(names))
	nulls := slices.Repeat([]bool{true}, len(names))
	cut, dict := pgSampleCut(t, names, typed, pgDictionarySampleRows, func(int) ([]string, []bool) { return values, nulls })
	perRow := pgHeldRowBytes + len(names)*pgHeldCellBytes
	if want := (pgDictionarySampleBytes + perRow - 1) / perRow; cut != want {
		t.Fatalf("sample cut at row %d, want %d", cut, want)
	}
	if len(dict) != 150 {
		t.Fatalf("%d text columns in the file", len(dict))
	}
}

// A table of narrow rows is sampled on its first pgDictionarySampleRows
// rows, as before: the bytes bound only wide ones. Each value a column's
// count keeps for the first time costs its key besides its bytes.
func TestPGSampleNarrowRowsByRows(t *testing.T) {
	names := []string{"id", "k", "u"}
	cut, dict := pgSampleCut(t, names, map[string]string{"id": "BIGINT"}, pgDictionarySampleRows+1, func(i int) ([]string, []bool) {
		return []string{strconv.Itoa(i), "k" + strconv.Itoa(i%7), "u" + strconv.Itoa(i)}, []bool{false, false, false}
	})
	if cut != pgDictionarySampleRows {
		t.Fatalf("sample cut at row %d, want %d", cut, pgDictionarySampleRows)
	}
	if !dict["k"] || dict["u"] {
		t.Fatalf("dictionaries %v", dict)
	}
}

// Each value a text column's count keeps for the first time costs its key
// besides its bytes: narrow text columns of a value per row are cut by the
// keys, before any of them has too many values for a dictionary.
func TestPGSampleCountsDistinctKeys(t *testing.T) {
	names := []string{"id"}
	for i := range 20 {
		names = append(names, fmt.Sprintf("t%02d", i))
	}
	nulls := make([]bool, len(names))
	cut, _ := pgSampleCut(t, names, map[string]string{"id": "INTEGER"}, pgDictionarySampleRows, func(i int) ([]string, []bool) {
		values := slices.Repeat([]string{fmt.Sprintf("%08d", i)}, len(names))
		values[0] = strconv.Itoa(i)
		return values, nulls
	})
	// Per row: the row, a cell for each column, and for each text column
	// its 8 bytes twice (the row's and the count's) and a new key.
	perRow := pgHeldRowBytes + len(names)*pgHeldCellBytes + 20*(8+8+pgDistinctKeyBytes)
	want := (pgDictionarySampleBytes + perRow - 1) / perRow
	if over := int(pgDictionaryMaxDistinct * pgDictionarySampleRows); want >= over {
		t.Fatalf("test shape: cut %d not before a column overflows at %d", want, over)
	}
	if cut != want {
		t.Fatalf("sample cut at row %d, want %d (%d bytes a row)", cut, want, perRow)
	}
}
