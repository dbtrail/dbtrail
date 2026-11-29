package views

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// A PostgreSQL snapshot file that stores columns typed writes a text column
// whose values repeat (a key's, often) with a dictionary, and one that holds
// a value per row without (#3315); a file of text alone writes none, as
// before. The writer tells
// them apart from the table's first rows, counting a column's values that
// are not NULL; a table smaller than that sample is told at its end. The
// rows read back the same, each at its row number, with the footer whole.
func TestPGTextColumnsDictionaryByColumn(t *testing.T) {
	for _, rows := range []int{3000, 150_001} {
		for _, typed := range []map[string]string{{"n": "INTEGER"}, nil} {
			t.Run(fmt.Sprintf("%d rows typed %v", rows, typed != nil), func(t *testing.T) {
				pgTextColumnsDictionary(t, rows, typed)
			})
		}
	}
}

// A table whose every column is stored typed holds nothing back: its rows
// are written as they come.
func TestPGWriterEveryColumnTyped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.parquet")
	w, err := baseline.NewPGWriter(path, []string{"a", "b"}, map[string]string{"a": "INTEGER", "b": "BOOLEAN"}, baseline.WriterConfig{Compression: "none", RowGroupSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 25; i++ {
		if err := w.WriteRow([]string{strconv.Itoa(i), "t"}, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n, groups int
	if err := db.QueryRow("SELECT (SELECT count(*) FROM read_parquet('"+path+"')), (SELECT count(DISTINCT row_group_id) FROM parquet_metadata('"+path+"'))").Scan(&n, &groups); err != nil || n != 25 || groups != 3 {
		t.Fatalf("%d rows, %d row groups (%v)", n, groups, err)
	}
}

func pgTextColumnsDictionary(t *testing.T, n int, typed map[string]string) {
	path := filepath.Join(t.TempDir(), "t.parquet")
	w, err := baseline.NewPGWriter(path, []string{"id", "k", "n", "t", "u", "s"}, typed, baseline.WriterConfig{Compression: "zstd", RowGroupSize: 50_000,
		Metadata: map[string]string{"x": "y"}})
	if err != nil {
		t.Fatal(err)
	}
	w.SetMetadata("set", "before the file is opened")
	for i := 0; i < n; i++ {
		// s: NULL in nine rows of ten, every other value its own.
		row := []string{"1", "w" + string(rune('a'+i%5)), strconv.Itoa(i % 100), strings.Repeat("x", i%7), "u" + strconv.Itoa(i), "s" + strconv.Itoa(i)}
		if err := w.WriteRow(row, []bool{false, false, false, i%11 == 0, false, i%10 != 0}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT path_in_schema, string_agg(DISTINCT encodings, ',') FROM parquet_metadata('" + path + "') GROUP BY 1")
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for rows.Next() {
		var col, enc string
		if err := rows.Scan(&col, &enc); err != nil {
			t.Fatal(err)
		}
		seen++
		dict := strings.Contains(enc, "DICTIONARY")
		switch {
		case typed[col] != "":
			if dict || !strings.Contains(enc, "DELTA_BINARY_PACKED") {
				t.Errorf("stored column %s is written %s", col, enc)
			}
		case col == "u" || col == "s" || typed == nil:
			if dict {
				t.Errorf("column %s, of a value per row that is not NULL, is written %s", col, enc)
			}
		default:
			if !dict {
				t.Errorf("text column %s, whose values repeat, is written %s", col, enc)
			}
		}
	}
	rows.Close()
	if seen != 6 {
		t.Fatalf("%d columns in the file", seen)
	}
	var groups int
	if err := db.QueryRow("SELECT count(DISTINCT row_group_id) FROM parquet_metadata('" + path + "')").Scan(&groups); err != nil || groups != (n+49_999)/50_000 {
		t.Fatalf("%d row groups (%v), want %d", groups, err, (n+49_999)/50_000)
	}
	var count, distinctU, nullT, misplaced int
	var x, set string
	if err := db.QueryRow("SELECT count(*), count(DISTINCT u), count(*) FILTER (WHERE t IS NULL), count(*) FILTER (WHERE u <> 'u' || file_row_number), "+
		"(SELECT decode(value) FROM parquet_kv_metadata('"+path+"') WHERE decode(key) = 'x'), (SELECT decode(value) FROM parquet_kv_metadata('"+path+"') WHERE decode(key) = 'set') "+
		"FROM read_parquet('"+path+"', file_row_number=true)").Scan(&count, &distinctU, &nullT, &misplaced, &x, &set); err != nil {
		t.Fatal(err)
	}
	if count != n || distinctU != n || nullT != (n+10)/11 || misplaced != 0 || x != "y" || set != "before the file is opened" {
		t.Fatalf("read back %d rows, %d distinct u, %d NULL t, %d rows not at their number, footer %q %q", count, distinctU, nullT, misplaced, x, set)
	}
}
