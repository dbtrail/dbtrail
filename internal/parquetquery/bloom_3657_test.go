package parquetquery

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

// ─── #3657 bloom filter on pk_values ─────────────────────────────────────────
//
// Archive files now carry a split-block bloom filter on pk_values, written by
// parquet-go; files written before carry none. These tests read both through
// the real Fetch path and DuckDB, the reader that decides whether to skip a
// row group on the filter.

// bloomTestKeys are the pk_values the fixtures hold: case, spaces, an
// escaped pipe, a newline and non-ASCII text, since DuckDB's `=` is
// byte-exact and a filter that hashed differently would drop real rows.
var bloomTestKeys = []string{"42", "Ab", "x ", " y", `1|a\|b`, "line1\nline2", "ñandú|2", "7"}

// bloomTestRows builds the rows of one hour file: every key once, plus "7"
// fifty times (all events of one row), with event ids from firstID.
func bloomTestRows(firstID int, hour string) [][2][]string {
	var keys []string
	keys = append(keys, bloomTestKeys...)
	keys = append(keys, "") // empty key, stored as a value
	keys = append(keys, slices.Repeat([]string{"7"}, 50)...)
	var rows [][2][]string
	for i, k := range keys {
		id := strconv.Itoa(firstID + i)
		rows = append(rows, [2][]string{
			{id, "binlog.000001", "100", "200", "2026-12-16 " + hour + ":00:01", "", "", "mydb", "orders", "2", k, "", "", `{"id":1}`, "1", "", "", ""},
			{"0", "0", "0", "0", "0", "1", "1", "0", "0", "0", "0", "1", "1", "0", "0", "1", "1", "1"},
		})
	}
	// A NULL pk_values row: the filter must neither include nor break on it.
	rows = append(rows, [2][]string{
		{strconv.Itoa(firstID + len(keys)), "binlog.000001", "100", "200", "2026-12-16 " + hour + ":00:02", "", "", "mydb", "orders", "2", "", "", "", `{"id":1}`, "1", "", "", ""},
		{"0", "0", "0", "0", "0", "1", "1", "0", "0", "0", "1", "1", "1", "0", "0", "1", "1", "1"},
	})
	return rows
}

// writeBloomHour writes one hour file under dir, with the archive's bloom
// filter when bloom is true and without one (a file written before #3657)
// when false.
func writeBloomHour(t *testing.T, dir, hour string, firstID int, bloom bool) string {
	t.Helper()
	path := filepath.Join(dir, "bintrail_id=u", "event_date=2026-12-16", "event_hour="+hour, "events.parquet")
	cfg := baseline.WriterConfig{Compression: "zstd", RowGroupSize: baseline.DefaultRowGroupSize}
	if bloom {
		cfg.BloomFilters = archive.ArchiveBloomColumns
	}
	w, err := baseline.NewWriter(path, archive.BinlogEventColumns, cfg)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	for _, r := range bloomTestRows(firstID, hour) {
		nulls := make([]bool, len(r[1]))
		for i, f := range r[1] {
			nulls[i] = f == "1"
		}
		if err := w.WriteRow(r[0], nulls); err != nil {
			t.Fatalf("WriteRow: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return path
}

func eventIDs(rows []query.ResultRow) []uint64 {
	ids := make([]uint64, len(rows))
	for i, r := range rows {
		ids[i] = r.EventID
	}
	return ids
}

// A window holding an old hour file (no filter) and a new one (filter) must
// return exactly the rows the same window returns with no filter anywhere,
// for `=` and for IN, present and absent keys.
func TestFetch_bloomFilterMixedWithOldFiles(t *testing.T) {
	if os.Getenv("CGO_ENABLED") == "0" {
		t.Skip("DuckDB requires CGO")
	}
	plain, mixed := t.TempDir(), t.TempDir()
	writeBloomHour(t, plain, "10", 1, false)
	writeBloomHour(t, plain, "11", 1000, false)
	writeBloomHour(t, mixed, "10", 1, false)
	writeBloomHour(t, mixed, "11", 1000, true)

	ctx := context.Background()
	fetch := func(dir string, opts query.Options) []uint64 {
		t.Helper()
		opts.Schema, opts.Table, opts.Limit = "mydb", "orders", 10_000
		rows, err := Fetch(ctx, opts, dir)
		if err != nil {
			t.Fatalf("Fetch %+v: %v", opts, err)
		}
		return eventIDs(rows)
	}

	for _, k := range append(slices.Clone(bloomTestKeys), "43", "ab", "x", "1|a|b") {
		want := fetch(plain, query.Options{PKValues: k})
		got := fetch(mixed, query.Options{PKValues: k})
		if !slices.Equal(got, want) {
			t.Errorf("pk %q: mixed window returned %v, want %v", k, got, want)
		}
		present := slices.Contains(bloomTestKeys, k)
		if wantN := map[bool]int{true: 2, false: 0}[present]; k != "7" && len(got) != wantN {
			t.Errorf("pk %q: %d rows, want %d (one per hour file)", k, len(got), wantN)
		}
	}
	if got := fetch(mixed, query.Options{PKValues: "7"}); len(got) != 102 {
		t.Errorf(`pk "7": %d rows, want 102 (51 per hour file)`, len(got))
	}
	for _, in := range [][]string{{"43", "ab"}, {"43", "42"}, {"ñandú|2", "x ", "nope"}} {
		want := fetch(plain, query.Options{PKValuesIn: in})
		got := fetch(mixed, query.Options{PKValuesIn: in})
		if !slices.Equal(got, want) {
			t.Errorf("pk IN %q: mixed window returned %v, want %v", in, got, want)
		}
	}
}

// DuckDB reads the filter parquet-go writes: parquet_bloom_probe says an
// absent key is excluded from the row group and a present one is not, and
// `=` finds every present key, the empty string included. If a parquet-go or
// DuckDB upgrade changed how either side hashes, the probe stops excluding
// and the filter silently stops saving anything.
func TestDuckDB_readsArchiveBloomFilter(t *testing.T) {
	if os.Getenv("CGO_ENABLED") == "0" {
		t.Skip("DuckDB requires CGO")
	}
	dir := t.TempDir()
	withFilter := writeBloomHour(t, dir, "11", 1, true)
	without := writeBloomHour(t, dir, "10", 1000, false)

	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	excludes := func(path, key string) []string {
		t.Helper()
		rows, err := db.Query("SELECT bloom_filter_excludes FROM parquet_bloom_probe("+sqlString(path)+", 'pk_values', "+sqlString(key)+") ORDER BY row_group_id")
		if err != nil {
			t.Fatalf("parquet_bloom_probe: %v", err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var ex sql.NullBool
			if err := rows.Scan(&ex); err != nil {
				t.Fatal(err)
			}
			out = append(out, map[bool]string{true: strconv.FormatBool(ex.Bool), false: "NULL"}[ex.Valid])
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}

	if got := excludes(withFilter, "43"); strings.Join(got, ",") != "true" {
		t.Errorf("absent key on the filtered file: excludes = %v, want [true]", got)
	}
	for _, k := range append(slices.Clone(bloomTestKeys), "") {
		if got := excludes(withFilter, k); strings.Join(got, ",") != "false" {
			t.Errorf("present key %q on the filtered file: excludes = %v, want [false]", k, got)
		}
	}
	if got := excludes(without, "43"); strings.Join(got, ",") != "false" {
		t.Errorf("file without a filter: excludes = %v, want [false]", got)
	}

	for _, k := range append(slices.Clone(bloomTestKeys), "", "43") {
		var n, m int
		if err := db.QueryRow("SELECT count(*) FROM parquet_scan("+sqlString(withFilter)+") WHERE pk_values = ?", k).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRow("SELECT count(*) FROM parquet_scan("+sqlString(without)+") WHERE pk_values = ?", k).Scan(&m); err != nil {
			t.Fatal(err)
		}
		if n != m {
			t.Errorf("pk %q: %d rows from the filtered file, %d from the same rows without a filter", k, n, m)
		}
	}
}

// sqlString quotes s as a DuckDB string literal.
func sqlString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
